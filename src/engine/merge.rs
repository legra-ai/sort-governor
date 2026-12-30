//! Bounded, async, cascade k-way merge over spilled runs.
//!
//! One merge reads at most `fan_in` run files. When the run count exceeds
//! `fan_in`, the fewest and smallest adjacent runs that bring it down to
//! `fan_in` are merged first, then the final merge streams values out
//! lazily. The session compacts runs during ingestion so this final cascade
//! receives at most 64 runs. Readers and head rows stay
//! bounded by `fan_in`; file merges also hold one output writer. No file stays
//! open: each read opens its file and closes it again.

use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use futures_util::{
    Stream,
    stream,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use self::fold::{
    FoldNames,
    fold_to_width,
};
use self::heap::SourceHeap;
use crate::engine::budget::{
    MemoryBudget,
    MemoryCharge,
    RunResources,
};
use crate::engine::row::RunRow;
use crate::engine::run::{
    RowFile,
    RunReader,
    RunWriter,
    SpilledRun,
};
use crate::engine::seal::FileKind;
use crate::engine::work::OpenReader;
use crate::error::SorterError;

mod fold;
mod heap;
mod width;

pub(crate) use fold::merge_carry_to_file;
pub(crate) use width::HeadBound;

/// A boxed value stream — the merge's public output shape.
pub(crate) type ValueStream<V> = Pin<Box<dyn Stream<Item = Result<V, SorterError>> + Send>>;

/// One merge input: a run reader with its current head row buffered so the
/// heap can compare front keys without consuming them.
struct MergeSource<K, V> {
    head: Option<RunRow<K, V>>,
    reader: RunReader<K, V>,
    _open: OpenReader,
}

impl<K, V> MergeSource<K, V>
where
    K: DeserializeOwned,
    V: DeserializeOwned,
{
    /// Open a run and buffer its first row. Returns `None` for an empty run.
    async fn open(
        file: &RowFile,
        read_ahead: usize,
        resources: &RunResources,
    ) -> Result<Option<Self>, SorterError> {
        let open = OpenReader::new(&resources.io);
        let mut reader = RunReader::open(
            file.clone(),
            Arc::clone(&resources.fds),
            Arc::clone(&resources.memory),
            Arc::clone(&resources.io),
        )
        .with_read_ahead(read_ahead);
        match reader.next_row().await? {
            Some(head) => Ok(Some(Self {
                head: Some(head),
                reader,
                _open: open,
            })),
            None => Ok(None),
        }
    }

    fn key(&self) -> Option<&K> {
        self.head.as_ref().map(|row| &row.key)
    }

    /// Read the next head after the previous one left this source.
    async fn refill(&mut self) -> Result<(), SorterError> {
        debug_assert!(self.head.is_none(), "refill over a buffered head");
        self.head = self.reader.next_row().await?;
        Ok(())
    }
}

/// The running k-way merge over a fixed set of sources.
struct MergeState<K, V> {
    sources: Vec<MergeSource<K, V>>,
    heap: SourceHeap,
    /// Source whose head was emitted last; it is refilled on the next call,
    /// after the caller has consumed and released the emitted row.
    refill: Option<usize>,
    dedup: bool,
    last_key: Option<(K, MemoryCharge)>,
    budget: Arc<MemoryBudget>,
    _arrays: MemoryCharge,
}

impl<K, V> MergeState<K, V>
where
    K: Ord + Clone + DeserializeOwned,
    V: DeserializeOwned,
{
    fn new(capacity: usize, dedup: bool, budget: Arc<MemoryBudget>) -> Result<Self, SorterError> {
        let source_bytes = capacity
            .checked_mul(std::mem::size_of::<MergeSource<K, V>>())
            .ok_or(SorterError::RunLimit)?;
        let heap_bytes = capacity
            .checked_mul(std::mem::size_of::<usize>())
            .ok_or(SorterError::RunLimit)?;
        let arrays = budget.reserve(
            source_bytes
                .checked_add(heap_bytes)
                .ok_or(SorterError::RunLimit)?,
        )?;
        let sources = Vec::with_capacity(capacity);
        let heap = SourceHeap::with_capacity(capacity);
        assert_eq!(
            sources.capacity(),
            capacity,
            "exact source capacity reservation"
        );
        Ok(Self {
            sources,
            heap,
            refill: None,
            dedup,
            last_key: None,
            budget,
            _arrays: arrays,
        })
    }

    async fn open(
        runs: &[SpilledRun],
        dedup: bool,
        resources: &RunResources,
    ) -> Result<Self, SorterError> {
        let mut state = Self::new(runs.len(), dedup, Arc::clone(&resources.memory))?;
        let read_ahead = resources.heads.read_ahead(&resources.memory, runs.len());
        for run in runs {
            if let Some(source) =
                MergeSource::<K, V>::open(run.file(), read_ahead, resources).await?
            {
                state.sources.push(source);
                state.enqueue(state.sources.len() - 1);
            }
        }
        Ok(state)
    }

    /// Order sources by `(head key, index)`: equal keys keep run order.
    fn head_less(sources: &[MergeSource<K, V>], left: usize, right: usize) -> bool {
        match (sources[left].key(), sources[right].key()) {
            (Some(a), Some(b)) => (a, left) < (b, right),
            _ => unreachable!("only sources with a buffered head are queued"),
        }
    }

    fn enqueue(&mut self, idx: usize) {
        if self.sources[idx].head.is_some() {
            let sources = &self.sources;
            self.heap
                .push(idx, |left, right| Self::head_less(sources, left, right));
        }
    }

    /// Emit the next row in key order, collapsing equal keys when `dedup`.
    ///
    /// The emitted row's source is refilled lazily on the following call, so
    /// the caller's row and its successor are never charged at once.
    async fn next_row(&mut self) -> Result<Option<RunRow<K, V>>, SorterError> {
        loop {
            if let Some(idx) = self.refill.take() {
                self.sources[idx].refill().await?;
                self.enqueue(idx);
            }
            let sources = &self.sources;
            let Some(idx) = self
                .heap
                .pop(|left, right| Self::head_less(sources, left, right))
            else {
                return Ok(None);
            };
            let row = self.sources[idx]
                .head
                .take()
                .expect("queued source has a head");
            self.refill = Some(idx);
            if self.dedup {
                if self
                    .last_key
                    .as_ref()
                    .is_some_and(|(key, _)| key == &row.key)
                {
                    continue;
                }
                let charge = self.budget.reserve(row.retained_bytes)?;
                self.last_key = Some((row.key.clone(), charge));
            }
            return Ok(Some(row));
        }
    }
}

/// Merge a group of runs into one new run file, deleting the inputs. Equal
/// keys all stay: only the final merge collapses them.
pub(crate) async fn merge_group_to_file<K, V>(
    runs: &[SpilledRun],
    out: PathBuf,
    resources: &RunResources,
) -> Result<SpilledRun, SorterError>
where
    K: Ord + Clone + Serialize + DeserializeOwned,
    V: Serialize + DeserializeOwned,
{
    let mut state = MergeState::<K, V>::open(runs, false, resources).await?;
    let mut writer = RunWriter::create(
        out,
        FileKind::Run,
        Arc::clone(&resources.fds),
        Arc::clone(&resources.memory),
        Arc::clone(&resources.io),
    )
    .await?;
    while let Some(row) = state.next_row().await? {
        writer.write_row(&row).await?;
    }
    let merged = writer.finish().await?;
    drop(state);
    for run in runs {
        async_fs_io::remove_if_exists(run.path()).await?;
    }
    Ok(SpilledRun::merged(merged, runs))
}

/// Fold `runs` down to at most `fan_in` files — fewer when the budget cannot
/// hold that many sources open — then stream the final merge. The session
/// retains cleanup ownership throughout this setup.
pub(crate) async fn cascade_and_stream<K, V>(
    runs: Vec<SpilledRun>,
    fan_in: usize,
    dir: PathBuf,
    dedup: bool,
    resources: RunResources,
) -> Result<ValueStream<V>, SorterError>
where
    K: Ord + Clone + Serialize + DeserializeOwned + Send + 'static,
    V: Serialize + DeserializeOwned + Send + 'static,
{
    let width = resources.heads.merge_width(&resources.memory, fan_in);
    let runs = fold_to_width::<K, V>(runs, width, FoldNames::Cascade(&dir), &resources).await?;
    let state = MergeState::<K, V>::open(&runs, dedup, &resources).await?;
    Ok(value_stream(state))
}

/// Drive merge rows; the public output owner holds cleanup separately.
fn value_stream<K, V>(state: MergeState<K, V>) -> ValueStream<V>
where
    K: Ord + Clone + DeserializeOwned + Send + 'static,
    V: DeserializeOwned + Send + 'static,
{
    Box::pin(stream::unfold(Some(state), |maybe| async move {
        let mut state = maybe?;
        match state.next_row().await {
            Ok(Some(row)) => Some((Ok(row.value), Some(state))),
            Ok(None) => None,
            Err(error) => Some((Err(error), None)),
        }
    }))
}

#[cfg(test)]
mod tests;
