//! Fold many runs into at most `width` runs with adjacent group merges.

use std::ops::Range;
use std::path::{
    Path,
    PathBuf,
};

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::merge_group_to_file;
use crate::engine::budget::RunResources;
use crate::engine::run::SpilledRun;
use crate::error::SorterError;

/// Where a fold writes the merge of one adjacent group.
pub(crate) enum FoldNames<'a> {
    /// Groups merged before the final merge, inside the scratch directory.
    Cascade(&'a Path),
    /// Groups merged before one carry, beside its output run.
    Carry(&'a Path),
}

impl FoldNames<'_> {
    fn path(&self, step: usize) -> PathBuf {
        match self {
            Self::Cascade(dir) => dir.join(format!("merge-{step:05}.cbor")),
            Self::Carry(out) => out.with_extension(format!("fold-{step:05}.cbor")),
        }
    }
}

/// The adjacent runs to merge next, so that at most `width` runs remain
/// after as little rewriting as possible. `None` when that is so already.
///
/// The first group has just the size that lets every later group, and the
/// merge that follows, be `width` wide. Among the groups of that size it is
/// the one with the least input, and the oldest of those.
pub(super) fn next_group(runs: &[SpilledRun], width: usize) -> Option<Range<usize>> {
    let excess = runs.len().checked_sub(width).filter(|excess| *excess > 0)?;
    let size = (excess - 1) % (width - 1) + 2;
    (0..=runs.len() - size)
        .map(|start| start..start + size)
        .min_by_key(|group| SpilledRun::originals(&runs[group.clone()]))
}

/// Merge adjacent runs, oldest first so equal keys keep their order, until
/// at most `width` runs remain. Spent inputs are deleted.
pub(crate) async fn fold_to_width<K, V>(
    mut runs: Vec<SpilledRun>,
    width: usize,
    names: FoldNames<'_>,
    resources: &RunResources,
) -> Result<Vec<SpilledRun>, SorterError>
where
    K: Ord + Clone + Serialize + DeserializeOwned,
    V: Serialize + DeserializeOwned,
{
    let mut step = 0;
    while let Some(group) = next_group(&runs, width) {
        resources.io.work().merge_group();
        let merged =
            merge_group_to_file::<K, V>(&runs[group.clone()], names.path(step), resources).await?;
        runs.splice(group, [merged]);
        step += 1;
    }
    Ok(runs)
}

/// Merge one frontier carry into `out`, first folding it to `width` runs
/// when the memory budget cannot hold every carry source open at once.
pub(crate) async fn merge_carry_to_file<K, V>(
    runs: &[SpilledRun],
    out: PathBuf,
    width: usize,
    resources: &RunResources,
) -> Result<SpilledRun, SorterError>
where
    K: Ord + Clone + Serialize + DeserializeOwned,
    V: Serialize + DeserializeOwned,
{
    // bounded: one carry spans at most `MAX_CARRY_FAN_IN` runs.
    let folded =
        fold_to_width::<K, V>(runs.to_vec(), width, FoldNames::Carry(&out), resources).await?;
    merge_group_to_file::<K, V>(&folded, out, resources).await
}

#[cfg(test)]
mod tests;
