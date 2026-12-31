//! How many runs one merge may open at once under the memory budget.

use crate::engine::budget::{
    LEAST_IO_CHUNK_BYTES,
    MemoryBudget,
};
use crate::engine::run::longest_record;

/// Narrowest merge that still reduces the run count.
const MIN_MERGE_WIDTH: usize = 2;

/// Bytes that every open source may read ahead, however long the longest row
/// of the sort is. Each read opens the file, so a source without this room
/// would open it twice for every short row: for its length and for the row.
/// Larger values make merges narrower in pools of a few MiB.
const MIN_READ_AHEAD_BYTES: usize = LEAST_IO_CHUNK_BYTES;

/// Most bytes that the sources of one merge hold together, unless their
/// longest rows and smallest reads alone take more. A merge keeps them while
/// its reader is slow, and the other sorts of the process need the same pool.
const MAX_SOURCES_BYTES: u64 = 16 * 1024 * 1024;

/// Fraction of the headroom that the sources of one merge may take at all.
/// The rest covers the row in flight, its output chunk and the transient
/// read buffers.
const SOURCES_HEADROOM_SHARE: u64 = 2;

/// Fraction of the headroom that the sources of one merge may fill by
/// reading ahead.
const READ_AHEAD_HEADROOM_SHARE: u64 = 4;

/// Upper bound on what one open merge source keeps charged: its decoded head
/// row plus a read chunk covering the record with that head's frame. Every run
/// a session writes, including merged runs, re-encodes rows the session
/// admitted, so the session-wide maxima bound every source of every merge.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct HeadBound {
    row_bytes: usize,
    frame_bytes: usize,
}

impl HeadBound {
    /// Record one admitted row's retained charge.
    pub(crate) fn observe_row(&mut self, retained_bytes: usize) {
        self.row_bytes = self.row_bytes.max(retained_bytes);
    }

    /// Record the largest frame a finished run writer produced.
    pub(crate) fn observe_frame(&mut self, frame_bytes: usize) {
        self.frame_bytes = self.frame_bytes.max(frame_bytes);
    }

    /// The head row with the longest record or the smallest read-ahead.
    fn source_bytes(self) -> u64 {
        let chunk = longest_record(self.frame_bytes).max(MIN_READ_AHEAD_BYTES);
        u64::try_from(self.row_bytes.saturating_add(chunk)).unwrap_or(u64::MAX)
    }

    /// Widest merge of up to `wanted` runs whose open sources fit half the
    /// current headroom, each with a read-ahead of [`MIN_READ_AHEAD_BYTES`].
    /// Never below two, the narrowest merge that makes progress.
    ///
    /// A merge keeps its width to the end. A sort with guaranteed memory
    /// therefore counts only on its own part, and not on what it can borrow.
    pub(crate) fn merge_width(self, budget: &MemoryBudget, wanted: usize) -> usize {
        let admitted = budget.lasting_headroom() / SOURCES_HEADROOM_SHARE;
        let fits = usize::try_from(admitted / self.source_bytes()).unwrap_or(usize::MAX);
        fits.min(wanted).max(MIN_MERGE_WIDTH)
    }

    /// Most bytes each of `sources` open runs may read ahead, so that all of
    /// them with their head rows hold at most [`MAX_SOURCES_BYTES`] and a
    /// quarter of the headroom.
    ///
    /// Long rows can use up that share. Each source then still reads
    /// [`MIN_READ_AHEAD_BYTES`] ahead, from the half of the headroom that
    /// [`Self::merge_width`] admitted the sources for and never beyond it. A
    /// run reads a whole frame when that is longer.
    pub(crate) fn read_ahead(self, budget: &MemoryBudget, sources: usize) -> usize {
        let headroom = budget.headroom();
        let shared = (headroom / READ_AHEAD_HEADROOM_SHARE).min(MAX_SOURCES_BYTES);
        let admitted = headroom / SOURCES_HEADROOM_SHARE;
        self.beside_head(shared, sources).max(
            self.beside_head(admitted, sources)
                .min(MIN_READ_AHEAD_BYTES),
        )
    }

    /// What one of `sources` has left of `bytes` beside its head row.
    fn beside_head(self, bytes: u64, sources: usize) -> usize {
        let sources = u64::try_from(sources.max(1)).unwrap_or(u64::MAX);
        usize::try_from(bytes / sources)
            .unwrap_or(usize::MAX)
            .saturating_sub(self.row_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::HeadBound;
    use crate::engine::budget::MemoryBudget;

    #[test]
    fn heads_and_read_ahead_of_every_source_fit_half_the_headroom() {
        let mut heads = HeadBound::default();
        heads.observe_row(2_176);
        heads.observe_frame(2_110);
        for limit in [1_u64 << 20, 8 << 20, 256 << 20] {
            let budget = MemoryBudget::new(limit);
            let width = heads.merge_width(&budget, 64);
            let source = heads.read_ahead(&budget, width).max(2_110) + 2_176;
            assert!((source * width) as u64 <= limit / 2);
        }
    }

    /// Every pair of a longest row and a longest frame, in small and large
    /// pools: the sources that are admitted read ahead, within their half.
    #[test]
    fn every_admitted_source_reads_ahead_within_half_the_headroom() {
        for (row, frame) in [
            (600, 620),
            (300 << 10, 300 << 10),
            (8 << 20, 8 << 20),
            (8 << 20, 100),
            (100, 8 << 20),
        ] {
            let mut heads = HeadBound::default();
            heads.observe_row(row);
            heads.observe_frame(frame);
            for limit in [1_u64 << 20, 8 << 20, 32 << 20, 256 << 20, 4 << 30] {
                let budget = MemoryBudget::new(limit);
                let width = heads.merge_width(&budget, 64);
                for sources in 2..=width {
                    let read_ahead = heads.read_ahead(&budget, sources);
                    let needed = super::MIN_READ_AHEAD_BYTES.max(frame);
                    let held = ((row + read_ahead.max(frame)) * sources) as u64;
                    // Two sources open even when they do not fit; then they
                    // read no more ahead than what is left of the half.
                    if ((row + needed) * sources) as u64 <= limit / 2 {
                        assert!(read_ahead >= super::MIN_READ_AHEAD_BYTES);
                        assert!(held <= limit / 2, "{row} {frame} {limit} {sources}");
                    } else {
                        assert_eq!(sources, 2, "{row} {frame} {limit}");
                        assert!(((row + read_ahead) * 2) as u64 <= limit / 2 || read_ahead == 0);
                    }
                }
            }
        }
    }

    #[test]
    fn read_ahead_of_one_merge_has_a_ceiling_however_many_runs_it_opens() {
        let budget = MemoryBudget::new(256 << 20);
        for sources in [1, 8, 16, 17, 64] {
            let read_ahead = HeadBound::default().read_ahead(&budget, sources);
            assert!((read_ahead * sources) as u64 <= super::MAX_SOURCES_BYTES);
            assert!(read_ahead >= 256 * 1024, "{sources} sources: {read_ahead}");
        }
    }

    #[test]
    fn large_heads_narrow_the_merge_and_small_heads_keep_the_plan_fan_in() {
        let budget = MemoryBudget::new(1 << 20);
        let mut large = HeadBound::default();
        large.observe_row(197_192);
        large.observe_frame(65_600);
        assert_eq!(large.merge_width(&budget, 16), 2);
        let mut small = HeadBound::default();
        small.observe_row(600);
        small.observe_frame(620);
        assert_eq!(small.merge_width(&budget, 16), 16);
        assert_eq!(HeadBound::default().merge_width(&budget, 1), 2);
    }
}
