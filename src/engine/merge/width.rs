//! How many runs one merge may open at once under the memory budget.

use crate::engine::budget::MemoryBudget;

/// Narrowest merge that still reduces the run count.
const MIN_MERGE_WIDTH: usize = 2;

/// Most bytes that the sources of one merge hold together, unless their
/// frames alone take more. A merge keeps them while its reader is slow, and
/// the other sorts of the process need the same pool.
const MAX_SOURCES_BYTES: u64 = 16 * 1024 * 1024;

/// Fraction of the headroom that the sources of one merge may fill by
/// reading ahead.
const READ_AHEAD_HEADROOM_SHARE: u64 = 4;

/// Upper bound on what one open merge source keeps charged: its decoded head
/// row plus a read chunk covering that head's frame. Every run a session
/// writes, including merged runs, re-encodes rows the session admitted, so
/// the session-wide maxima bound every source of every merge.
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

    fn source_bytes(self) -> u64 {
        u64::try_from(self.row_bytes.saturating_add(self.frame_bytes)).unwrap_or(u64::MAX)
    }

    /// Widest merge of up to `wanted` runs whose open sources fit half the
    /// current headroom; the other half covers the row in flight, its output
    /// chunk and the transient read buffers. Never below two, the narrowest
    /// merge that makes progress.
    pub(crate) fn merge_width(self, budget: &MemoryBudget, wanted: usize) -> usize {
        let per_source = self.source_bytes().saturating_mul(2).max(1);
        let fits = usize::try_from(budget.headroom() / per_source).unwrap_or(usize::MAX);
        fits.min(wanted).max(MIN_MERGE_WIDTH)
    }

    /// Most bytes each of `sources` open runs may read ahead, so that all of
    /// them with their head rows hold at most [`MAX_SOURCES_BYTES`] and a
    /// quarter of the headroom. A run still reads a whole frame when its
    /// share is smaller; [`Self::merge_width`] leaves room for that.
    pub(crate) fn read_ahead(self, budget: &MemoryBudget, sources: usize) -> usize {
        let sources = u64::try_from(sources.max(1)).unwrap_or(u64::MAX);
        let all = (budget.headroom() / READ_AHEAD_HEADROOM_SHARE).min(MAX_SOURCES_BYTES);
        let share = all / sources;
        usize::try_from(share)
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
