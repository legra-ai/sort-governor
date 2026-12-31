//! The caller's description of a sort job — what is being sorted and
//! roughly how big it is. The Sorter plans against this, never against the
//! rows themselves.

/// A request to sort a relation, sized but not yet executed.
///
/// Estimates choose the initial strategy; they do not authorize unlimited
/// retention. A zero byte estimate denotes unknown cardinality. Actual sized
/// pushes are independently admitted and spill even an underestimated plan.
#[derive(Debug, Clone)]
pub struct SortSpec {
    estimated_rows: u64,
    estimated_bytes: u64,
    dedup: bool,
    label: &'static str,
    guaranteed_memory_bytes: u64,
    largest_run_buffer_bytes: Option<u64>,
}

impl SortSpec {
    /// Describe a sort of `estimated_rows` rows totalling roughly
    /// `estimated_bytes` of key + value bytes.
    #[must_use]
    pub fn new(estimated_rows: u64, estimated_bytes: u64) -> Self {
        Self {
            estimated_rows,
            estimated_bytes,
            dedup: false,
            label: "sort",
            guaranteed_memory_bytes: 0,
            largest_run_buffer_bytes: None,
        }
    }

    /// Request that equal-key rows be collapsed to one during the merge.
    #[must_use]
    pub fn with_dedup(mut self, dedup: bool) -> Self {
        self.dedup = dedup;
        self
    }

    /// Attach a short static label used in tracing and statistics.
    #[must_use]
    pub fn labelled(mut self, label: &'static str) -> Self {
        self.label = label;
        self
    }

    /// Set `bytes` of the governor's memory aside for this sort alone, until
    /// its session and its output are gone. Without this, a sort fails when
    /// the others leave no memory for its next step. With it, the sort borrows
    /// what is free and goes on with its own part when nothing is: slower,
    /// with more and smaller files.
    ///
    /// If the governor hasn't got `bytes` now,
    /// [`SorterHandle::submit`](crate::SorterHandle::submit) returns
    /// [`SorterError::MemoryBudget`](crate::SorterError::MemoryBudget) before
    /// any work, and the caller can try again later.
    ///
    /// 2 MiB is enough for rows of up to 8 KiB. The guarantee is for
    /// [`SortLease::into_session`](crate::SortLease::into_session).
    #[must_use]
    pub fn with_guaranteed_memory(mut self, bytes: u64) -> Self {
        self.guaranteed_memory_bytes = bytes;
        self
    }

    /// Write the rows in memory to a file at `bytes` at the latest, also when
    /// more memory is free.
    #[must_use]
    pub fn with_largest_run_buffer(mut self, bytes: u64) -> Self {
        self.largest_run_buffer_bytes = Some(bytes);
        self
    }

    /// Memory set aside for this sort alone; zero without a guarantee.
    #[must_use]
    pub fn guaranteed_memory_bytes(&self) -> u64 {
        self.guaranteed_memory_bytes
    }

    /// The caller's own limit for the rows in memory, if any.
    #[must_use]
    pub fn largest_run_buffer_bytes(&self) -> Option<u64> {
        self.largest_run_buffer_bytes
    }

    /// Estimated number of rows to be sorted.
    #[must_use]
    pub fn estimated_rows(&self) -> u64 {
        self.estimated_rows
    }

    /// Estimated total key + value bytes to be sorted.
    #[must_use]
    pub fn estimated_bytes(&self) -> u64 {
        self.estimated_bytes
    }

    /// Whether equal-key rows are collapsed during the merge.
    #[must_use]
    pub fn dedup(&self) -> bool {
        self.dedup
    }

    /// The short static label for tracing and stats.
    #[must_use]
    pub fn label(&self) -> &'static str {
        self.label
    }
}
