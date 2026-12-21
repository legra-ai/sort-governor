//! Leaving out the rows of some runs.

use std::ops::RangeBounds;

use crate::columns::cursor::ColumnCursor;
use crate::columns::row::ColumnRow;
use crate::columns::run::ColumnRun;
use crate::columns::scratch::ColumnScratch;
use crate::columns::storage::ColumnStorage;

/// Removes the rows of some runs from sorted rows.
///
/// It moves one cursor forward over each run, and passes over the parts of a
/// run that have none of the rows.
#[derive(Debug)]
pub struct ColumnDifference<R, const N: usize, S: ColumnStorage = ColumnScratch> {
    // bounded: one for each run that the caller names.
    known: Vec<ColumnCursor<R, N, S>>,
}
impl<R: ColumnRow<N>, const N: usize, S: ColumnStorage> ColumnDifference<R, N, S> {
    /// Remove the rows of these runs from rows in this range.
    #[must_use]
    pub fn new(runs: &[ColumnRun<R, N, S>], range: impl RangeBounds<R> + Clone) -> Self {
        let runs = runs.iter().filter(|run| run.estimate(range.clone()) != 0);
        Self {
            known: runs.map(|run| run.range(range.clone())).collect(),
        }
    }

    /// Remove every row that a run has. The rows are sorted, and not smaller
    /// than those of the calls before.
    ///
    /// # Errors
    /// Returns an error if a run cannot be read. The rows are then of no use.
    pub async fn retain_others(&mut self, rows: &mut Vec<R>) -> Result<(), S::Error> {
        for known in &mut self.known {
            let (mut kept, mut at) = (0, 0);
            while at < rows.len() {
                let Some(known_rows) = known.seek(&rows[at]).await? else {
                    rows.copy_within(at.., kept);
                    kept += rows.len() - at;
                    break;
                };
                let last = known_rows[known_rows.len() - 1];
                let mut position = 0;
                while at < rows.len() && rows[at] <= last {
                    let row = rows[at];
                    position = Self::advance(known_rows, position, &row);
                    if known_rows[position] != row {
                        rows[kept] = row;
                        kept += 1;
                    }
                    at += 1;
                }
                known.consume(position);
            }
            rows.truncate(kept);
        }
        Ok(())
    }

    /// The first position from `position` on with a row that is not smaller.
    /// There is one; steps double, since it is usually near.
    fn advance(known: &[R], position: usize, row: &R) -> usize {
        let (mut low, mut step) = (position, 1);
        while low + step < known.len() && known[low + step] < *row {
            low += step;
            step *= 2;
        }
        let high = known.len().min(low + step + 1);
        low + known[low..high].partition_point(|other| other < row)
    }
}
