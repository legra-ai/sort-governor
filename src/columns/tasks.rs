//! Tasks that end with the work they belong to.

use std::collections::VecDeque;

use tokio::task::JoinSet;

use crate::error::SorterError;

/// Tasks of which the results are taken in the order of their start. Dropping
/// this, after an error or a cancelled call, stops the tasks that still run.
pub(super) struct Tasks<T> {
    running: JoinSet<(u64, T)>,
    // bounded: the number of tasks that the owner starts at once.
    done: Vec<(u64, T)>,
    order: VecDeque<u64>,
    started: u64,
}
impl<T: Send + 'static> Tasks<T> {
    pub(super) fn new() -> Self {
        Self {
            running: JoinSet::new(),
            done: Vec::new(),
            order: VecDeque::new(),
            started: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.order.len()
    }

    pub(super) fn start(&mut self, work: impl Future<Output = T> + Send + 'static) {
        let number = self.started;
        self.started += 1;
        self.order.push_back(number);
        self.running.spawn(async move { (number, work.await) });
    }

    /// The result of the task that was started first, or `None` without one.
    pub(super) async fn next(&mut self) -> Result<Option<T>, SorterError> {
        let Some(wanted) = self.order.front().copied() else {
            return Ok(None);
        };
        loop {
            if let Some(index) = self.done.iter().position(|(number, _)| *number == wanted) {
                self.order.pop_front();
                return Ok(Some(self.done.swap_remove(index).1));
            }
            let ended = self.running.join_next().await.ok_or(SorterError::Gone)?;
            let ended = ended.map_err(|error| SorterError::Worker(error.to_string()))?;
            self.done.push(ended);
        }
    }
}
