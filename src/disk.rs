//! What sorts may use of the disk: files open at once, and free room to leave.

use std::path::Path;
use std::sync::Arc;

use async_fs_io::FileSystemSpace;
use tokio::sync::{
    OwnedSemaphorePermit,
    Semaphore,
};

use crate::error::SorterError;

/// Free room on a filesystem that temporary files leave for everything else.
///
/// It is the larger of a number of bytes and a part of the whole filesystem,
/// and is compared with the room that is really free before each write. So it
/// also holds when other programs fill the disk. Writes that run at the same
/// time don't count each other, and can pass it by a few MiB together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskReserve {
    least_bytes: u64,
    percent: u8,
}

impl DiskReserve {
    /// Leave nothing free, and never ask the filesystem.
    pub const NONE: Self = Self {
        least_bytes: 0,
        percent: 0,
    };

    /// Leave `least_bytes` or `percent` of the filesystem, whichever is more.
    ///
    /// # Panics
    /// Panics when `percent` is more than 100.
    #[must_use]
    pub const fn new(least_bytes: u64, percent: u8) -> Self {
        assert!(percent <= 100, "a part of the filesystem");
        Self {
            least_bytes,
            percent,
        }
    }

    /// Check that the filesystem of `path`, which must exist, has room for
    /// `bytes` more and the reserve. For programs that write files of their
    /// own beside those of the sorter, or that want to stop in time.
    ///
    /// # Errors
    /// Returns [`SorterError::DiskReserve`] when there is too little room, or
    /// the error of the filesystem.
    pub async fn check(&self, path: &Path, bytes: u64) -> Result<(), SorterError> {
        if *self == Self::NONE {
            return Ok(());
        }
        let space = FileSystemSpace::of(path).await?;
        self.admit(space.total_bytes(), space.available_bytes(), bytes)
    }

    fn admit(&self, total: u64, available: u64, requested: u64) -> Result<(), SorterError> {
        let part = u128::from(total) * u128::from(self.percent) / 100;
        let part = u64::try_from(part).expect("at most the whole filesystem");
        let reserve = self.least_bytes.max(part);
        if available
            .checked_sub(requested)
            .is_some_and(|left| left >= reserve)
        {
            return Ok(());
        }
        Err(SorterError::DiskReserve {
            requested,
            available,
            reserve,
        })
    }
}

/// The disk as all sorts of one governor share it, or one sort without a
/// governor.
#[derive(Debug)]
pub(crate) struct Disk {
    files: Arc<Semaphore>,
    reserve: DiskReserve,
}

impl Disk {
    /// A disk on which `files` files may be open at once.
    pub(crate) fn new(files: usize, reserve: DiskReserve) -> Arc<Self> {
        Arc::new(Self {
            files: Arc::new(Semaphore::new(files)),
            reserve,
        })
    }

    /// The same files with another reserve, for a sort that has its own.
    pub(crate) fn with_reserve(&self, reserve: DiskReserve) -> Arc<Self> {
        Arc::new(Self {
            files: Arc::clone(&self.files),
            reserve,
        })
    }

    pub(crate) async fn open_file(&self) -> Result<OwnedSemaphorePermit, SorterError> {
        Arc::clone(&self.files)
            .acquire_owned()
            .await
            .map_err(|_| SorterError::Gone)
    }

    pub(crate) fn available_permits(&self) -> usize {
        self.files.available_permits()
    }

    /// The permits themselves, for tests that hold them.
    #[cfg(test)]
    pub(crate) fn permits(&self) -> &Arc<Semaphore> {
        &self.files
    }

    /// Check the reserve before `bytes` go to a file in the directory of
    /// `file`.
    pub(crate) async fn check_room(&self, file: &Path, bytes: usize) -> Result<(), SorterError> {
        let directory = file.parent().unwrap_or(file);
        let bytes = u64::try_from(bytes).map_err(|_| SorterError::RunLimit)?;
        self.reserve.check(directory, bytes).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_larger_of_both_parts_stays_free() {
        let reserve = DiskReserve::new(50, 10);
        // 10% of 1000 is more than 50.
        assert!(reserve.admit(1000, 160, 60).is_ok());
        assert!(matches!(
            reserve.admit(1000, 160, 61),
            Err(SorterError::DiskReserve {
                requested: 61,
                available: 160,
                reserve: 100,
            })
        ));
        // 10% of 100 is less than 50.
        assert!(reserve.admit(100, 60, 10).is_ok());
        assert!(reserve.admit(100, 60, 11).is_err());
    }

    #[test]
    fn a_write_larger_than_the_free_room_is_refused() {
        assert!(DiskReserve::new(1, 0).admit(1000, 5, 6).is_err());
        assert!(
            DiskReserve::new(0, 100)
                .admit(u64::MAX, u64::MAX, 0)
                .is_ok()
        );
    }
}
