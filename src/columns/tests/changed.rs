//! Column files hold nothing readable and are accepted only unchanged.

use std::path::{
    Path,
    PathBuf,
};
use std::sync::Arc;

use crate::SorterError;
use crate::columns::ColumnScratch;
use crate::columns::scratch::{
    Hold,
    ScratchSegment,
};
use crate::columns::storage::{
    ColumnSegment,
    ColumnStorage,
    ColumnWriter,
};
use crate::disk::{
    Disk,
    DiskReserve,
};
use crate::engine::budget::MemoryBudget;
use crate::engine::seal::tests::{
    NO_RANDOM,
    cancel,
};

fn scratch(root: &Path) -> Arc<ColumnScratch> {
    scratch_with(root, Disk::new(2, DiskReserve::NONE))
}

fn scratch_with(root: &Path, fds: Arc<Disk>) -> Arc<ColumnScratch> {
    let (directory, memory) = (Some(root.join("sort")), MemoryBudget::new(1 << 20));
    Arc::new(ColumnScratch::new(directory, fds, memory, Hold::new(())))
}

fn file(root: &Path) -> PathBuf {
    root.join("sort").join("columns-00000000")
}

/// Bytes that show their own position.
fn text(length: usize) -> Vec<u8> {
    b"readable".iter().copied().cycle().take(length).collect()
}

async fn read(segment: &ScratchSegment, at: usize, length: usize) -> Result<Vec<u8>, SorterError> {
    let bytes = segment.read(at, length).await?;
    Ok(bytes.as_ref().to_vec())
}

#[tokio::test]
async fn any_part_of_any_segment_is_read_and_no_text_is_in_the_file() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = scratch(root.path()).writer();
    for length in [1, 4095, 4096, 4097, 20_000] {
        let segment = writer.write(text(length)).await.unwrap();
        for at in [0, 1, 4000, 4096, 8191, length - 1] {
            for part in [0, 1, 200, 5000, length] {
                if at + part <= length {
                    let bytes = read(&segment, at, part).await.unwrap();
                    assert_eq!(bytes, text(length)[at..at + part], "{length} {at} {part}");
                }
            }
        }
    }
    let bytes = std::fs::read(file(root.path())).unwrap();
    assert!(!bytes.windows(8).any(|window| window == b"readable"));
}

#[tokio::test]
async fn every_kind_of_change_is_an_error() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = scratch(root.path()).writer();
    let segment = writer.write(text(10_000)).await.unwrap();
    let path = file(root.path());
    let intact = std::fs::read(&path).unwrap();
    let mut swapped = intact.clone();
    swapped[..2 * 4112].rotate_left(4112);
    let mut flipped = intact.clone();
    flipped[50] ^= 1;
    for changed in [swapped, flipped, intact[..4000].to_vec()] {
        std::fs::write(&path, changed).unwrap();
        let result = read(&segment, 0, 10).await;
        assert!(matches!(result, Err(SorterError::FileChanged(_))));
    }
    std::fs::write(&path, &intact).unwrap();
    assert_eq!(read(&segment, 0, 10_000).await.unwrap(), text(10_000));
}

#[tokio::test]
async fn a_writer_stops_after_a_failed_write() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = scratch(root.path()).writer();
    let path = file(root.path());
    std::fs::create_dir_all(&path).unwrap();
    assert!(matches!(
        writer.write(text(10)).await,
        Err(SorterError::Io(_))
    ));
    std::fs::remove_dir(&path).unwrap();
    assert!(matches!(
        writer.write(text(10)).await,
        Err(SorterError::SessionFailed)
    ));
    assert!(!path.exists());
}

#[tokio::test]
async fn a_writer_stops_after_a_cancelled_write() {
    let root = tempfile::tempdir().unwrap();
    let fds = Disk::new(2, DiskReserve::NONE);
    let mut writer = scratch_with(root.path(), Arc::clone(&fds)).writer();
    let segment = writer.write(text(10)).await.unwrap();
    let before = std::fs::read(file(root.path())).unwrap();
    // The directory exists, so the first thing to wait for is the write.
    cancel(writer.write(text(5000)), &fds).await;
    let written = std::fs::read(file(root.path())).unwrap();
    assert!(written.len() > before.len(), "the file operation went on");
    assert!(matches!(
        writer.write(text(20)).await,
        Err(SorterError::SessionFailed)
    ));
    assert_eq!(std::fs::read(file(root.path())).unwrap(), written);
    assert_eq!(read(&segment, 0, 10).await.unwrap(), text(10));
}

#[tokio::test]
async fn without_a_random_key_there_is_no_file() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = scratch(root.path()).writer();
    NO_RANDOM.set(true);
    let written = writer.write(text(10)).await;
    NO_RANDOM.set(false);
    assert!(matches!(written, Err(SorterError::NoRandomKey(_))));
    assert!(!file(root.path()).exists());
}

#[cfg(unix)]
#[tokio::test]
async fn only_the_current_user_can_enter_the_directory() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    let scratch = scratch(root.path());
    scratch.writer().write(text(10)).await.unwrap();
    let mode = root.path().join("sort").metadata().unwrap().permissions();
    assert_eq!(mode.mode() & 0o777, 0o700);
}
