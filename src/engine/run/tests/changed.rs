//! Run files hold nothing readable and are accepted only unchanged.

use std::path::Path;
use std::sync::Arc;

use super::{
    Fixture,
    RowFile,
    RunReader,
    RunRow,
    RunWriter,
};
use crate::engine::operation::IoScope;
use crate::engine::seal::FileKind;
use crate::engine::seal::tests::{
    NO_RANDOM,
    cancel,
};
use crate::error::SorterError;

impl Fixture {
    fn reader(&self, file: RowFile) -> RunReader<u32, String> {
        let io = Arc::new(IoScope::default());
        RunReader::open(file, Arc::clone(&self.fds), Arc::clone(&self.budget), io)
    }

    /// Read `file` to its end and return the number of rows.
    async fn drain(&self, file: RowFile) -> Result<u32, SorterError> {
        let mut reader = self.reader(file);
        let mut rows = 0;
        while let Some(row) = reader.next_row().await? {
            assert_eq!(row.key, rows, "never a wrong row");
            rows += 1;
        }
        Ok(rows)
    }

    async fn create(&self, kind: FileKind) -> Result<RunWriter, SorterError> {
        let io = Arc::new(IoScope::default());
        let (fds, budget) = (Arc::clone(&self.fds), Arc::clone(&self.budget));
        RunWriter::create(self.path.clone(), kind, fds, budget, io).await
    }
}

fn is_changed(result: &Result<u32, SorterError>) -> bool {
    matches!(result, Err(SorterError::FileChanged(_)))
}

fn write(path: &Path, bytes: &[u8]) {
    std::fs::write(path, bytes).unwrap();
}

#[tokio::test]
async fn no_text_of_a_row_is_in_the_file() {
    let fixture = Fixture::new();
    let mut writer = fixture.create(FileKind::Run).await.unwrap();
    for row in 0..500 {
        let text = format!("a readable text {row}");
        writer.write_row(&RunRow::new(row, text)).await.unwrap();
    }
    let file = writer.finish().await.unwrap();
    let bytes = std::fs::read(&fixture.path).unwrap();
    let text = b"readable";
    assert!(!bytes.windows(text.len()).any(|window| window == text));
    assert_eq!(fixture.drain(file).await.unwrap(), 500);
}

#[tokio::test]
async fn every_kind_of_change_is_an_error() {
    let fixture = Fixture::new();
    let file = fixture.write(&Arc::new(IoScope::default())).await;
    let intact = std::fs::read(&fixture.path).unwrap();
    // In a length, in the first row, in the middle and in the last tag.
    for at in [0, 3, 4, 100, intact.len() / 2, intact.len() - 1] {
        let mut changed = intact.clone();
        changed[at] ^= 1;
        write(&fixture.path, &changed);
        let result = fixture.drain(file.clone()).await;
        // A length can also ask for more memory than there is.
        let refused = matches!(result, Err(SorterError::MemoryBudget { .. }));
        assert!(refused || is_changed(&result), "byte {at}");
    }
    for length in [0, 3, 100, intact.len() / 2, intact.len() - 1] {
        write(&fixture.path, &intact[..length]);
        assert!(is_changed(&fixture.drain(file.clone()).await), "{length}");
    }
    // The first two records are equally long.
    let length = u32::from_le_bytes(intact[..4].try_into().unwrap()) as usize + 20;
    assert_eq!(intact[..4], intact[length..length + 4]);
    let mut swapped = intact.clone();
    swapped[..2 * length].rotate_left(length);
    write(&fixture.path, &swapped);
    assert!(is_changed(&fixture.drain(file.clone()).await), "swapped");
    // A file with the same rows under another key.
    fixture.write(&Arc::new(IoScope::default())).await;
    assert!(is_changed(&fixture.drain(file.clone()).await), "other file");
    write(&fixture.path, &intact);
    assert_eq!(fixture.drain(file).await.unwrap(), super::ROWS);
}

#[tokio::test]
async fn a_writer_stops_after_a_failed_write() {
    let fixture = Fixture::new();
    let mut writer = fixture.create(FileKind::Run).await.unwrap();
    std::fs::remove_file(&fixture.path).unwrap();
    std::fs::create_dir(&fixture.path).unwrap();
    writer.write_row(&RunRow::new(1, "one")).await.unwrap();
    assert!(matches!(writer.flush().await, Err(SorterError::Io(_))));
    std::fs::remove_dir(&fixture.path).unwrap();
    write(&fixture.path, b"");
    writer.write_row(&RunRow::new(2, "two")).await.unwrap();
    assert!(matches!(
        writer.finish().await,
        Err(SorterError::SessionFailed)
    ));
    assert!(std::fs::read(&fixture.path).unwrap().is_empty());
}

#[tokio::test]
async fn a_writer_stops_after_a_cancelled_write() {
    let fixture = Fixture::new();
    let mut writer = fixture.create(FileKind::Run).await.unwrap();
    writer.write_row(&RunRow::new(1, "one")).await.unwrap();
    cancel(writer.flush(), &fixture.fds).await;
    let written = std::fs::read(&fixture.path).unwrap();
    assert!(!written.is_empty(), "the file operation went on");
    writer.write_row(&RunRow::new(2, "two")).await.unwrap();
    assert!(matches!(
        writer.flush().await,
        Err(SorterError::SessionFailed)
    ));
    assert!(matches!(
        writer.finish().await,
        Err(SorterError::SessionFailed)
    ));
    assert_eq!(std::fs::read(&fixture.path).unwrap(), written);
}

#[tokio::test]
async fn a_row_that_cannot_be_encoded_leaves_nothing_readable() {
    struct Broken;
    impl serde::Serialize for Broken {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::{
                Error,
                SerializeTuple,
            };
            let mut tuple = serializer.serialize_tuple(2)?;
            tuple.serialize_element("half a readable row")?;
            Err(S::Error::custom("no more"))
        }
    }
    let fixture = Fixture::new();
    let mut writer = fixture.create(FileKind::Run).await.unwrap();
    let broken = writer.write_row(&RunRow::new(0u32, Broken)).await;
    assert!(matches!(broken, Err(SorterError::Encode(_))));
    let row = RunRow::new(0u32, "whole".to_owned());
    writer.write_row(&row).await.unwrap();
    let file = writer.finish().await.unwrap();
    let bytes = std::fs::read(&fixture.path).unwrap();
    assert!(!bytes.windows(8).any(|window| window == b"readable"));
    assert_eq!(fixture.drain(file).await.unwrap(), 1);
}

#[tokio::test]
async fn without_a_random_key_there_is_no_file() {
    for kind in [FileKind::Run, FileKind::Replay] {
        let fixture = Fixture::new();
        NO_RANDOM.set(true);
        let created = fixture.create(kind).await;
        NO_RANDOM.set(false);
        assert!(matches!(created, Err(SorterError::NoRandomKey(_))));
        assert!(!fixture.path.exists());
    }
}
