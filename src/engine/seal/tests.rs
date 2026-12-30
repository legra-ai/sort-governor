//! What a sealed record accepts.

use std::cell::Cell;
use std::sync::Arc;

use tokio::sync::Semaphore;

use super::{
    FileKind,
    FileSeal,
};
use crate::engine::budget::MemoryBudget;
use crate::error::SorterError;

thread_local! {
    /// Makes the operating system give no random bytes to this thread.
    pub(crate) static NO_RANDOM: Cell<bool> = const { Cell::new(false) };
}

fn key(kind: FileKind) -> Result<Arc<FileSeal>, SorterError> {
    FileSeal::try_new(kind, &MemoryBudget::new(1 << 20))
}

/// Poll `operation` once, so that its file operation starts, then drop it.
/// Returns when the file operation, which nobody can stop, has ended.
pub(crate) async fn cancel<T>(operation: impl Future<Output = T>, fds: &Semaphore) {
    tokio::select! {
        biased;
        _ = operation => panic!("ended before it was cancelled"),
        () = std::future::ready(()) => {}
    }
    // Every test here has two permits; the running operation holds one.
    drop(fds.acquire_many(2).await.unwrap());
}

const ROW: &[u8] = b"a row that nobody may read";

#[test]
fn a_record_opens_only_as_itself() {
    let seal = key(FileKind::Run).unwrap();
    let mut sealed = ROW.to_vec();
    let tag = seal.seal(7, &mut sealed).unwrap();
    assert_ne!(sealed, ROW);
    assert!(!seal.open(8, &mut sealed.clone(), tag), "another number");
    assert!(!seal.open(7, &mut sealed[1..].to_vec(), tag), "shorter");
    let other = key(FileKind::Run).unwrap();
    assert!(!other.open(7, &mut sealed.clone(), tag), "another file");
    let kind = FileSeal {
        cipher: seal.cipher.clone(),
        kind: FileKind::Replay,
        _charge: None,
    };
    assert!(!kind.open(7, &mut sealed.clone(), tag), "another kind");
    assert!(seal.open(7, &mut sealed, tag));
    assert_eq!(sealed, ROW);
}

#[test]
fn the_same_record_differs_between_files() {
    let sealed = || {
        let mut bytes = ROW.to_vec();
        let seal = key(FileKind::Run).unwrap();
        seal.seal(0, &mut bytes).unwrap();
        bytes
    };
    assert_ne!(sealed(), sealed());
}

#[test]
fn without_random_bytes_there_is_no_key() {
    NO_RANDOM.set(true);
    let seal = key(FileKind::Run);
    NO_RANDOM.set(false);
    assert!(matches!(seal, Err(SorterError::NoRandomKey(_))));
}

#[test]
fn a_key_counts_in_the_budget_and_does_not_show_itself() {
    let budget = MemoryBudget::new(1 << 20);
    let seal = FileSeal::try_new(FileKind::Run, &budget).unwrap();
    assert_eq!(budget.used(), size_of::<FileSeal>() as u64);
    assert_eq!(format!("{seal:?}"), "FileSeal { kind: Run, .. }");
    drop(seal);
    assert_eq!(budget.used(), 0);
    let none = FileSeal::try_new(FileKind::Run, &MemoryBudget::new(0));
    assert!(matches!(none, Err(SorterError::MemoryBudget { .. })));
}
