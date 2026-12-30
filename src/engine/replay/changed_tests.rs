//! Replay files hold nothing readable and are accepted only unchanged.

use super::ReplayWriter;
use crate::SorterError;
use crate::engine::seal::tests::NO_RANDOM;

#[tokio::test]
async fn a_growing_replay_is_never_readable_and_every_change_is_an_error() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = ReplayWriter::<String>::with_temp_dir(root.path(), 1 << 20);
    let mut prefix = writer.prefix_cursor().unwrap();
    let path = writer.inner.as_ref().unwrap().path.clone();
    for row in 0..3 {
        let text = format!("a readable text {row}");
        writer.append_with_size(text.clone(), 40).await.unwrap();
        let bytes = std::fs::read(&path).unwrap();
        assert!(!bytes.windows(8).any(|window| window == b"readable"));
        assert_eq!(prefix.next().await.unwrap(), Some(text));
    }
    let replay = writer.seal().await.unwrap();
    let intact = std::fs::read(&path).unwrap();
    let record = intact.len() / 3;

    let mut swapped = intact.clone();
    swapped[..2 * record].rotate_left(record);
    let mut flipped = intact.clone();
    flipped[record - 1] ^= 1;
    for changed in [swapped, flipped, intact[..record - 1].to_vec()] {
        std::fs::write(&path, changed).unwrap();
        let mut cursor = replay.cursor();
        assert!(matches!(
            cursor.next().await,
            Err(SorterError::FileChanged(_))
        ));
        std::fs::write(&path, &intact).unwrap();
        assert!(cursor.next().await.unwrap().is_some(), "not advanced");
    }
}

#[tokio::test]
async fn without_a_random_key_a_replay_has_no_file() {
    let root = tempfile::tempdir().unwrap();
    let mut writer = ReplayWriter::<u32>::with_temp_dir(root.path(), 1 << 20);
    let path = writer.inner.as_ref().unwrap().path.clone();
    NO_RANDOM.set(true);
    let appended = writer.append_with_size(1, 4).await;
    NO_RANDOM.set(false);
    assert!(matches!(appended, Err(SorterError::NoRandomKey(_))));
    assert!(!path.exists());
    writer.abort().await.unwrap();
}
