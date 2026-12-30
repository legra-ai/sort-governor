//! Encryption of temporary files. Every byte that this crate writes to a file
//! goes through a [`FileSeal`].
//!
//! A file consists of records, each encrypted and authenticated on its own.
//! The key is random for every file and is kept only in memory, so nobody can
//! read a file that outlives its process. The nonce is the number of the
//! record. That is safe because a file never gets two records with the same
//! number: a writer that failed or was cancelled refuses to go on.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use aes_gcm::aead::{
    AeadInOut,
    KeyInit,
};
use aes_gcm::{
    Aes256Gcm,
    Key,
};
use async_fs_io::FsError;
use zeroize::Zeroize;

use crate::engine::budget::{
    MemoryBudget,
    MemoryCharge,
};
use crate::error::SorterError;

type Nonce = aes_gcm::aead::Nonce<Aes256Gcm>;
type Tag = aes_gcm::aead::Tag<Aes256Gcm>;

/// Bytes that authenticate one record.
pub(crate) const TAG_BYTES: usize = 16;

/// Plain bytes of one record, unless a single row is longer.
pub(crate) const RECORD_BYTES: usize = 4 * 1024;

/// What a file holds. A record of one kind is not accepted as another.
#[derive(Clone, Copy, Debug)]
pub(crate) enum FileKind {
    /// Rows of a sort, in runs.
    Run = 1,
    /// Rows to read again.
    Replay = 2,
    /// Rows of a column sort.
    Columns = 3,
}

/// The key of one file. Dropping it overwrites the key.
pub(crate) struct FileSeal {
    cipher: Aes256Gcm,
    kind: FileKind,
    /// Its memory, unless the owner of the file counted that already.
    _charge: Option<MemoryCharge>,
}

impl FileSeal {
    /// A new random key for one file, which counts in `budget`.
    pub(crate) fn try_new(
        kind: FileKind,
        budget: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>, SorterError> {
        // A replay has one file and reserves this with its other metadata,
        // which it releases when the file is removed.
        let charge = match kind {
            FileKind::Replay => None,
            FileKind::Run | FileKind::Columns => Some(budget.reserve(std::mem::size_of::<Self>())?),
        };
        let mut key = Key::<Aes256Gcm>::default();
        random(&mut key).map_err(|error| SorterError::NoRandomKey(error.to_string()))?;
        let cipher = Aes256Gcm::new(&key);
        key.as_mut_slice().zeroize();
        Ok(Arc::new(Self {
            cipher,
            kind,
            _charge: charge,
        }))
    }

    /// Encrypt record `number` in place and return what authenticates it.
    pub(crate) fn seal(
        &self,
        number: u64,
        bytes: &mut [u8],
    ) -> Result<[u8; TAG_BYTES], SorterError> {
        let about = self.about(bytes.len());
        self.cipher
            .encrypt_inout_detached(&Self::nonce(number), &about, bytes.into())
            .map(Into::into)
            .map_err(|_| SorterError::RunLimit)
    }

    /// Decrypt record `number` in place. `false` if these are not the bytes
    /// that were sealed under this number.
    #[must_use]
    pub(crate) fn open(&self, number: u64, bytes: &mut [u8], tag: [u8; TAG_BYTES]) -> bool {
        let about = self.about(bytes.len());
        self.cipher
            .decrypt_inout_detached(&Self::nonce(number), &about, bytes.into(), &Tag::from(tag))
            .is_ok()
    }

    fn nonce(number: u64) -> Nonce {
        let mut nonce = Nonce::default();
        nonce[..8].copy_from_slice(&number.to_le_bytes());
        nonce
    }

    /// What is authenticated beside the bytes and their number.
    fn about(&self, length: usize) -> [u8; 9] {
        let mut about = [self.kind as u8; 9];
        about[1..].copy_from_slice(&(length as u64).to_le_bytes());
        about
    }
}

impl fmt::Debug for FileSeal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FileSeal")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

/// Create the scratch directory of one sort, for the current user only.
pub(crate) async fn ensure_private_dir(directory: &Path) -> Result<(), FsError> {
    async_fs_io::ensure_dir(directory).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let private = std::fs::Permissions::from_mode(0o700);
        async_fs_io::set_permissions(directory, private).await?;
    }
    Ok(())
}

fn random(bytes: &mut [u8]) -> Result<(), getrandom::Error> {
    #[cfg(test)]
    if tests::NO_RANDOM.get() {
        return Err(getrandom::Error::UNSUPPORTED);
    }
    getrandom::fill(bytes)
}

#[cfg(test)]
pub(crate) mod tests;
