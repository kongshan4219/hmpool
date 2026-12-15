//! redb 2.x performs I/O in Database::drop and cannot report those errors. Observe
//! the actual backend calls, then reclaim and close the original file (not a clone).
use super::{StorageError, classify_io_error, err_with_kind, map_db_open_err};
use crate::error::{close_file, collect_error};
use anyhow::{Context, Result};
use redb::{Builder, Database, StorageBackend};
use std::fs::File;
use std::io;
#[cfg(not(unix))]
use std::io::{Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex};

type Fault = Arc<Mutex<Option<(StorageError, String)>>>;

pub(super) struct BackendGuard {
    fault: Fault,
    finish: Box<dyn FnOnce() -> Result<()> + Send + Sync>,
}

impl BackendGuard {
    pub fn check(&self) -> Result<()> {
        match &*self.fault.lock().unwrap_or_else(|p| p.into_inner()) {
            Some((kind, message)) => Err(err_with_kind(*kind, message)),
            None => Ok(()),
        }
    }

    // Called only after Database and its final allocator/header writes have been dropped.
    pub fn close(self) -> Result<()> {
        let mut result = self.check();
        collect_error(&mut result, (self.finish)());
        result
    }
}

#[derive(Debug)]
struct Observed<B> {
    backend: Arc<B>,
    fault: Fault,
}

impl<B> Observed<B> {
    fn observe<T>(&self, op: &str, result: io::Result<T>) -> io::Result<T> {
        result.inspect_err(|err| {
            self.fault
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get_or_insert_with(|| {
                    (classify_io_error(err), format!("metadata.redb {op}: {err}"))
                });
        })
    }
}

impl<B: StorageBackend> StorageBackend for Observed<B> {
    fn len(&self) -> io::Result<u64> {
        self.observe("len", self.backend.len())
    }
    fn set_len(&self, n: u64) -> io::Result<()> {
        self.observe("set_len", self.backend.set_len(n))
    }
    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.observe("read", self.backend.read(offset, len))
    }
    fn write(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.observe("write", self.backend.write(offset, data))
    }
    fn sync_data(&self, eventual: bool) -> io::Result<()> {
        self.observe("sync", self.backend.sync_data(eventual))
    }
}

pub(super) fn open<B: StorageBackend>(
    backend: B,
    label: &str,
    close: fn(B) -> Result<()>,
) -> Result<(Database, BackendGuard)> {
    let backend = Arc::new(backend);
    let fault = Fault::default();
    let db = Builder::new()
        .create_with_backend(Observed {
            backend: backend.clone(),
            fault: fault.clone(),
        })
        .map_err(|err| map_db_open_err(err, label))?;
    let finish = Box::new(move || {
        close(
            Arc::try_unwrap(backend)
                .map_err(|_| err_with_kind(StorageError::Busy, "metadata.redb 后端仍被引用"))?,
        )
    });
    Ok((db, BackendGuard { fault, finish }))
}

#[derive(Debug)]
struct PinnedFile {
    file: File,
    #[cfg(not(unix))]
    cursor: Mutex<()>,
}

impl StorageBackend for PinnedFile {
    fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }
    fn read(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0; len];
        #[cfg(unix)]
        self.file.read_exact_at(&mut bytes, offset)?;
        #[cfg(not(unix))]
        {
            let _cursor = self
                .cursor
                .lock()
                .map_err(|_| io::Error::other("metadata cursor poisoned"))?;
            let mut file = &self.file;
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(&mut bytes)?;
        }
        Ok(bytes)
    }
    fn write(&self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        #[cfg(unix)]
        {
            self.file.write_all_at(bytes, offset)
        }
        #[cfg(not(unix))]
        {
            let _cursor = self
                .cursor
                .lock()
                .map_err(|_| io::Error::other("metadata cursor poisoned"))?;
            let mut file = &self.file;
            file.seek(SeekFrom::Start(offset))?;
            file.write_all(bytes)
        }
    }
    fn sync_data(&self, _: bool) -> io::Result<()> {
        #[cfg(test)]
        super::PROFILE_SYNCS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.file.sync_data()
    }
}

pub(super) fn open_file(file: File, label: &str) -> Result<(Database, BackendGuard)> {
    file.try_lock()
        .with_context(|| format!("锁定元数据文件 {label}"))?;
    let backend = PinnedFile {
        file,
        #[cfg(not(unix))]
        cursor: Mutex::new(()),
    };
    open(backend, label, |backend| {
        let file = backend.file;
        let mut result = file
            .sync_all()
            .map_err(crate::error::storage_io_error)
            .context("metadata.redb 最后同步");
        collect_error(&mut result, close_file(file).context("metadata.redb close"));
        result
    })
}
