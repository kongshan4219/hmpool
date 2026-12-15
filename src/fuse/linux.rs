mod gate;
mod writes;
use super::writes::WriteRequest;
use gate::{Ingress, UnmountGate};
use writes::{WriteQueue, WriteReply};

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::FromRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::atomic::{AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use fuser::{
    BsdFileFlags, Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags,
    Generation, INodeNo, InitFlags, KernelConfig, LockOwner, MountOption, OpenFlags, Owner,
    RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry,
    ReplyOpen, ReplyStatfs, ReplyWrite, Request, Session, SessionACL, TimeOrNow, WriteFlags,
};

use super::{
    FsyncEvent, FuseHooks, InitEvent, MountConfig, OpenEvent, TruncateEvent, WriteEvent,
    ensure_path_outside_dirs,
};
use crate::engine::{
    Engine, InodeAttr, InodeKind, MountedEngine, SetAttr, Timestamp, storage_error,
};
use crate::error::StorageError;

const TTL: Duration = Duration::ZERO;
const MAX_WRITE_BYTES: u32 = 1024 * 1024;
const BLOCK_SIZE: u32 = 4096;

type DirEntries = Vec<(u64, FileType, Vec<u8>)>;

struct OpenDirStream {
    entries: Arc<DirEntries>,
    consumed: bool,
}

thread_local! {
    static HANDSHAKE_CAPTURE_ACTIVE: Cell<bool> = const { Cell::new(false) };
    static HANDSHAKE_WIRE_INIT: Cell<Option<(u64, u32)>> = const { Cell::new(None) };
}

struct HandshakeLogCapture;

static HANDSHAKE_LOGGER: HandshakeLogCapture = HandshakeLogCapture;
static LOGGER_INSTALLED: OnceLock<bool> = OnceLock::new();

fn ensure_handshake_logger() -> bool {
    *LOGGER_INSTALLED.get_or_init(|| {
        if log::set_logger(&HANDSHAKE_LOGGER).is_ok() {
            log::set_max_level(log::LevelFilter::Debug);
            true
        } else {
            false
        }
    })
}

fn parse_init_response_debug(msg: &str) -> Option<(u64, u32)> {
    if !msg.starts_with("INIT response:") {
        return None;
    }
    let flags_part = msg.split("flags 0x").nth(1)?;
    let flags_hex = flags_part.split([',', ' ']).next()?;
    let flags = u64::from_str_radix(flags_hex, 16).ok()?;
    let max_write_part = msg.split("max write ").nth(1)?;
    let max_write_str = max_write_part.split([',', ' ']).next()?;
    let max_write = max_write_str.parse::<u32>().ok()?;
    Some((flags, max_write))
}

impl log::Log for HandshakeLogCapture {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() <= log::Level::Debug && metadata.target().starts_with("fuser::session")
    }

    fn log(&self, record: &log::Record<'_>) {
        if !self.enabled(record.metadata()) {
            return;
        }
        HANDSHAKE_CAPTURE_ACTIVE.with(|active| {
            if !active.get() {
                return;
            }
            let msg = format!("{}", record.args());
            if let Some(parsed) = parse_init_response_debug(&msg) {
                HANDSHAKE_WIRE_INIT.with(|slot| slot.set(Some(parsed)));
            }
        });
    }

    fn flush(&self) {}
}

struct HandshakeCaptureGuard;

impl HandshakeCaptureGuard {
    fn start() -> Self {
        HANDSHAKE_WIRE_INIT.with(|slot| slot.set(None));
        HANDSHAKE_CAPTURE_ACTIVE.with(|active| active.set(true));
        Self
    }

    fn take(&self) -> Option<(u64, u32)> {
        HANDSHAKE_WIRE_INIT.with(|slot| slot.take())
    }
}

impl Drop for HandshakeCaptureGuard {
    fn drop(&mut self) {
        HANDSHAKE_CAPTURE_ACTIVE.with(|active| active.set(false));
        HANDSHAKE_WIRE_INIT.with(|slot| slot.set(None));
    }
}

#[derive(Clone, Copy, Debug)]
struct KernelInitSeen {
    abi_major: u32,
    abi_minor: u32,
    kernel_capabilities: u64,
}

fn map_errno(error: anyhow::Error) -> Errno {
    errno_for(&error)
}

fn errno_for(error: &anyhow::Error) -> Errno {
    match storage_error(error) {
        Some(StorageError::NotFound | StorageError::MissingPath) => Errno::ENOENT,
        Some(StorageError::AlreadyExists) => Errno::EEXIST,
        Some(
            StorageError::InvalidName | StorageError::InvalidPath | StorageError::InvalidArgument,
        ) => Errno::EINVAL,
        Some(StorageError::OperationNotPermitted) => Errno::EPERM,
        Some(StorageError::TooManyLinks) => Errno::EMLINK,
        Some(StorageError::NameTooLong) => Errno::ENAMETOOLONG,
        Some(StorageError::NotDirectory) => Errno::ENOTDIR,
        Some(StorageError::IsDirectory) => Errno::EISDIR,
        Some(StorageError::DirectoryNotEmpty) => Errno::ENOTEMPTY,
        Some(StorageError::FileTooLarge) => Errno::EFBIG,
        Some(StorageError::PermissionDenied) => Errno::EACCES,
        Some(StorageError::NoSpace) => Errno::ENOSPC,
        Some(StorageError::ReadOnlyFs) => Errno::EROFS,
        Some(StorageError::Busy) => Errno::EBUSY,
        Some(
            StorageError::IoError
            | StorageError::EmptyDirectory
            | StorageError::MissingMetadataFile
            | StorageError::LegacyUnversioned
            | StorageError::UnsupportedVersion
            | StorageError::CorruptMetadata
            | StorageError::IdentityMismatch
            | StorageError::ZoneTailMismatch,
        )
        | None => Errno::EIO,
    }
}

fn to_file_type(kind: InodeKind) -> FileType {
    match kind {
        InodeKind::RegularFile => FileType::RegularFile,
        InodeKind::Directory => FileType::Directory,
        InodeKind::Symlink => FileType::Symlink,
    }
}

fn to_file_attr(attr: InodeAttr) -> FileAttr {
    FileAttr {
        ino: INodeNo(attr.inode),
        size: attr.size,
        blocks: attr.size.div_ceil(512),
        atime: attr.atime.to_system_time(),
        mtime: attr.mtime.to_system_time(),
        ctime: attr.ctime.to_system_time(),
        crtime: attr.crtime.to_system_time(),
        kind: to_file_type(attr.kind),
        perm: attr.mode,
        nlink: attr.nlink,
        uid: attr.uid,
        gid: attr.gid,
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

type FuseResult<T> = Result<T, Errno>;

#[derive(Default)]
struct InodeRefs {
    opens: u64,
    lookups: u64,
    // An unlink or overwrite touched this inode. Only the Store decides whether nlink is zero.
    reap_candidate: bool,
}

struct Handle {
    inode: u64,
    observer: bool,
    directory: Option<OpenDirStream>,
}

#[derive(Default)]
struct SessionRefs {
    inodes: HashMap<u64, InodeRefs>,
    handles: HashMap<FileHandle, Handle>,
    last_fh: u64,
}

impl SessionRefs {
    fn lookup(&mut self, inode: u64) {
        self.inodes.entry(inode).or_default().lookups += 1;
    }

    fn open(
        &mut self,
        gate: &Ingress,
        inode: u64,
        directory: Option<OpenDirStream>,
        observer: bool,
    ) -> FileHandle {
        self.last_fh += 1;
        let fh = FileHandle(self.last_fh);
        self.handles.insert(
            fh,
            Handle {
                inode,
                directory,
                observer,
            },
        );
        if !observer {
            gate.opened();
        }
        self.inodes.entry(inode).or_default().opens += 1;
        fh
    }

    fn has_opens(&self, inode: u64) -> bool {
        self.inodes.get(&inode).is_some_and(|r| r.opens != 0)
    }

    fn check_handle(&self, inode: u64, fh: FileHandle, directory: bool) -> FuseResult<()> {
        match self.handles.get(&fh) {
            Some(h) if h.inode == inode && h.directory.is_some() == directory => Ok(()),
            _ => Err(Errno::EBADF),
        }
    }

    fn reap_if_idle(&mut self, engine: &Engine, inode: u64) -> FuseResult<()> {
        let Some(refs) = self.inodes.get(&inode) else {
            return Ok(());
        };
        if refs.opens == 0 {
            let forgotten = refs.lookups == 0;
            if refs.reap_candidate {
                engine.reap_orphan(inode, forgotten).map_err(map_errno)?;
            }
            if forgotten {
                self.inodes.remove(&inode);
            }
        }
        Ok(())
    }

    fn detached(&mut self, engine: &Engine, gate: &Ingress, inode: u64) {
        // The name change has committed. A separate reclamation failure must not tell the
        // kernel to keep the old dentry. Keep the candidate for RELEASE/FORGET or recovery.
        self.inodes.entry(inode).or_default().reap_candidate = true;
        if let Err(errno) = self.reap_if_idle(engine, inode) {
            gate.latch(format!("命名事务已提交，延后回收 inode {inode}：{errno:?}"));
            eprintln!("命名事务已提交，延后回收 inode {inode}：{errno:?}");
        }
    }
}

// Keep the permit through the reply. WRITE moves it into the quota waiter instead.
macro_rules! admitted {
    ($admission:expr, $reply:expr) => {
        match $admission {
            Ok(permit) => permit,
            Err(errno) => {
                $reply.error(errno);
                return;
            }
        }
    };
}

pub struct HmpoolFs {
    gate: Arc<Ingress>,
    writes: WriteQueue,
    engine: MountedEngine,
    hooks: Arc<dyn FuseHooks>,
    // One exclusive section covers the Engine namespace transaction AND the corresponding
    // reference transition. Shared I/O sections pin the content through the Engine call.
    refs: RwLock<SessionRefs>,
    kernel_init: Arc<Mutex<Option<KernelInitSeen>>>,
}

impl HmpoolFs {
    fn new(
        gate: Arc<Ingress>,
        writes: WriteQueue,
        engine: MountedEngine,
        hooks: Arc<dyn FuseHooks>,
        kernel_init: Arc<Mutex<Option<KernelInitSeen>>>,
    ) -> Self {
        Self {
            gate,
            writes,
            engine,
            hooks,
            refs: RwLock::default(),
            kernel_init,
        }
    }

    fn change<T>(&self, op: impl FnOnce(&mut SessionRefs) -> FuseResult<T>) -> FuseResult<T> {
        let mut refs = self.refs.write().map_err(|_| Errno::EIO)?;
        op(&mut refs)
    }

    fn observe<T>(&self, op: impl FnOnce(&SessionRefs) -> FuseResult<T>) -> FuseResult<T> {
        let refs = self.refs.read().map_err(|_| Errno::EIO)?;
        op(&refs)
    }

    fn entry(&self, reply: ReplyEntry, op: impl FnOnce() -> Result<InodeAttr>) {
        match self.change(|refs| {
            let attr = op().map_err(map_errno)?;
            refs.lookup(attr.inode);
            Ok(attr)
        }) {
            Ok(attr) => reply.entry(&TTL, &to_file_attr(attr), Generation(0)),
            Err(errno) => reply.error(errno),
        }
    }

    fn remove(&self, parent: INodeNo, name: &OsStr, directory: bool, reply: ReplyEmpty) {
        let _permit = admitted!(self.gate.admit(false), reply);
        match self.change(|refs| {
            let inode = self
                .engine
                .remove_entry(parent.into(), name.as_bytes(), directory)
                .map_err(map_errno)?;
            refs.detached(&self.engine, &self.gate, inode);
            Ok(())
        }) {
            Ok(()) => reply.ok(),
            Err(errno) => reply.error(errno),
        }
    }

    fn close(&self, ino: INodeNo, fh: FileHandle, directory: bool, reply: ReplyEmpty) {
        let inode = ino.into();
        let cleanup = self.gate.cleanup();
        // Consume the final reference even if reclamation or the reply fails.
        let result = self.change(|refs| {
            refs.check_handle(inode, fh, directory)?;
            let handle = refs.handles.remove(&fh).ok_or(Errno::EBADF)?;
            if !handle.observer {
                self.gate.released();
            }
            refs.inodes.get_mut(&inode).ok_or(Errno::EIO)?.opens -= 1;
            if cleanup.is_some() {
                refs.reap_if_idle(&self.engine, inode)?;
            }
            if !directory && !refs.has_opens(inode) {
                self.engine.note_closed(inode);
            }
            Ok(())
        });
        // No refs lock here, but still in-flight until the result is latched/replied.
        let result = result.and_then(|()| {
            if directory {
                Ok(())
            } else {
                self.hooks.on_unmount_phase("release").map_err(map_errno)
            }
        });
        match result {
            Ok(()) => reply.ok(),
            Err(errno) => {
                // Linux need not propagate a RELEASE reply error to close(2).
                let error = anyhow!("EIO: FUSE RELEASE inode {inode}：{errno:?}");
                self.engine.record_error(&error);
                self.gate.latch(error.to_string());
                eprintln!("FUSE 释放句柄 {fh:?}（inode {inode}）失败：{errno:?}");
                reply.error(errno);
            }
        }
    }

    fn snapshot_dir_entries(&self, dir_ino: u64) -> Result<Arc<DirEntries>> {
        let parent_ino = self.engine.parent_of(dir_ino)?;
        let list = self.engine.list_dir(dir_ino)?;
        let mut entries: DirEntries = Vec::with_capacity(list.len() + 2);
        entries.push((dir_ino, FileType::Directory, b".".to_vec()));
        entries.push((parent_ino, FileType::Directory, b"..".to_vec()));
        for item in list {
            entries.push((item.inode, to_file_type(item.kind), item.name));
        }
        Ok(Arc::new(entries))
    }
}

impl Filesystem for HmpoolFs {
    fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> io::Result<()> {
        let _ = config.set_max_write(MAX_WRITE_BYTES);
        // Intentionally do NOT enable FUSE_WRITEBACK_CACHE, FUSE_NO_OPEN_SUPPORT,
        // FUSE_NO_OPENDIR_SUPPORT, or remote lock flags.
        let abi = config.kernel_abi();
        if let Ok(mut slot) = self.kernel_init.lock() {
            *slot = Some(KernelInitSeen {
                abi_major: abi.0,
                abi_minor: abi.1,
                kernel_capabilities: config.capabilities().bits(),
            });
        }
        Ok(())
    }

    fn destroy(&mut self) {
        // FORGET (and on disconnect RELEASE) is not guaranteed for every inode at unmount.
        let Some(_cleanup) = self.gate.cleanup() else {
            return;
        };
        let refs = self.refs.get_mut().unwrap_or_else(|err| err.into_inner());
        for (&inode, r) in &refs.inodes {
            if r.reap_candidate
                && let Err(err) = self.engine.reap_orphan(inode, true)
            {
                self.gate
                    .latch(format!("FUSE 会话结束时回收 inode {inode} 失败：{err:#}"));
                eprintln!("FUSE 会话结束时回收 inode {inode} 失败：{err:#}");
            }
        }
    }

    fn forget(&self, _req: &Request, ino: INodeNo, nlookup: u64) {
        let inode = ino.into();
        let cleanup = self.gate.cleanup();
        if let Err(errno) = self.change(|refs| {
            if let Some(r) = refs.inodes.get_mut(&inode) {
                r.lookups = r.lookups.saturating_sub(nlookup);
            }
            if cleanup.is_some() {
                refs.reap_if_idle(&self.engine, inode)?;
            }
            Ok(())
        }) {
            self.gate
                .latch(format!("FUSE FORGET 回收 inode {inode} 失败：{errno:?}"));
            // FORGET has no reply. Keep the candidate for destroy (or startup recovery).
            eprintln!("FUSE FORGET 回收 inode {inode} 失败：{errno:?}");
        }
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        self.entry(reply, || {
            self.engine
                .lookup_in_bytes(parent.into(), name.as_bytes())?
                .ok_or_else(|| StorageError::NotFound.into())
        });
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        match self.observe(|_| self.engine.stat(ino.into()).map_err(map_errno)) {
            Ok(Some(attr)) => reply.attr(&TTL, &to_file_attr(attr)),
            Ok(None) => reply.error(Errno::ENOENT),
            Err(errno) => reply.error(errno),
        }
    }

    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        ctime: Option<std::time::SystemTime>,
        _fh: Option<FileHandle>,
        _crtime: Option<std::time::SystemTime>,
        _chgtime: Option<std::time::SystemTime>,
        _bkuptime: Option<std::time::SystemTime>,
        _flags: Option<BsdFileFlags>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        let inode = u64::from(ino);
        let now = Timestamp::now();
        let changes = SetAttr {
            size,
            mode: mode.map(|m| (m & 0o7777) as u16),
            uid,
            gid,
            atime: atime.map(|t| match t {
                TimeOrNow::Now => now,
                TimeOrNow::SpecificTime(ts) => Timestamp::from_system_time(ts),
            }),
            mtime: mtime.map(|t| match t {
                TimeOrNow::Now => now,
                TimeOrNow::SpecificTime(ts) => Timestamp::from_system_time(ts),
            }),
            ctime: ctime.map(Timestamp::from_system_time),
        };

        match self.change(|refs| {
            // An O_PATH reference can outlive all OPEN handles. Never regrow a reaped shell.
            if size.is_some()
                && refs
                    .inodes
                    .get(&inode)
                    .is_some_and(|r| r.reap_candidate && r.opens == 0)
                && self
                    .engine
                    .stat(inode)
                    .map_err(map_errno)?
                    .is_some_and(|a| a.nlink == 0)
            {
                return Err(Errno::ESTALE);
            }
            self.engine.setattr(inode, changes).map_err(map_errno)
        }) {
            Ok((attr, tx_seq)) => {
                if size.is_some() {
                    self.hooks.on_truncate(&TruncateEvent {
                        inode,
                        size: attr.size,
                        generation: attr.generation,
                        tx_seq,
                    });
                }
                reply.attr(&TTL, &to_file_attr(attr));
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn mknod(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _rdev: u32,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        if !matches!(mode & libc::S_IFMT, 0 | libc::S_IFREG) {
            reply.error(Errno::EOPNOTSUPP);
            return;
        }
        self.entry(reply, || {
            self.engine
                .create_or_open_in_bytes(
                    parent.into(),
                    name.as_bytes(),
                    (mode & !umask & 0o7777) as u16,
                    owner.uid,
                    owner.gid,
                    true,
                    false,
                )
                .map(|(attr, _, _)| attr)
        });
    }

    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        self.entry(reply, || {
            self.engine
                .mkdir_bytes(
                    parent.into(),
                    name.as_bytes(),
                    (mode & !umask & 0o7777) as u16,
                    owner.uid,
                    owner.gid,
                )
                .map(|(attr, _)| attr)
        });
    }

    fn link(&self, _req: &Request, ino: INodeNo, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let _permit = admitted!(self.gate.admit(false), reply);
        self.entry(reply, || {
            self.engine.link(ino.into(), parent.into(), name.as_bytes())
        });
    }

    fn symlink(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        target: &Path,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        self.entry(reply, || {
            self.engine.symlink(
                parent.into(),
                name.as_bytes(),
                target.as_os_str().as_bytes(),
                owner.uid,
                owner.gid,
            )
        });
    }

    fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
        let _permit = admitted!(self.gate.admit(false), reply);
        match self.observe(|_| self.engine.readlink(ino.into()).map_err(map_errno)) {
            Ok(bytes) => reply.data(&bytes),
            Err(errno) => reply.error(errno),
        }
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        self.remove(parent, name, false, reply);
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        self.remove(parent, name, true, reply);
    }

    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        _owner: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        if flags.bits() & !RenameFlags::RENAME_NOREPLACE.bits() != 0 {
            reply.error(Errno::EINVAL);
            return;
        }
        match self.change(|refs| {
            if let Some(inode) = self
                .engine
                .rename(
                    parent.into(),
                    name.as_bytes(),
                    newparent.into(),
                    newname.as_bytes(),
                    flags.contains(RenameFlags::RENAME_NOREPLACE),
                )
                .map_err(map_errno)?
            {
                refs.detached(&self.engine, &self.gate, inode);
            }
            Ok(())
        }) {
            Ok(()) => reply.ok(),
            Err(errno) => reply.error(errno),
        }
    }

    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        flags: i32,
        _kill_suid_gid: bool,
        owner: Owner,
        reply: ReplyCreate,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        let exclusive = (flags & libc::O_EXCL) != 0;
        let truncate = (flags & libc::O_TRUNC) != 0;
        match self.change(|refs| {
            let (attr, created, _) = self
                .engine
                .create_or_open_in_bytes(
                    parent.into(),
                    name.as_bytes(),
                    (mode & !umask & 0o7777) as u16,
                    owner.uid,
                    owner.gid,
                    exclusive,
                    truncate,
                )
                .map_err(map_errno)?;
            refs.lookup(attr.inode);
            let fh = refs.open(&self.gate, attr.inode, None, false);
            Ok((attr, created, fh))
        }) {
            Ok((attr, created, fh)) => {
                let fopen_flags = FopenFlags::FOPEN_KEEP_CACHE;
                self.hooks.on_open(&OpenEvent {
                    inode: attr.inode,
                    fh: fh.into(),
                    open_flags: flags,
                    fopen_flags: fopen_flags.bits(),
                    direct_io: fopen_flags.contains(FopenFlags::FOPEN_DIRECT_IO),
                    created,
                });
                reply.created(&TTL, &to_file_attr(attr), Generation(0), fh, fopen_flags);
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn open(
        &self,
        _req: &Request,
        ino: INodeNo,
        flags: OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        let inode = u64::from(ino);
        match self.change(|refs| {
            let attr = self
                .engine
                .stat(inode)
                .map_err(map_errno)?
                .ok_or(Errno::ENOENT)?;
            match attr.kind {
                InodeKind::Directory => return Err(Errno::EISDIR),
                InodeKind::Symlink => return Err(Errno::ELOOP),
                InodeKind::RegularFile => (),
            }
            if attr.nlink == 0 && !refs.has_opens(inode) {
                return Err(Errno::ESTALE);
            }
            Ok(refs.open(&self.gate, inode, None, false))
        }) {
            Ok(fh) => {
                let fopen_flags = FopenFlags::FOPEN_KEEP_CACHE;
                self.hooks.on_open(&OpenEvent {
                    inode,
                    fh: fh.into(),
                    open_flags: flags.0,
                    fopen_flags: fopen_flags.bits(),
                    direct_io: fopen_flags.contains(FopenFlags::FOPEN_DIRECT_IO),
                    created: false,
                });
                reply.opened(fh, fopen_flags);
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        let inode = u64::from(ino);
        match self.observe(|refs| {
            refs.check_handle(inode, fh, false)?;
            self.engine
                .read(inode, offset, size as usize)
                .map_err(map_errno)
        }) {
            Ok(data) => {
                self.hooks.on_read(inode, offset, data.len());
                reply.data(&data);
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn write(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        write_flags: WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let writeback = write_flags.contains(WriteFlags::FUSE_WRITE_CACHE);
        let permit = admitted!(self.gate.admit(writeback), reply);
        if u32::try_from(data.len()).is_err() {
            reply.error(Errno::EINVAL);
            return;
        }
        let inode = u64::from(ino);
        // The kernel holds the file open through WRITE. Drop the session refs guard
        // before a quota wait so RELEASE on another inode can free its staged bytes.
        let handle = self.observe(|refs| {
            if writeback {
                refs.has_opens(inode).then_some(()).ok_or(Errno::ESTALE)
            } else {
                refs.check_handle(inode, fh, false)
            }
        });
        if let Err(errno) = handle {
            reply.error(errno);
            return;
        }
        if writeback && let Err(err) = self.hooks.on_unmount_phase("writeback") {
            self.engine.record_error(&err);
            reply.error(map_errno(err));
            return;
        }
        let request = WriteRequest {
            inode,
            offset,
            writeback,
            reply: WriteReply {
                permit,
                fh,
                flags: write_flags,
                reply,
            },
            progress: Default::default(),
        };
        self.writes.submit(request, data, &*self.hooks);
    }

    fn flush(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        let _cleanup = self.gate.cleanup();
        match self.observe(|refs| refs.check_handle(ino.into(), fh, false)) {
            Ok(()) => reply.ok(),
            Err(errno) => {
                self.gate
                    .latch(format!("FUSE FLUSH inode {ino:?}: {errno:?}"));
                reply.error(errno);
            }
        }
    }

    fn release(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        self.close(ino, fh, false, reply);
    }

    fn fsync(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        datasync: bool,
        reply: ReplyEmpty,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        let inode = u64::from(ino);
        match self.observe(|refs| {
            refs.check_handle(inode, fh, false)?;
            self.engine.fsync(inode).map_err(map_errno)
        }) {
            Ok(report) => {
                let staged = if self.hooks.collect_staged_on_fsync() {
                    self.engine.staged_summary().ok()
                } else {
                    None
                };
                self.hooks.on_fsync(&FsyncEvent {
                    inode,
                    fh: u64::from(fh),
                    datasync,
                    size: report.attr.size,
                    generation: report.attr.generation,
                    tx_seq: report.tx_seq,
                    staged,
                    background_flush_paused: report.background_flush_paused,
                    flush_append_count: report.flush_append_count,
                });
                reply.ok();
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn opendir(&self, req: &Request, ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        let dir_ino = u64::from(ino);
        let (_permit, observer) = admitted!(self.gate.opendir(dir_ino, req.pid()), reply);
        match self.change(|refs| {
            // The private descriptor is used only for syncfs, never directory I/O.
            let entries = if observer {
                Arc::default()
            } else {
                self.snapshot_dir_entries(dir_ino).map_err(map_errno)?
            };
            Ok(refs.open(
                &self.gate,
                dir_ino,
                Some(OpenDirStream {
                    entries,
                    consumed: false,
                }),
                observer,
            ))
        }) {
            Ok(fh) => reply.opened(fh, FopenFlags::empty()),
            Err(errno) => reply.error(errno),
        }
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let dir_ino = u64::from(ino);
        let _permit = admitted!(self.gate.admit(false), reply);
        // Keep the opendir snapshot for all continuation cookies. Refresh only on rewind.
        let snapshot = match self.change(|refs| {
            let stream = refs
                .handles
                .get_mut(&fh)
                .filter(|h| h.inode == dir_ino)
                .and_then(|h| h.directory.as_mut())
                .ok_or(Errno::EBADF)?;
            if offset == 0 && stream.consumed {
                stream.entries = self.snapshot_dir_entries(dir_ino).map_err(map_errno)?;
            }
            stream.consumed = true;
            Ok(Arc::clone(&stream.entries))
        }) {
            Ok(entries) => entries,
            Err(errno) => {
                reply.error(errno);
                return;
            }
        };

        for (index, (entry_ino, kind, name)) in snapshot
            .iter()
            .enumerate()
            .skip(usize::try_from(offset).unwrap_or(usize::MAX))
        {
            if reply.add(
                INodeNo(*entry_ino),
                (index + 1) as u64,
                *kind,
                OsStr::from_bytes(name),
            ) {
                break;
            }
        }
        reply.ok();
    }

    fn releasedir(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        reply: ReplyEmpty,
    ) {
        self.close(ino, fh, true, reply);
    }

    fn fsyncdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let _permit = admitted!(self.gate.admit(false), reply);
        let dir_ino = u64::from(ino);
        match self.observe(|refs| {
            refs.check_handle(dir_ino, fh, true)?;
            self.engine.fsync(dir_ino).map_err(map_errno)
        }) {
            Ok(report) => {
                if report.attr.kind != InodeKind::Directory {
                    reply.error(Errno::ENOTDIR);
                    return;
                }
                reply.ok();
            }
            Err(errno) => reply.error(errno),
        }
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let _permit = admitted!(self.gate.admit(false), reply);
        let Ok(cap) = self.engine.capacity_stats() else {
            reply.error(Errno::EIO);
            return;
        };
        let file_count = self
            .engine
            .list_files()
            .map(|files| files.len() as u64)
            .unwrap_or(0);
        let blocks = cap.total_capacity / u64::from(BLOCK_SIZE);
        let bfree = cap.total_remaining / u64::from(BLOCK_SIZE);
        let total_files = 65_536u64.max(file_count + 1);
        let free_files = total_files.saturating_sub(file_count);
        reply.statfs(
            blocks,
            bfree,
            bfree,
            total_files,
            free_files,
            BLOCK_SIZE,
            255,
            BLOCK_SIZE,
        );
    }
}

pub struct MountedSession {
    session: Session<HmpoolFs>,
    init_event: InitEvent,
}

impl MountedSession {
    pub fn init_event(&self) -> InitEvent {
        self.init_event
    }

    pub fn run(self) -> Result<()> {
        self.session.run().context("FUSE 会话循环退出失败")
    }

    pub fn spawn(self) -> Result<BackgroundMount> {
        let init_event = self.init_event;
        let bg = self.session.spawn().context("启动后台 FUSE 会话失败")?;
        Ok(BackgroundMount {
            inner: Some(bg),
            init_event,
        })
    }
}

pub struct BackgroundMount {
    inner: Option<fuser::BackgroundSession>,
    init_event: InitEvent,
}

impl BackgroundMount {
    pub fn init_event(&self) -> InitEvent {
        self.init_event
    }

    pub fn unmount_and_join(mut self) -> Result<()> {
        if let Some(bg) = self.inner.take() {
            bg.umount_and_join()
                .context("卸载并等待 FUSE 会话退出失败")?;
        }
        Ok(())
    }
}

impl Drop for BackgroundMount {
    fn drop(&mut self) {
        if let Some(bg) = self.inner.take() {
            let _ = bg.umount_and_join();
        }
    }
}

fn build_fuser_config(config: &MountConfig) -> Result<Config> {
    ensure!(config.threads >= 1, "FUSE 工作线程数必须大于等于 1");
    let mut cfg = Config::default();
    cfg.acl = if config.allow_other {
        SessionACL::All
    } else {
        SessionACL::Owner
    };
    cfg.n_threads = Some(config.threads);
    cfg.clone_fd = false;
    cfg.mount_options = vec![
        MountOption::FSName(config.fs_name.clone()),
        MountOption::Subtype("hmpool".to_string()),
        MountOption::RW,
        MountOption::NoSuid,
        MountOption::NoDev,
        MountOption::DefaultPermissions,
    ];
    Ok(cfg)
}

pub fn mount_session(
    engine: Arc<Engine>,
    mountpoint: &Path,
    config: &MountConfig,
    hooks: Arc<dyn FuseHooks>,
) -> Result<MountedSession> {
    mount_with_gate(engine, mountpoint, config, hooks, Ingress::new(false))
}

fn mount_with_gate(
    engine: Arc<Engine>,
    mountpoint: &Path,
    config: &MountConfig,
    hooks: Arc<dyn FuseHooks>,
    gate: Arc<Ingress>,
) -> Result<MountedSession> {
    ensure!(
        mountpoint.is_dir(),
        "挂载点不是已存在的目录：{}",
        mountpoint.display()
    );
    let logger_ready = ensure_handshake_logger();
    let capture = HandshakeCaptureGuard::start();
    let kernel_init = Arc::new(Mutex::new(None));
    let mount = MountedEngine::claim(Arc::clone(&engine))?;
    let fs = HmpoolFs::new(
        gate,
        WriteQueue::start(engine, Arc::clone(&hooks))?,
        mount,
        Arc::clone(&hooks),
        Arc::clone(&kernel_init),
    );
    let fuser_cfg = build_fuser_config(config)?;
    let mut session = Session::new(fs, mountpoint, &fuser_cfg)
        .with_context(|| format!("挂载 FUSE 到 {}", mountpoint.display()))?;

    let wire = capture.take();
    drop(capture);

    let seen = kernel_init
        .lock()
        .ok()
        .and_then(|slot| *slot)
        .ok_or_else(|| anyhow!("FUSE 握手未记录内核初始化信息"))?;
    let Some((wire_flags, wire_max_write)) = wire else {
        let _ = session.unmount();
        anyhow::bail!(
            "未能从 fuser 握手回包捕获实际协商的 FUSE_INIT 标志（logger_installed={logger_ready}）"
        );
    };

    let negotiated = InitFlags::from_bits_retain(wire_flags);
    let init_event = InitEvent {
        abi_major: seen.abi_major,
        abi_minor: seen.abi_minor,
        kernel_capabilities: seen.kernel_capabilities,
        negotiated_flags: wire_flags,
        negotiated_from_handshake: true,
        writeback_cache: negotiated.contains(InitFlags::FUSE_WRITEBACK_CACHE),
        no_open_support: negotiated.contains(InitFlags::FUSE_NO_OPEN_SUPPORT),
        no_opendir_support: negotiated.contains(InitFlags::FUSE_NO_OPENDIR_SUPPORT),
        max_write: wire_max_write,
    };

    if init_event.writeback_cache
        || init_event.no_open_support
        || init_event.no_opendir_support
        || negotiated.intersects(InitFlags::FUSE_POSIX_LOCKS | InitFlags::FUSE_FLOCK_LOCKS)
    {
        let _ = session.unmount();
        anyhow::bail!("FUSE 握手协商了被禁止的能力位：{init_event:?}");
    }

    hooks.on_init(&init_event);
    Ok(MountedSession {
        session,
        init_event,
    })
}

pub fn spawn_session(
    engine: Arc<Engine>,
    mountpoint: &Path,
    config: &MountConfig,
    hooks: Arc<dyn FuseHooks>,
) -> Result<BackgroundMount> {
    mount_session(engine, mountpoint, config, hooks)?.spawn()
}

const SIG_CMD_UNMOUNT: u8 = b'S';
const SIG_CMD_QUIT: u8 = b'Q';

static SIGNAL_PIPE_WRITER: AtomicI32 = AtomicI32::new(-1);
static IN_SIGNAL_HANDLER: AtomicUsize = AtomicUsize::new(0);

extern "C" fn handle_termination_signal(_sig: libc::c_int) {
    IN_SIGNAL_HANDLER.fetch_add(1, Ordering::AcqRel);
    let fd = SIGNAL_PIPE_WRITER.load(Ordering::Acquire);
    if fd >= 0 {
        let byte = SIG_CMD_UNMOUNT;
        // SAFETY: `write` is async-signal-safe; ignoring EAGAIN/errors is safe on non-blocking pipe.
        unsafe {
            let _ = libc::write(fd, (&raw const byte).cast(), 1);
        }
    }
    IN_SIGNAL_HANDLER.fetch_sub(1, Ordering::AcqRel);
}

struct SignalUnmountGuard {
    writer_fd: Option<File>,
    thread: Option<thread::JoinHandle<()>>,
    prev_int: libc::sighandler_t,
    prev_term: libc::sighandler_t,
}

impl SignalUnmountGuard {
    fn install(mut stop: impl FnMut() -> Result<()> + Send + 'static) -> Result<Self> {
        let mut fds = [0i32; 2];
        // SAFETY: `fds` is a valid 2-element array for pipe2.
        let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) };
        ensure!(rc == 0, "创建信号管道失败: {}", io::Error::last_os_error());
        let read_fd = fds[0];
        let write_fd = fds[1];
        // SAFETY: valid file descriptor from pipe2.
        unsafe {
            let flags = libc::fcntl(read_fd, libc::F_GETFL);
            if flags >= 0 {
                let _ = libc::fcntl(read_fd, libc::F_SETFL, flags & !libc::O_NONBLOCK);
            }
        }
        // SAFETY: transferring unique ownership of both pipe descriptors.
        let mut reader = unsafe { File::from_raw_fd(read_fd) };
        let mut writer = unsafe { File::from_raw_fd(write_fd) };

        let thread = thread::Builder::new()
            .name("hmpool-signal".into())
            .spawn(move || {
                let mut buf = [0u8; 1];
                loop {
                    match reader.read(&mut buf) {
                        Ok(0) => break,
                        Ok(_) if buf[0] == SIG_CMD_QUIT => break,
                        Ok(_) => match stop() {
                            Ok(()) => break,
                            Err(err) => {
                                eprintln!(
                                    "收到终止信号但卸载挂载点失败，可释放占用后重试：{err:#}"
                                );
                            }
                        },
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => break,
                    }
                }
            })
            .context("启动信号处理线程失败")?;

        if SIGNAL_PIPE_WRITER
            .compare_exchange(-1, write_fd, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            let _ = writer.write_all(&[SIG_CMD_QUIT]);
            drop(writer);
            let _ = thread.join();
            anyhow::bail!("同一进程内已有活跃的信号卸载控制器");
        }

        // SAFETY: registering an async-signal-safe C signal handler.
        let prev_int = unsafe {
            libc::signal(
                libc::SIGINT,
                handle_termination_signal as *const () as libc::sighandler_t,
            )
        };
        if prev_int == libc::SIG_ERR {
            SIGNAL_PIPE_WRITER.store(-1, Ordering::Release);
            let _ = writer.write_all(&[SIG_CMD_QUIT]);
            drop(writer);
            let _ = thread.join();
            anyhow::bail!("安装 SIGINT 处理器失败: {}", io::Error::last_os_error());
        }
        let prev_term = unsafe {
            libc::signal(
                libc::SIGTERM,
                handle_termination_signal as *const () as libc::sighandler_t,
            )
        };
        if prev_term == libc::SIG_ERR {
            unsafe {
                let _ = libc::signal(libc::SIGINT, prev_int);
            }
            SIGNAL_PIPE_WRITER.store(-1, Ordering::Release);
            while IN_SIGNAL_HANDLER.load(Ordering::Acquire) != 0 {
                std::hint::spin_loop();
            }
            let _ = writer.write_all(&[SIG_CMD_QUIT]);
            drop(writer);
            let _ = thread.join();
            anyhow::bail!("安装 SIGTERM 处理器失败: {}", io::Error::last_os_error());
        }

        Ok(Self {
            writer_fd: Some(writer),
            thread: Some(thread),
            prev_int,
            prev_term,
        })
    }
}

impl Drop for SignalUnmountGuard {
    fn drop(&mut self) {
        // SAFETY: restoring previous signal handlers.
        unsafe {
            let _ = libc::signal(libc::SIGINT, self.prev_int);
            let _ = libc::signal(libc::SIGTERM, self.prev_term);
        }
        SIGNAL_PIPE_WRITER.store(-1, Ordering::Release);
        while IN_SIGNAL_HANDLER.load(Ordering::Acquire) != 0 {
            std::hint::spin_loop();
        }
        if let Some(mut writer) = self.writer_fd.take() {
            let _ = writer.write_all(&[SIG_CMD_QUIT]);
            drop(writer);
        }
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

fn write_ready_file(
    path: &Path,
    init: InitEvent,
    instance_uuid: uuid::Uuid,
    device_id: &str,
) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let pid = std::process::id();
    let file_name = path
        .file_name()
        .ok_or_else(|| anyhow!("无效的 ready 文件路径：{}", path.display()))?
        .to_string_lossy();
    static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = parent.join(format!(".{file_name}.tmp.{pid}.{seq}"));
    // Only take ownership of cleanup AFTER `create_new` succeeds so a collision can never
    // delete an existing file owned by another process.
    let mut f = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&tmp)
        .with_context(|| format!("创建临时就绪文件 {}", tmp.display()))?;
    let write_res = (|| -> Result<()> {
        writeln!(f, "pid={pid}")?;
        writeln!(f, "instance_uuid={instance_uuid}")?;
        writeln!(f, "device_id={device_id}")?;
        writeln!(f, "abi={}.{}", init.abi_major, init.abi_minor)?;
        writeln!(f, "kernel_caps={:#x}", init.kernel_capabilities)?;
        writeln!(f, "negotiated={:#x}", init.negotiated_flags)?;
        writeln!(
            f,
            "from_handshake={}",
            u8::from(init.negotiated_from_handshake)
        )?;
        writeln!(f, "writeback_cache={}", u8::from(init.writeback_cache))?;
        writeln!(f, "no_open_support={}", u8::from(init.no_open_support))?;
        writeln!(
            f,
            "no_opendir_support={}",
            u8::from(init.no_opendir_support)
        )?;
        writeln!(f, "max_write={}", init.max_write)?;
        f.sync_all()?;
        Ok(())
    })();
    drop(f);
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(err).with_context(|| format!("发布就绪文件 {}", path.display()));
    }
    Ok(())
}

pub fn run_mount(
    engine: Arc<Engine>,
    mountpoint: &Path,
    config: &MountConfig,
    hooks: Arc<dyn FuseHooks>,
    ready_file: Option<&Path>,
) -> Result<()> {
    ensure!(
        mountpoint.is_dir(),
        "挂载点不是已存在的目录：{}",
        mountpoint.display()
    );
    if let Some(ready_path) = ready_file {
        ensure_path_outside_dirs(ready_path, &[mountpoint], "--ready-file")?;
    }
    let identity = engine.identity().clone();
    let mut session = mount_session(engine, mountpoint, config, hooks)?;
    let init_event = session.init_event();
    let mut unmounter = session.session.unmount_callable();
    let _signal_guard = SignalUnmountGuard::install(move || Ok(unmounter.unmount()?))?;
    if let Some(ready_path) = ready_file {
        write_ready_file(
            ready_path,
            init_event,
            identity.instance_uuid,
            &identity.device_id,
        )?;
    }
    session.run()
}

/// Run the dispatcher independently: open/syncfs/close on its own mount cannot
/// execute on a dispatcher (even with `--threads 1`). The caller is the monitor.
struct SessionTask {
    worker: RefCell<Option<thread::JoinHandle<Result<()>>>>,
    verified: Option<Arc<UnmountGate>>,
}

impl SessionTask {
    fn start(session: MountedSession) -> Result<Self> {
        let worker = thread::Builder::new()
            .name("hmpool-session".into())
            .spawn(move || session.run())?;
        Ok(Self {
            worker: RefCell::new(Some(worker)),
            verified: None,
        })
    }
    fn finished(&self) -> bool {
        self.worker
            .borrow()
            .as_ref()
            .is_none_or(|w| w.is_finished())
    }
    fn join(&self) -> Result<()> {
        self.worker
            .borrow_mut()
            .take()
            .context("FUSE 会话已经 join")?
            .join()
            .map_err(|_| anyhow!("FUSE 会话线程异常退出"))?
    }
}

impl Drop for SessionTask {
    fn drop(&mut self) {
        // Startup/control failure is NOT authorization to unmount whatever now
        // occupies this path. In particular do not detach a replacement over a
        // still-live bind mount. Normal teardown already consumed the worker.
        if self.worker.get_mut().is_some()
            && let Some(gate) = &self.verified
            && let Err(err) = gate.abort_verified()
        {
            eprintln!("未能普通卸载异常结束的原会话，请核对挂载：{err:#}");
        }
    }
}

pub(super) fn run_controlled_mount(
    engine: Arc<Engine>,
    mountpoint: &Path,
    config: &MountConfig,
    hooks: Arc<dyn FuseHooks>,
    ready_file: Option<&Path>,
    mut server: super::control::ControlServer,
) -> Result<()> {
    if let Some(path) = ready_file {
        ensure_path_outside_dirs(path, &[mountpoint], "--ready-file")?;
    }
    let path = mountpoint.canonicalize()?;
    let ingress = Ingress::new(true);
    let session = mount_with_gate(
        engine.clone(),
        &path,
        config,
        hooks.clone(),
        ingress.clone(),
    )?;
    let init = session.init_event();
    let mut task = SessionTask::start(session)?;
    let gate = Arc::new(
        UnmountGate::start(ingress.clone(), &engine, path)
            .context("未取得原挂载的观测 fd；不可按未经核实的路径摘载")?,
    );
    task.verified = Some(gate.clone());
    let signal_gate = gate.clone();
    let _signals = SignalUnmountGuard::install(move || signal_gate.signal_stop())?;
    server.publish(gate.mount_id())?;
    gate.publish()?;
    if let Some(path) = ready_file {
        write_ready_file(
            path,
            init,
            engine.identity().instance_uuid,
            &engine.identity().device_id,
        )?;
    }
    server.supervise(
        |deadline| gate.prepare(deadline, &*hooks),
        || gate.resume(),
        || task.finished(),
        // A lost kernel write is not a backend close failure. Offline reopen
        // cannot reconstruct its bytes; the controller records these separately.
        || task.join().and(ingress.check()),
        || {
            let engine =
                Arc::try_unwrap(engine).map_err(|_| anyhow!("EBUSY: 会话退出后仍有引擎引用"))?;
            let drained = if !gate.sealed() {
                // Ordinary stop/disconnect, not a controlled handoff. Do outstanding
                // work before the checked close; no direct umount can certify it.
                engine.prepare_unmount()
            } else {
                Ok(())
            };
            let closed = engine.close();
            drained.and(closed)
        },
    )
}

#[cfg(test)]
mod tests {
    use super::parse_init_response_debug;

    #[test]
    fn parses_fuser_init_response_debug_line() {
        let line =
            "INIT response: ABI 7.40, flags 0x400021, max readahead 131072, max write 1048576";
        assert_eq!(parse_init_response_debug(line), Some((0x400021, 1_048_576)));
        assert_eq!(
            parse_init_response_debug("capability FUSE_ASYNC_READ enabled"),
            None
        );
    }
}
