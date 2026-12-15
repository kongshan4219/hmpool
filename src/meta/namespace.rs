//! Namespace mutations share a redb write transaction with inode, orphan and counter updates.
//! Format v1 extensions are optional superblock keys: `symlink/<inode:016x>` holds the raw
//! target; `orphan/<inode:016x>` has an empty value and survives until the inode is forgotten.

use super::*;
use std::collections::HashSet;

const ORPHAN_PREFIX: &str = "orphan/";

fn orphan_key(inode: u64) -> String {
    format!("{ORPHAN_PREFIX}{inode:016x}")
}

fn symlink_key(inode: u64) -> String {
    format!("symlink/{inode:016x}")
}

pub(super) fn live_parent(
    inodes: &impl ReadableTable<u64, &'static [u8]>,
    inode: u64,
) -> Result<InodeAttr> {
    let attr = load_inode(inodes, inode)?;
    if attr.kind != InodeKind::Directory {
        return Err(StorageError::NotDirectory.into());
    }
    if attr.nlink == 0 {
        return Err(StorageError::NotFound.into());
    }
    Ok(attr)
}

struct Namespace<'tx> {
    inodes: Table<'tx, u64, &'static [u8]>,
    entries: Table<'tx, (u64, &'static [u8]), u64>,
    sb: Table<'tx, &'static str, &'static [u8]>,
    counters: Counters,
    now: Timestamp,
}

impl<'tx> Namespace<'tx> {
    fn open(tx: &'tx WriteTransaction, now: Timestamp) -> Result<Self> {
        let sb = tx.open_table(SUPERBLOCK)?;
        let counters = load_counters(&sb)?;
        Ok(Self {
            inodes: tx.open_table(INODES)?,
            entries: tx.open_table(DIRENTS)?,
            sb,
            counters,
            now,
        })
    }

    fn advance(&mut self) -> Result<()> {
        self.counters.next_tx_seq = self
            .counters
            .next_tx_seq
            .checked_add(1)
            .context("tx_seq 溢出")?;
        store_counters(&mut self.sb, &self.counters)
    }

    fn entry(&self, parent: u64, name: &[u8]) -> Result<Option<u64>> {
        Ok(self.entries.get((parent, name))?.map(|v| v.value()))
    }

    fn touch_parent(&mut self, mut p: InodeAttr, subdir_delta: i32) -> Result<()> {
        p.nlink = p
            .nlink
            .checked_add_signed(subdir_delta)
            .ok_or(if subdir_delta > 0 {
                StorageError::TooManyLinks
            } else {
                StorageError::CorruptMetadata
            })?;
        p.ctime = self.now;
        p.mtime = self.now;
        store_inode(&mut self.inodes, &p)
    }

    // Shared by unlink/rmdir and rename-overwrite. No data is reclaimed here: a handle to
    // the victim may still be live. The orphan marker and the last unlink cannot tear.
    fn drop_link(&mut self, inode: u64, directory: bool) -> Result<()> {
        let mut attr = load_inode(&self.inodes, inode)?;
        if attr.kind == InodeKind::Directory {
            if !directory {
                return Err(StorageError::IsDirectory.into());
            }
            if inode == ROOT_INODE {
                return Err(StorageError::OperationNotPermitted.into());
            }
            if self
                .entries
                .range((inode, &[][..])..)?
                .next()
                .transpose()?
                .is_some_and(|(k, _)| k.value().0 == inode)
            {
                return Err(StorageError::DirectoryNotEmpty.into());
            }
            attr.nlink = 0;
        } else {
            if directory {
                return Err(StorageError::NotDirectory.into());
            }
            attr.nlink = attr
                .nlink
                .checked_sub(1)
                .ok_or(StorageError::CorruptMetadata)?;
        }
        attr.ctime = self.now;
        store_inode(&mut self.inodes, &attr)?;
        if attr.nlink == 0 {
            self.sb.insert(orphan_key(inode).as_str(), &[][..])?;
        }
        Ok(())
    }

    fn check_directory_move(&self, inode: u64, mut dest: InodeAttr) -> Result<()> {
        // Only the destination's ancestor chain can introduce a cycle. Do not hang on a
        // damaged pre-existing chain; report it without publishing any part of the rename.
        let mut seen = HashSet::new();
        loop {
            if dest.inode == inode {
                return Err(StorageError::InvalidArgument.into());
            }
            if dest.inode == ROOT_INODE {
                return Ok(());
            }
            if !seen.insert(dest.inode) {
                return Err(StorageError::CorruptMetadata.into());
            }
            dest = live_parent(&self.inodes, dest.parent_inode)?;
        }
    }
}

impl Store {
    pub fn link(&self, inode: u64, parent: u64, name: &[u8]) -> Result<InodeAttr> {
        validate_entry_name_bytes(name)?;
        let tx = self.begin_write()?;
        let mut ns = Namespace::open(&tx, Timestamp::now())?;
        let p = live_parent(&ns.inodes, parent)?;
        let mut attr = load_inode(&ns.inodes, inode)?;
        if attr.nlink == 0 {
            return Err(StorageError::NotFound.into());
        }
        if attr.kind == InodeKind::Directory {
            return Err(StorageError::OperationNotPermitted.into());
        }
        if ns.entry(parent, name)?.is_some() {
            return Err(StorageError::AlreadyExists.into());
        }
        validate_new_entry_name_len(name)?;
        attr.nlink = attr
            .nlink
            .checked_add(1)
            .ok_or(StorageError::TooManyLinks)?;
        attr.ctime = ns.now;
        store_inode(&mut ns.inodes, &attr)?;
        ns.entries.insert((parent, name), inode)?;
        ns.touch_parent(p, 0)?;
        ns.advance()?;
        drop(ns);
        tx.commit().map_err(map_commit_err)?;
        Ok(attr)
    }

    pub fn symlink(
        &self,
        parent: u64,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> Result<InodeAttr> {
        validate_entry_name_bytes(name)?;
        if target.is_empty() {
            return Err(StorageError::NotFound.into());
        }
        if target.contains(&0) {
            return Err(StorageError::InvalidArgument.into());
        }
        let tx = self.begin_write()?;
        let mut ns = Namespace::open(&tx, Timestamp::now())?;
        let p = live_parent(&ns.inodes, parent)?;
        if ns.entry(parent, name)?.is_some() {
            return Err(StorageError::AlreadyExists.into());
        }
        validate_new_entry_name_len(name)?;
        let inode = ns.counters.next_inode;
        ns.counters.next_inode = inode.checked_add(1).ok_or(StorageError::NoSpace)?;
        let now = ns.now;
        let attr = InodeAttr {
            inode,
            kind: InodeKind::Symlink,
            mode: 0o777,
            uid,
            gid: if p.mode & 0o2000 != 0 { p.gid } else { gid },
            nlink: 1,
            size: target.len() as u64,
            generation: 0,
            atime: now,
            mtime: now,
            ctime: now,
            crtime: now,
            parent_inode: parent,
        };
        ns.sb.insert(symlink_key(inode).as_str(), target)?;
        store_inode(&mut ns.inodes, &attr)?;
        ns.entries.insert((parent, name), inode)?;
        ns.touch_parent(p, 0)?;
        ns.advance()?;
        drop(ns);
        tx.commit().map_err(map_commit_err)?;
        Ok(attr)
    }

    pub fn readlink(&self, inode: u64) -> Result<Vec<u8>> {
        let tx = self.begin_read()?;
        let attr = load_inode(&tx.open_table(INODES)?, inode)?;
        if attr.kind != InodeKind::Symlink {
            return Err(StorageError::InvalidArgument.into());
        }
        let sb = tx.open_table(SUPERBLOCK)?;
        let Some(target) = sb.get(symlink_key(inode).as_str())? else {
            if attr.nlink == 0 && attr.size == 0 {
                return Err(StorageError::NotFound.into());
            }
            return Err(StorageError::CorruptMetadata.into());
        };
        if target.value().len() as u64 != attr.size {
            return Err(StorageError::CorruptMetadata.into());
        }
        Ok(target.value().to_vec())
    }

    pub fn remove_entry(&self, parent: u64, name: &[u8], directory: bool) -> Result<u64> {
        validate_entry_name_bytes(name)?;
        let tx = self.begin_write()?;
        let mut ns = Namespace::open(&tx, Timestamp::now())?;
        let p = live_parent(&ns.inodes, parent)?;
        let inode = ns.entry(parent, name)?.ok_or(StorageError::NotFound)?;
        ns.drop_link(inode, directory)?;
        ns.entries.remove((parent, name))?;
        ns.touch_parent(p, -i32::from(directory))?;
        ns.advance()?;
        drop(ns);
        tx.commit().map_err(map_commit_err)?;
        Ok(inode)
    }

    pub fn rename(
        &self,
        old_parent: u64,
        old: &[u8],
        new_parent: u64,
        new: &[u8],
        noreplace: bool,
    ) -> Result<Option<u64>> {
        validate_entry_name_bytes(old)?;
        validate_entry_name_bytes(new)?;
        let tx = self.begin_write()?;
        let mut ns = Namespace::open(&tx, Timestamp::now())?;
        let src_parent = live_parent(&ns.inodes, old_parent)?;
        let inode = ns.entry(old_parent, old)?.ok_or(StorageError::NotFound)?;
        let same_parent = old_parent == new_parent;
        let dst_parent = if same_parent {
            src_parent
        } else {
            live_parent(&ns.inodes, new_parent)?
        };
        let victim = ns.entry(new_parent, new)?;
        if noreplace && victim.is_some() {
            return Err(StorageError::AlreadyExists.into());
        }
        if victim == Some(inode) {
            return Ok(None);
        }
        validate_new_entry_name_len(new)?;
        let mut src = load_inode(&ns.inodes, inode)?;
        let directory = src.kind == InodeKind::Directory;
        if directory && !same_parent {
            ns.check_directory_move(inode, dst_parent)?;
        }
        if let Some(victim) = victim {
            ns.drop_link(victim, directory)?;
        }
        ns.entries.remove((old_parent, old))?;
        ns.entries.insert((new_parent, new), inode)?;
        if directory {
            src.parent_inode = new_parent;
        }
        src.ctime = ns.now;
        store_inode(&mut ns.inodes, &src)?;
        let moved_dir = i32::from(directory && !same_parent);
        let replaced_dir = i32::from(directory && victim.is_some());
        if !same_parent {
            ns.touch_parent(src_parent, -moved_dir)?;
        }
        ns.touch_parent(dst_parent, moved_dir - replaced_dir)?;
        ns.advance()?;
        drop(ns);
        tx.commit().map_err(map_commit_err)?;
        Ok(victim)
    }

    /// Caller serializes with handle acquisition/release. Only a detached inode can be reaped.
    /// Without FORGET, release regular-file data but retain the inode and orphan marker.
    /// An O_PATH | O_NOFOLLOW reference can still read a detached symlink via readlinkat.
    pub fn reap_orphan(&self, inode: u64, forget: bool) -> Result<()> {
        self.reap_ids([inode], forget)
    }

    fn reap_ids(&self, ids: impl IntoIterator<Item = u64>, forget: bool) -> Result<()> {
        let tx = self.begin_write()?;
        let mut maps = Mappings::open(&tx, self.checksummed)?;
        let mut inodes = tx.open_table(INODES)?;
        let mut sb = tx.open_table(SUPERBLOCK)?;
        let mut counters = load_counters(&sb)?;
        let mut changed = false;
        for inode in ids {
            let Some(raw) = inodes.get(inode)? else {
                continue;
            };
            let mut attr = InodeAttr::decode(inode, raw.value())?;
            drop(raw);
            if attr.nlink != 0 {
                continue;
            }
            if inode == ROOT_INODE {
                return Err(StorageError::CorruptMetadata.into());
            }
            if !forget && (attr.size == 0 || attr.kind == InodeKind::Symlink) {
                continue;
            }
            changed = true;
            if attr.size != 0 {
                counters.next_write_gen = counters
                    .next_write_gen
                    .checked_add(1)
                    .context("write_gen 溢出")?;
                if attr.kind == InodeKind::RegularFile {
                    maps.cut(inode, 0, attr.size, counters.next_write_gen)?;
                } else if attr.kind == InodeKind::Symlink {
                    sb.remove(symlink_key(inode).as_str())?;
                }
                attr.size = 0;
                attr.generation = counters.next_write_gen;
                attr.ctime = Timestamp::now();
                attr.mtime = attr.ctime;
            }
            if forget {
                inodes.remove(inode)?;
                sb.remove(orphan_key(inode).as_str())?;
            } else {
                store_inode(&mut inodes, &attr)?;
            }
        }
        if !changed {
            return Ok(());
        }
        counters.next_tx_seq = counters.next_tx_seq.checked_add(1).context("tx_seq 溢出")?;
        store_counters(&mut sb, &counters)?;
        let delta = maps.delta;
        drop((sb, inodes, maps));
        self.commit_staged(tx, delta)?;
        Ok(())
    }

    /// Run on exclusive writable startup after binding/tail validation and before accepting I/O.
    /// Old session handles are gone. Seek only the optional orphan index (also works on M2 v1).
    pub fn recover_orphans(&self) -> Result<()> {
        self.reap_quiescent_orphans(true)
    }

    /// Caller has quiesced namespace mutation and active handles. Only forget the shells
    /// once the session is gone (VFS can still refuse the ordinary unmount with EBUSY).
    pub(crate) fn reap_quiescent_orphans(&self, forget: bool) -> Result<()> {
        let ids = self.orphan_ids()?;
        if ids.is_empty() {
            Ok(())
        } else {
            self.reap_ids(ids, forget)
        }
    }

    pub(crate) fn orphan_ids(&self) -> Result<Vec<u64>> {
        let tx = self.begin_read()?;
        let sb = tx.open_table(SUPERBLOCK)?;
        let inodes = tx.open_table(INODES)?;
        let mut ids = Vec::new();
        for item in sb.range(ORPHAN_PREFIX..)? {
            let (key, value) = item?;
            let Some(hex) = key.value().strip_prefix(ORPHAN_PREFIX) else {
                break;
            };
            let inode = u64::from_str_radix(hex, 16).map_err(|_| StorageError::CorruptMetadata)?;
            if key.value() != orphan_key(inode) || !value.value().is_empty() || inode == ROOT_INODE
            {
                return Err(err_with_kind(
                    StorageError::CorruptMetadata,
                    format!("非法孤儿索引：{}", key.value()),
                ));
            }
            let raw = inodes.get(inode)?.ok_or(StorageError::CorruptMetadata)?;
            if InodeAttr::decode(inode, raw.value())?.nlink != 0 {
                return Err(err_with_kind(
                    StorageError::CorruptMetadata,
                    format!("孤儿索引指向有链接的 inode {inode}"),
                ));
            }
            ids.push(inode);
        }
        Ok(ids)
    }
}
