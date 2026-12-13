use super::tests::{no_zone, test_identity};
use super::*;
use crate::error::storage_error;
use tempfile::{TempDir, tempdir};

fn fresh() -> Result<(TempDir, Store)> {
    let d = tempdir()?;
    let store = Store::create_v1(
        &d.path().join(DATABASE_FILE),
        &test_identity(),
        1,
        2,
        Timestamp::now(),
    )?;
    Ok((d, store))
}

fn mkdir(s: &Store, parent: u64, name: &str) -> Result<u64> {
    Ok(s.mkdir(parent, name, 0o2750, 11, 22, Timestamp::now())?
        .0
        .inode)
}

fn fails<T: std::fmt::Debug>(r: Result<T>, kind: StorageError) {
    let err = r.unwrap_err();
    assert_eq!(storage_error(&err), Some(kind), "{err:#}");
}

#[test]
fn new_entry_names_are_limited_to_255_raw_bytes() -> Result<()> {
    let (_d, s) = fresh()?;
    let r = ROOT_INODE;
    let i = s.create_file("source")?;
    let long = &[0xff; 256][..];
    let now = Timestamp::now();
    let before = s.inspect()?;
    fails(
        s.create_or_open_in_bytes(r, long, 0o600, 1, 2, false, false, now),
        StorageError::NameTooLong,
    );
    fails(
        s.mkdir_bytes(r, long, 0o700, 1, 2, now),
        StorageError::NameTooLong,
    );
    fails(s.link(i, r, long), StorageError::NameTooLong);
    fails(
        s.symlink(r, long, b"target", 1, 2),
        StorageError::NameTooLong,
    );
    fails(
        s.rename(r, b"source", r, long, false),
        StorageError::NameTooLong,
    );
    assert_eq!(s.inspect()?, before);

    let max = &long[..255];
    let p = s.mkdir_bytes(r, max, 0o700, 1, 2, now)?.0.inode;
    let file = s
        .create_or_open_in_bytes(p, max, 0o600, 1, 2, true, false, now)?
        .0
        .inode;
    assert_eq!(s.remove_entry(p, max, false)?, file);
    assert_eq!(s.link(i, p, max)?.inode, i);
    assert_eq!(s.remove_entry(p, max, false)?, i);
    let sym = s.symlink(p, max, long, 1, 2)?.inode;
    assert_eq!(s.readlink(sym)?, long); // The limit is on the entry, not the target.
    assert_eq!(s.rename(r, b"source", p, max, false)?, Some(sym));
    assert_eq!(s.lookup_in_bytes(p, max)?.unwrap().inode, i);
    Ok(())
}

#[test]
fn persisted_m2_overlong_keys_can_be_opened_removed_or_shortened() -> Result<()> {
    let (d, s) = fresh()?;
    let r = ROOT_INODE;
    let file = s.create_file("f")?;
    let dir = mkdir(&s, r, "d")?;
    let long_file = &[b'f'; 256][..];
    let long_dir = &[b'd'; 256][..];
    // M2 had no length check. Seed its on-disk keys without using the current publisher.
    let tx = s.begin_write()?;
    {
        let mut entries = tx.open_table(DIRENTS)?;
        for (old, long, ino) in [(b"f", long_file, file), (b"d", long_dir, dir)] {
            entries.remove((r, old.as_slice()))?;
            entries.insert((r, long), ino)?;
        }
    }
    tx.commit()?;
    drop(s);

    let s = Store::open_existing_v1(&d.path().join(DATABASE_FILE))?;
    assert_eq!(s.lookup_in_bytes(r, long_file)?.unwrap().inode, file);
    let (opened, created, _) =
        s.create_or_open_in_bytes(r, long_file, 0o600, 1, 2, false, false, Timestamp::now())?;
    assert!(!created);
    assert_eq!(opened.inode, file);
    assert_eq!(s.remove_entry(r, long_file, false)?, file);
    assert_eq!(s.rename(r, long_dir, r, b"short", true)?, None);
    assert_eq!(s.lookup("short")?, Some(dir));
    assert_eq!(s.lookup_in_bytes(r, long_dir)?, None);
    Ok(())
}

#[test]
fn links_share_contents_even_after_an_alias_is_removed() -> Result<()> {
    let (_d, s) = fresh()?;
    let i = s.create_file("original")?;
    let p = mkdir(&s, ROOT_INODE, "parent")?;
    assert_eq!(s.link(i, p, b"\xff")?.nlink, 2);
    assert_eq!(s.lookup_in_bytes(p, b"\xff")?.unwrap().inode, i);
    let before = s.inspect()?;
    fails(s.link(i, p, b"\xff"), StorageError::AlreadyExists);
    fails(s.link(p, p, b"cycle"), StorageError::OperationNotPermitted);
    fails(s.link(i, i, b"x"), StorageError::NotDirectory);
    fails(s.remove_entry(p, b"\xff", true), StorageError::NotDirectory);
    fails(
        s.remove_entry(ROOT_INODE, b"parent", false),
        StorageError::IsDirectory,
    );
    fails(
        s.remove_entry(ROOT_INODE, b"parent", true),
        StorageError::DirectoryNotEmpty,
    );
    fails(s.remove_entry(p, b"missing", false), StorageError::NotFound);
    fails(s.remove_entry(p, b"..", true), StorageError::InvalidName);
    assert_eq!(s.inspect()?, before);
    assert_eq!(s.remove_entry(ROOT_INODE, b"original", false)?, i);
    s.write(i, 0, b"alive")?;
    s.reap_orphan(i, true)?;
    let alias = s.lookup_in_bytes(p, b"\xff")?.unwrap();
    assert_eq!(alias.nlink, 1);
    assert_eq!(s.read(alias.inode, 0, 10, no_zone)?, b"alive");
    Ok(())
}

#[test]
fn symlink_target_is_bytes_not_a_resolved_path_or_regular_file() -> Result<()> {
    let (d, s) = fresh()?;
    let p = mkdir(&s, ROOT_INODE, "parent")?;
    let target = b"../missing/\xff";
    let a = s.symlink(p, b"\xfe", target, 101, 102)?;
    assert_eq!(
        (a.kind, a.mode, a.size, a.uid, a.gid),
        (InodeKind::Symlink, 0o777, target.len() as u64, 101, 22)
    );
    assert_eq!(s.link(a.inode, p, b"alias")?.inode, a.inode);
    fails(
        s.create_or_open_in_bytes(p, b"alias", 0o640, 0, 0, false, true, Timestamp::now()),
        StorageError::InvalidArgument,
    );
    fails(s.readlink(p), StorageError::InvalidArgument);
    fails(s.truncate(a.inode, 0), StorageError::InvalidArgument);
    fails(s.write(a.inode, 0, b"x"), StorageError::InvalidArgument);
    fails(
        s.read(a.inode, 0, 1, no_zone),
        StorageError::InvalidArgument,
    );
    fails(
        s.read_on_disk_only(a.inode, no_zone),
        StorageError::InvalidArgument,
    );
    fails(
        s.symlink(p, b"bad", b"x\0y", 0, 0),
        StorageError::InvalidArgument,
    );
    fails(s.symlink(p, b"bad", b"", 0, 0), StorageError::NotFound);
    s.remove_entry(p, b"\xfe", false)?;
    drop(s);
    let ro = Store::open_readonly_v1(&d.path().join(DATABASE_FILE))?;
    let alias = ro.lookup_in(p, "alias")?.unwrap();
    assert_eq!(alias.size, target.len() as u64);
    assert_eq!(ro.readlink(alias.inode)?, target);
    assert_eq!(ro.staged_summary()?.bytes, 0);
    Ok(())
}

#[test]
fn rename_same_inode_is_a_noop_and_overwrite_preserves_old_fd() -> Result<()> {
    let (_d, s) = fresh()?;
    let r = ROOT_INODE;
    let i = s.create_file("first")?;
    s.link(i, r, b"alias")?;
    let victim = s.create_file("victim")?;
    s.write(victim, 0, b"old")?;
    let before = s.inspect()?;
    assert_eq!(s.rename(r, b"first", r, b"first", false)?, None);
    assert_eq!(s.rename(r, b"first", r, b"alias", false)?, None);
    fails(
        s.rename(r, b"first", r, b"victim", true),
        StorageError::AlreadyExists,
    );
    fails(
        s.rename(r, b"absent", r, b"absent", false),
        StorageError::NotFound,
    );
    assert_eq!(s.inspect()?, before);
    assert_eq!(s.rename(r, b"first", r, b"victim", false)?, Some(victim));
    assert_eq!(s.lookup("first")?, None);
    assert_eq!(s.lookup("victim")?, Some(i));
    assert_eq!(s.stat(i)?.unwrap().nlink, 2);
    assert_eq!(s.stat(victim)?.unwrap().nlink, 0);
    assert_eq!(s.read(victim, 0, 3, no_zone)?, b"old");
    Ok(())
}

#[test]
fn rename_directories_validates_before_publishing_and_updates_dotdot_and_nlink() -> Result<()> {
    let (_d, s) = fresh()?;
    let r = ROOT_INODE;
    let p = mkdir(&s, r, "p")?;
    let q = mkdir(&s, r, "q")?;
    let source = mkdir(&s, p, "source")?;
    let child = mkdir(&s, source, "child")?;
    let victim = mkdir(&s, q, "empty")?;
    s.create_file("file")?;
    let before = s.inspect()?;
    fails(
        s.rename(p, b"source", child, b"loop", false),
        StorageError::InvalidArgument,
    );
    fails(
        s.rename(p, b"source", r, b"file", false),
        StorageError::NotDirectory,
    );
    fails(
        s.rename(r, b"file", q, b"empty", false),
        StorageError::IsDirectory,
    );
    fails(
        s.rename(q, b"empty", p, b"source", false),
        StorageError::DirectoryNotEmpty,
    );
    assert_eq!(s.inspect()?, before);
    assert_eq!(s.rename(p, b"source", q, b"empty", false)?, Some(victim));
    assert_eq!(s.parent_of(source)?, q);
    assert_eq!(s.stat(p)?.unwrap().nlink, 2);
    assert_eq!(s.stat(q)?.unwrap().nlink, 3);
    assert_eq!(s.stat(victim)?.unwrap().nlink, 0);
    assert_eq!(s.rename(q, b"empty", p, b"moved", true)?, None);
    assert_eq!(s.parent_of(source)?, p);
    assert_eq!(s.stat(p)?.unwrap().nlink, 3);
    assert_eq!(s.stat(q)?.unwrap().nlink, 2);
    mkdir(&s, p, "empty")?;
    s.rename(p, b"moved", p, b"empty", false)?;
    assert_eq!(s.stat(p)?.unwrap().nlink, 3);
    assert_eq!(s.parent_of(child)?, source);
    Ok(())
}

#[test]
fn detached_directory_cannot_acquire_new_children() -> Result<()> {
    let (_d, s) = fresh()?;
    let r = ROOT_INODE;
    let i = s.create_file("file")?;
    let p = mkdir(&s, r, "parent")?;
    // Construct the state left by rmdir while FUSE still knows the directory inode.
    assert_eq!(s.remove_entry(r, b"parent", true)?, p);
    assert_eq!(s.stat(r)?.unwrap().nlink, 2);
    let seq = s.current_tx_seq()?;
    fails(mkdir(&s, p, "sub"), StorageError::NotFound);
    fails(
        s.create_or_open_in_bytes(p, b"sub", 0, 0, 0, true, false, Timestamp::now()),
        StorageError::NotFound,
    );
    fails(s.symlink(p, b"sub", b"x", 0, 0), StorageError::NotFound);
    fails(s.link(i, p, b"sub"), StorageError::NotFound);
    fails(
        s.rename(r, b"file", p, b"sub", false),
        StorageError::NotFound,
    );
    assert_eq!(s.current_tx_seq()?, seq);
    assert!(s.list_dir(p)?.is_empty());
    Ok(())
}

#[test]
fn orphan_symlink_keeps_readlink_and_size_until_forget() -> Result<()> {
    let (_d, s) = fresh()?;
    let target = b"../missing/\xff";
    let i = s.symlink(ROOT_INODE, b"link", target, 0, 0)?.inode;
    s.remove_entry(ROOT_INODE, b"link", false)?;
    s.reap_orphan(i, false)?;
    assert_eq!(s.readlink(i)?, target);
    let attr = s.stat(i)?.unwrap();
    assert_eq!((attr.nlink, attr.size), (0, target.len() as u64));
    assert_eq!(s.orphan_ids()?, vec![i]);

    s.reap_orphan(i, true)?;
    fails(s.readlink(i), StorageError::NotFound);
    assert_eq!(s.stat(i)?, None);
    assert!(s.orphan_ids()?.is_empty());
    Ok(())
}

#[test]
fn reap_orphan_releases_staged_and_zone_ranges_without_reviving_stale_flushes() -> Result<()> {
    let (d, s) = fresh()?;
    let i = s.create_file("f")?;
    s.write(i, 0, b"mapped/staged")?;
    assert!(s.commit_flush(&s.pending(6)?.unwrap(), 1, 0)?.0);
    let stale = s.pending(32)?.unwrap();
    s.remove_entry(ROOT_INODE, b"f", false)?;
    fails(s.link(i, ROOT_INODE, b"resurrect"), StorageError::NotFound);
    let fresh_i = s.create_file("f")?;
    s.write(i, 100, b"open fd")?;
    assert_ne!(fresh_i, i);
    assert_eq!(s.read(i, 100, 7, no_zone)?, b"open fd");
    s.reap_orphan(i, false)?;
    assert_eq!(s.stat(i)?.unwrap().size, 0);
    assert!(!s.commit_flush(&stale, 1, ALIGN)?.0);
    let inspect = s.inspect()?;
    assert!(inspect.zone_valid_bytes.is_empty() && inspect.zone_extents.is_empty());
    assert_eq!(inspect.staged, StagedSummary::default());
    s.reap_orphan(i, false)?;
    assert_eq!(s.current_tx_seq()?, inspect.tx_seq);
    drop(s);
    let db = d.path().join(DATABASE_FILE);
    let ro = Store::open_readonly_v1(&db)?;
    assert!(ro.stat(i)?.is_some());
    drop(ro);
    let rw = Store::open_existing_v1(&db)?;
    rw.recover_orphans()?;
    assert!(rw.stat(i)?.is_none());
    assert_eq!(rw.lookup("f")?, Some(fresh_i));
    let seq = rw.current_tx_seq()?;
    rw.recover_orphans()?;
    rw.reap_orphan(i, true)?;
    assert_eq!(rw.current_tx_seq()?, seq);
    Ok(())
}

#[test]
fn recovery_drops_open_orphans_and_targets_without_touching_other_zone_references() -> Result<()> {
    let (d, s) = fresh()?;
    let r = ROOT_INODE;
    let live = s.create_file("keep")?;
    s.write(live, 0, b"keep")?;
    assert!(s.commit_flush(&s.pending(4)?.unwrap(), 1, 0)?.0);
    let i = s.create_file("gone")?;
    s.write(i, 0, b"orphan")?;
    assert!(s.commit_flush(&s.pending(3)?.unwrap(), 1, ALIGN)?.0);
    let link = s.symlink(r, b"link", b"./\xff", 0, 0)?.inode;
    assert_eq!(s.rename(r, b"keep", r, b"gone", false)?, Some(i));
    s.remove_entry(r, b"link", false)?;
    let db = d.path().join(DATABASE_FILE);
    drop(s); // No RELEASE or FORGET in the old session.
    let s = Store::open_existing_v1(&db)?;
    assert_eq!(s.readlink(link)?, b"./\xff");
    s.recover_orphans()?;
    assert_eq!(s.lookup("gone")?, Some(live));
    assert_eq!(s.stat(i)?, None);
    assert_eq!(s.stat(link)?, None);
    let view = s.inspect()?;
    assert_eq!(view.staged.bytes, 0);
    assert_eq!(view.zone_valid_bytes, BTreeMap::from([(1, 4)]));
    assert_eq!(view.zone_extents.len(), 1);
    assert_eq!(view.zone_extents[0].inode, live);
    let tx = s.begin_read()?;
    let sb = tx.open_table(SUPERBLOCK)?;
    assert!(sb.get(format!("symlink/{link:016x}").as_str())?.is_none());
    assert!(sb.get(format!("orphan/{link:016x}").as_str())?.is_none());
    Ok(())
}

#[test]
fn corrupt_orphan_marker_never_authorizes_deleting_a_named_inode() -> Result<()> {
    let (_d, s) = fresh()?;
    let i = s.create_file("live")?;
    s.write(i, 0, b"keep")?;
    let tx = s.begin_write()?;
    tx.open_table(SUPERBLOCK)?
        .insert(format!("orphan/{i:016x}").as_str(), &[][..])?;
    tx.commit()?;
    fails(s.recover_orphans(), StorageError::CorruptMetadata);
    assert_eq!(s.read(i, 0, 4, no_zone)?, b"keep");
    Ok(())
}

#[test]
fn failed_rename_commit_preserves_both_complete_names_on_cold_open() -> Result<()> {
    let (d, s) = fresh()?;
    let r = ROOT_INODE;
    mkdir(&s, r, "a")?;
    mkdir(&s, r, "b")?;
    let before = s.inspect()?;
    drop(s);
    let (backend, ctrl) = CrashStorageBackend::from_file(&d.path().join(DATABASE_FILE))?;
    let s = Store::open_with_backend_v1(backend)?;
    ctrl.inject_next_sync_error();
    fails(s.rename(r, b"a", r, b"b", false), StorageError::IoError);
    let cold = d.path().join("cold");
    ctrl.export_durable_to_dir(&cold)?;
    let reopened = Store::open_existing_v1(&cold.join(DATABASE_FILE))?;
    reopened.recover_orphans()?;
    assert_eq!(reopened.inspect()?, before);
    Ok(())
}
