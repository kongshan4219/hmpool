//! linux/blkzoned.h and linux/fs.h. All zone ioctls use 512-byte sectors.
use super::direct::operation_error;
use super::layout::SECTOR;
use crate::zbd::ZoneInfo;
use anyhow::{Context, Result, ensure};
use std::fs::File;
use std::io;
use std::mem::{offset_of, size_of};
use std::os::fd::AsRawFd;

const PAGE_ZONES: usize = 128;
const BLK_ZONE_REP_CAPACITY: u32 = 1;
#[repr(C)]
struct ReportHeader {
    sector: u64,
    nr_zones: u32,
    flags: u32,
}
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct BlkZone {
    start: u64,
    len: u64,
    wp: u64,
    zone_type: u8,
    cond: u8,
    non_seq: u8,
    reset: u8,
    reserved1: [u8; 4],
    capacity: u64,
    reserved2: [u8; 24],
}
#[repr(C)]
struct ReportPage<const N: usize> {
    header: ReportHeader,
    zones: [BlkZone; N],
}
#[repr(C)]
struct ZoneRange {
    sector: u64,
    nr_sectors: u64,
}
const _: () = {
    assert!(size_of::<ReportHeader>() == 16);
    assert!(offset_of!(ReportPage<1>, zones) == 16);
    assert!(size_of::<BlkZone>() == 64);
    assert!(offset_of!(BlkZone, capacity) == 32);
    assert!(size_of::<ZoneRange>() == 16);
};

pub(super) fn logical_block_size(file: &File) -> Result<u32> {
    let mut size = 0u32;
    // SAFETY: BLKSSZGET (encoded with _IO) fills a single int.
    if unsafe { libc::ioctl(file.as_raw_fd(), libc::_IO(0x12, 104), &mut size) } < 0 {
        return Err(io::Error::last_os_error()).context("BLKSSZGET");
    }
    Ok(size)
}

fn size_bytes(file: &File) -> Result<u64> {
    let mut size = 0u64;
    // SAFETY: BLKGETSIZE64 encodes sizeof(size_t) but writes a u64 on every ABI.
    if unsafe { libc::ioctl(file.as_raw_fd(), libc::_IOR::<usize>(0x12, 114), &mut size) } < 0 {
        return Err(io::Error::last_os_error()).context("BLKGETSIZE64");
    }
    Ok(size)
}

fn page<const N: usize>(file: &File, mut sector: u64, out: &mut Vec<ZoneInfo>) -> Result<u64> {
    let count = u32::try_from(N)?;
    let buf = loop {
        let mut buf = ReportPage {
            header: ReportHeader {
                sector,
                nr_zones: count,
                flags: 0,
            },
            zones: [BlkZone::default(); N],
        };
        // SAFETY: nr_zones matches the trailing array. The UAPI ioctl number
        // encodes only the fixed header, regardless of the requested count.
        if unsafe {
            libc::ioctl(
                file.as_raw_fd(),
                libc::_IOWR::<ReportHeader>(0x12, 130),
                &mut buf,
            )
        } >= 0
        {
            break buf;
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e).with_context(|| format!("BLKREPORTZONE at sector {sector}"));
        }
    };
    ensure!(
        (1..=count).contains(&buf.header.nr_zones),
        "incomplete or invalid BLKREPORTZONE at sector {sector}: {} descriptors",
        buf.header.nr_zones
    );
    for z in &buf.zones[..buf.header.nr_zones as usize] {
        ensure!(
            z.start == sector && z.len != 0,
            "invalid zone extent at sector {sector}"
        );
        sector = sector
            .checked_add(z.len)
            .context("zone end sector overflow")?;
        let capacity = if buf.header.flags & BLK_ZONE_REP_CAPACITY != 0 {
            z.capacity
        } else {
            z.len
        };
        ensure!(
            capacity <= z.len,
            "zone capacity exceeds length at sector {}",
            z.start
        );
        out.push(ZoneInfo {
            start_sector: z.start,
            len_sectors: z.len,
            capacity_sectors: capacity,
            wp_sector: z.wp,
            zone_type: z.zone_type,
            condition: z.cond,
        });
    }
    Ok(sector)
}

pub(super) fn report_all(file: &File) -> Result<Vec<ZoneInfo>> {
    let size = size_bytes(file).context("BLKREPORTZONE: determine device size")?;
    ensure!(
        size > 0 && size.is_multiple_of(SECTOR),
        "invalid block device size {size}"
    );
    let mut zones = Vec::new();
    let mut sector = 0;
    while sector < size / SECTOR {
        sector = page::<PAGE_ZONES>(file, sector, &mut zones)?;
    }
    ensure!(
        sector == size / SECTOR,
        "reported zones extend past end of device"
    );
    Ok(zones)
}

pub(super) fn report_one(file: &File, sector: u64) -> Result<ZoneInfo> {
    let mut z = Vec::with_capacity(1);
    page::<1>(file, sector, &mut z)?;
    Ok(z[0])
}

#[derive(Debug, Clone, Copy)]
pub(super) enum ZoneOp {
    Reset,
    Close,
    Finish,
}
pub(super) fn manage(file: &File, z: ZoneInfo, op: ZoneOp) -> Result<()> {
    let nr = match op {
        ZoneOp::Reset => 131,
        ZoneOp::Close => 135,
        ZoneOp::Finish => 136,
    };
    let range = ZoneRange {
        sector: z.start_sector,
        nr_sectors: z.len_sectors,
    };
    // SAFETY: _IOW copies the two u64s from range. It takes the entire physical
    // zone length, NOT the (potentially smaller) writable capacity.
    if unsafe { libc::ioctl(file.as_raw_fd(), libc::_IOW::<ZoneRange>(0x12, nr), &range) } < 0 {
        return Err(operation_error(io::Error::last_os_error())).with_context(|| {
            format!(
                "{op:?} Zone at sector {} length {}",
                z.start_sector, z.len_sectors
            )
        });
    }
    Ok(())
}
