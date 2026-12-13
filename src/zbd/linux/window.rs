//! Bounded physical read streams per exclusively owned device. The caller
//! resolves mappings under the reader guard; no entry caches a write pointer.
use std::collections::VecDeque;

use anyhow::Result;

const WINDOW: usize = 1024 * 1024;
// Out-of-order requests can split one reader into two physical runs.
const STREAMS: usize = 32;

#[derive(Default)]
pub(super) struct ReadWindow {
    // Least recently used first. Empty suffixes track the first demand read.
    streams: VecDeque<Stream>,
}

struct Stream {
    zone: u32,
    end: u64,
    bytes: Vec<u8>,
    interrupted: bool,
}

impl std::fmt::Debug for ReadWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadWindow")
            .field("streams", &self.streams.len())
            .finish_non_exhaustive()
    }
}

impl ReadWindow {
    pub(super) fn clear(&mut self) {
        self.streams.clear();
    }

    pub(super) fn read(
        &mut self,
        zone: u32,
        offset: u64,
        out: &mut [u8],
        ahead: u64,
        load: impl FnOnce(&mut [u8], &mut [u8]) -> Result<bool>,
    ) -> Result<()> {
        let mut adjacent = None;
        for (i, stream) in self.streams.iter().enumerate().rev() {
            if stream.zone != zone {
                continue;
            }
            if stream.end == offset {
                adjacent.get_or_insert(i);
            }
            // A queued request may arrive out of order. Only a complete hit
            // in a previously verified physical suffix can bypass the device.
            if let Some(back) = stream.end.checked_sub(offset)
                && back <= stream.bytes.len() as u64
                && back >= out.len() as u64
            {
                let pos = stream.bytes.len() - back as usize;
                out.copy_from_slice(&stream.bytes[pos..pos + out.len()]);
                let hit = self.streams.remove(i).unwrap();
                self.streams.push_back(hit);
                return Ok(());
            }
        }

        let mut bytes = Vec::new();
        let mut interrupted = false;
        if let Some(i) = adjacent {
            let stream = self.streams.remove(i).unwrap();
            bytes = stream.bytes;
            bytes.clear();
            if !stream.interrupted {
                let extra = ahead.min(WINDOW.saturating_sub(out.len()) as u64) as usize;
                if bytes.try_reserve_exact(extra).is_ok() {
                    bytes.resize(extra, 0);
                }
            }
        } else if self.streams.len() == STREAMS {
            // When displacing a buffered stream require a third consecutive
            // request before speculating, to bound waste under cache churn.
            bytes = self.streams.pop_front().unwrap().bytes;
            interrupted = !bytes.is_empty();
            bytes.clear();
        }
        if !load(out, &mut bytes)? {
            bytes.clear();
        }
        self.streams.push_back(Stream {
            zone,
            end: offset + out.len() as u64 + bytes.len() as u64,
            bytes,
            interrupted,
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interleaved_streams_reuse_independent_ranges_until_reset() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        let mut loads = 0;
        for block in 0..8 {
            for file in 0..16 {
                let offset = file * 65536 + block * 4096;
                window.read(
                    1,
                    offset,
                    &mut out,
                    (7 - block) * 4096,
                    |requested, extra| {
                        loads += 1;
                        requested.fill(file as u8);
                        extra.fill(file as u8);
                        Ok(true)
                    },
                )?;
                assert_eq!(out, [file as u8; 4096]);
            }
        }
        assert_eq!(loads, 32);
        window.clear();
        for file in 0..16 {
            window.read(1, file * 65536 + 8192, &mut out, 0, |requested, _| {
                requested.fill(99);
                Ok(false)
            })?;
            assert_eq!(out, [99; 4096]);
        }
        Ok(())
    }

    #[test]
    fn failed_fill_and_other_zones_never_supply_bytes() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        window.read(1, 0, &mut out, u64::MAX, |_, extra| {
            assert!(extra.is_empty());
            Ok(false)
        })?;
        window.read(1, 4096, &mut out, u64::MAX, |requested, extra| {
            assert_eq!(requested.len() + extra.len(), WINDOW);
            requested.fill(1);
            extra.fill(2);
            Ok(false)
        })?;
        assert_eq!(out, [1; 4096]);
        let error = window
            .read(1, 8192, &mut out, 4096, |_, _| {
                anyhow::bail!("demand read failed")
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "demand read failed");
        for offset in [0, 4096] {
            window.read(1, offset, &mut out, 4096, |_, extra| {
                extra.fill(3);
                Ok(true)
            })?;
        }
        window.read(2, 8192, &mut out, 4096, |requested, extra| {
            assert!(extra.is_empty());
            requested.fill(4);
            Ok(false)
        })?;
        assert_eq!(out, [4; 4096]);
        Ok(())
    }

    #[test]
    fn alternating_pairs_keep_both_zones_hot() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        let mut fills = Vec::new();
        let pairs = [
            (1, 0),
            (1, 1),
            (2, 0),
            (2, 1),
            (1, 2),
            (1, 3),
            (2, 2),
            (2, 3),
            (2, 4),
        ];
        for (i, (zone, block)) in pairs.into_iter().enumerate() {
            window.read(zone, block * 4096, &mut out, 8192, |_, extra| {
                if !extra.is_empty() {
                    fills.push(i);
                }
                Ok(!extra.is_empty())
            })?;
        }
        assert_eq!(fills, [1, 3, 8]);
        Ok(())
    }

    #[test]
    fn eviction_delays_speculation_and_bounds_live_buffers() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut out = [0; 4096];
        for zone in 1..=STREAMS as u32 + 1 {
            for block in 0..3 {
                window.read(zone, block * 4096, &mut out, 8192, |_, extra| {
                    let expected = if zone > STREAMS as u32 { 2 } else { 1 };
                    assert_eq!(!extra.is_empty(), block == expected);
                    Ok(true)
                })?;
                assert!(window.streams.len() <= STREAMS);
            }
        }
        window.read(1, 8192, &mut out, 0, |buf, _| {
            buf.fill(7);
            Ok(false)
        })?;
        assert_eq!(out, [7; 4096]);
        Ok(())
    }

    #[test]
    fn queued_reads_can_arrive_out_of_order_inside_one_extent() -> Result<()> {
        let mut window = ReadWindow::default();
        let mut loads = Vec::new();
        const CHUNK: usize = 128 << 10;
        let mut out = vec![0; CHUNK];
        for i in [0, 1, 3, 2, 4, 5, 7, 6, 8, 9] {
            let offset = i * CHUNK;
            let ahead = WINDOW - offset % WINDOW - CHUNK;
            window.read(1, offset as u64, &mut out, ahead as u64, |buf, extra| {
                loads.push((offset, buf.len() + extra.len()));
                buf.fill(i as u8);
                for (j, chunk) in extra.chunks_mut(CHUNK).enumerate() {
                    chunk.fill((i + 1 + j) as u8);
                }
                Ok(true)
            })?;
            assert!(out.iter().all(|&b| b == i as u8));
        }
        assert_eq!(
            loads,
            [(0, CHUNK), (CHUNK, WINDOW - CHUNK), (WINDOW, WINDOW)]
        );
        Ok(())
    }
}
