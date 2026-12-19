//! One anonymous scratch file per worker, opened on the first spill.
//! Images are immutable. The page owns its extent until the last handle
//! and reader have gone. Headers and free space metadata stay in RAM.
use std::cell::{OnceCell, RefCell};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::time::Instant;

#[derive(Clone, Copy)]
pub(super) struct Extent {
    offset: u64,
    len: usize,
    pub(super) compressed: bool,
}

// Keep separate writes off one another's partial pages. The file only
// needs the actual payload bytes. Never read back any trailing padding.
fn span(len: usize) -> u64 {
    (len as u64).next_multiple_of(16 * 1024)
}

#[derive(Debug, Default)]
pub(super) struct Stats {
    pub(super) writes: usize,
    pub(super) reads: usize,
    pub(super) read_calls: usize,
    write_bytes: u64,
    pub(super) read_bytes: u64,
    write_ns: u128,
    read_ns: u128,
    pub(super) live_bytes: u64,
    peak_live_bytes: u64,
    peak_file_bytes: u64,
}

#[derive(Default)]
struct Store {
    file: OnceCell<File>,
    // Disjoint holes by offset, coalesced on release. Reuse the tail
    // without truncating and regrowing the file on every retirement.
    free: BTreeMap<u64, u64>,
    end: u64,
    stats: Stats,
}

impl Store {
    fn allocate(&mut self, size: u64) -> u64 {
        if let Some((&at, &available)) = self.free.iter().find(|(_, len)| **len >= size) {
            self.free.remove(&at);
            if available > size {
                self.free.insert(at + size, available - size);
            }
            at
        } else {
            let at = self.end;
            self.end = at.checked_add(size).expect("spill file offset overflow");
            at
        }
    }

    fn release(&mut self, extent: Extent) {
        self.stats.live_bytes -= extent.len as u64;
        let mut start = extent.offset;
        let mut end = start + span(extent.len);
        if let Some((&prev, &len)) = self.free.range(..start).next_back() {
            if prev + len == start {
                self.free.remove(&prev);
                start = prev;
            }
        }
        if let Some(len) = self.free.remove(&end) {
            end += len;
        }
        if end == self.end {
            self.end = start;
        } else {
            assert!(self.free.insert(start, end - start).is_none());
        }
    }
}

pub(super) struct Disk {
    dir: PathBuf,
    pub(super) compress: bool,
    pub(super) read_gap: usize,
    store: RefCell<Store>,
}

impl Disk {
    pub(super) fn new(dir: PathBuf, compress: bool) -> Self {
        Self {
            dir,
            compress,
            read_gap: 16 * 1024,
            store: RefCell::default(),
        }
    }

    pub(super) fn write(&self, image: &[u8], compressed: bool) -> Extent {
        let start = Instant::now();
        let mut store = self.store.borrow_mut();
        let len = image.len();
        let offset = store.allocate(span(len));
        let mut file = store.file.get_or_init(|| {
            let file = tempfile::tempfile_in(&self.dir).expect("create DDIR worker spill file");
            #[cfg(target_os = "macos")]
            rustix::fs::fcntl_nocache(&file, true).expect("set F_NOCACHE on DDIR spill file");
            file
        });
        file.seek(SeekFrom::Start(offset))
            .expect("seek DDIR spill file");
        file.write_all(image).expect("write DDIR spill image");
        let s = &mut store.stats;
        s.writes += 1;
        s.write_bytes += len as u64;
        s.live_bytes += len as u64;
        s.peak_live_bytes = s.peak_live_bytes.max(s.live_bytes);
        s.peak_file_bytes = s.peak_file_bytes.max(offset + len as u64);
        s.write_ns += start.elapsed().as_nanos();
        Extent {
            offset,
            len,
            compressed,
        }
    }

    pub(super) fn read(&self, extent: Extent) -> Vec<u8> {
        self.read_ranges(extent, std::iter::once(0..extent.len))
            .pop()
            .unwrap()
    }

    /// One logical load can issue several disjoint byte reads, all
    /// relative to the same immutable extent.
    pub(super) fn read_ranges(
        &self,
        extent: Extent,
        ranges: impl Iterator<Item = std::ops::Range<usize>>,
    ) -> Vec<Vec<u8>> {
        let start = Instant::now();
        let mut store = self.store.borrow_mut();
        let file = store.file.get_mut().expect("a spilled page has a file");
        let images: Vec<_> = ranges
            .map(|range| {
                assert!(range.start < range.end && range.end <= extent.len);
                let mut image = vec![0; range.len()];
                file.seek(SeekFrom::Start(extent.offset + range.start as u64))
                    .expect("seek DDIR spill file");
                file.read_exact(&mut image).expect("read DDIR spill image");
                image
            })
            .collect();
        let s = &mut store.stats;
        s.reads += 1;
        s.read_calls += images.len();
        s.read_bytes += images.iter().map(|image| image.len() as u64).sum::<u64>();
        s.read_ns += start.elapsed().as_nanos();
        images
    }

    pub(super) fn release(&self, extent: Extent) {
        self.store.borrow_mut().release(extent);
    }

    pub(super) fn stats(&self) -> std::cell::Ref<'_, Stats> {
        std::cell::Ref::map(self.store.borrow(), |store| &store.stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reuses_holes_without_overwriting_live_neighbors() {
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::new(dir.path().into(), false);
        assert!(disk.store.borrow().file.get().is_none());
        let a = disk.write(&[1; 100], false);
        let b = disk.write(&[2; 150], false);
        let c = disk.write(&[3; 3], false);
        let d = disk.write(&[4; 12], false);
        let end = disk.store.borrow().end;
        disk.release(c);
        disk.release(b);
        let wide = vec![5; 20000];
        let e = disk.write(&wide, true);
        assert_eq!(e.offset, b.offset);
        assert_eq!(disk.store.borrow().end, end);
        assert_eq!(disk.read(a), [1; 100]);
        assert_eq!(disk.read(e), wide);
        assert_eq!(disk.read(d), [4; 12]);
        disk.release(e);
        let f = disk.write(&[6; 40], false);
        assert_eq!(f.offset, b.offset);
        disk.release(a);
        disk.release(f);
        disk.release(d);
        assert_eq!(disk.stats().live_bytes, 0);
        assert!(disk.store.borrow().free.is_empty());
        assert_eq!(disk.store.borrow().end, 0);
        drop(disk);
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }
}
