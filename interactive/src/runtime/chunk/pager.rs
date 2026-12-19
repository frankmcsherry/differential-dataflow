//! Worker-local experiment. Only settled payloads participate. The last
//! available copy is never discarded, so the RAM limit is a target.
mod blocks;
mod disk;
mod history;
use super::{CorgiContainer, Entry, Indexed, Pinned};
use crate::ir::Diff;
use disk::{Disk, Extent};
use std::any::Any;
use std::cell::{Cell, OnceCell, RefCell};
use std::collections::BTreeMap;
use std::panic::Location;
use std::rc::{Rc, Weak};
use std::time::Instant;
use timely::bytes::arc::BytesMut;
use timely::dataflow::channels::ContainerBytes;

thread_local! {
    static ACTIVE: Option<Rc<Pool>> = std::env::var("DDIR_RAM_BUDGET").ok().map(|s| {
        let budget = s.parse().expect("DDIR_RAM_BUDGET is bytes per worker");
        let mut pool = Pool::new(budget, std::env::var("DDIR_RAM_KEEP").as_deref() != Ok("0"));
        if let Some(dir) = std::env::var_os("DDIR_SPILL_DIR") {
            let compress = match std::env::var("DDIR_SPILL_CODEC").as_deref() {
                Ok("raw") => false,
                Ok("lz4") | Err(std::env::VarError::NotPresent) => true,
                _ => panic!("DDIR_SPILL_CODEC must be raw or lz4"),
            };
            pool.disk = Some(Disk::new(dir.into(), compress));
            if let Ok(target) = std::env::var("DDIR_BLOCK_BYTES") {
                let bytes = target.parse().expect("DDIR_BLOCK_BYTES is a positive byte target");
                assert!(bytes > 0);
                pool.block_bytes = Some(bytes);
                if let Ok(gap) = std::env::var("DDIR_READ_GAP") {
                    pool.disk.as_mut().unwrap().read_gap = gap.parse().expect("DDIR_READ_GAP is bytes between reads");
                }
            }
        }
        Rc::new(pool)
    });
}

#[derive(Debug, Copy, Clone, Default)]
struct Stats {
    sealed: usize,
    retired_unencoded: usize,
    pins: usize,
    encoded: usize,
    incompressible: usize,
    evictions: usize,
    loads: usize,
    decoded: usize,
    compressed: usize,
    pinned: usize,
    peak_pinned: usize,
    peak_compressed: usize,
    peak_overflow: usize,
    pinned_images: usize,
    peak_excess_without_pinned_images: usize,
    encode_ns: u128,
    load_ns: u128,
    directory_bytes: usize,
    peak_directory_bytes: usize,
    blocks_written: usize,
    blocks_available: usize,
    blocks_decoded: usize,
    subset_loads: usize,
    subset_hits: usize,
    directory_misses: usize,
}

trait Victim {
    fn evict(&self);
}

// Compare hypothetical decoded payloads for the same set of live sealed
// entries, even when some have since gone cold. Each model has its own peak.
// Count the payload only, excluding tags and length fields in all models.
#[derive(Default, Copy, Clone, Debug)]
struct Profile {
    live: history::Sizes,
    peak: history::Sizes,
}

fn models(bytes: usize, diffs: &Vec<Diff>) -> [usize; 4] {
    let rest = bytes - diffs.capacity() * size_of::<Diff>();
    let tight = rest + std::mem::size_of_val(diffs.as_slice());
    let constant = diffs.iter().all(|d| *d == diffs[0]);
    let uniform = if constant {
        rest + size_of::<Diff>()
    } else {
        tight
    };
    let signs = if !constant && diffs.iter().all(|d| matches!(d, -1 | 1)) {
        rest + diffs.len().div_ceil(8)
    } else {
        uniform
    };
    [bytes, tight, uniform, signs]
}

// One charge per physical entry, attributed to its first reader until
// the last reader releases it. Overlapping aliases never duplicate bytes.
type Site = &'static Location<'static>;
#[derive(Default)]
struct Readers {
    active: BTreeMap<Site, (usize, usize)>,
    peaks: BTreeMap<Site, (usize, usize)>,
    together: BTreeMap<Site, (usize, usize)>,
    high: usize,
}

struct Pool {
    disk: Option<Disk>,
    block_bytes: Option<usize>,
    readers: Option<RefCell<Readers>>,
    budget: usize,
    keep: bool,
    clock: Cell<usize>,
    // Only idle, decoded, evictable entries appear here, in last-release order.
    idle: RefCell<BTreeMap<usize, Weak<dyn Victim>>>,
    stats: Cell<Stats>,
    profile: Option<Cell<Profile>>,
}

impl Pool {
    fn new(budget: usize, keep: bool) -> Self {
        Self {
            budget,
            keep,
            disk: None,
            block_bytes: None,
            readers: (std::env::var("DDIR_RAM_PINS").as_deref() == Ok("1")).then(RefCell::default),
            clock: Cell::default(),
            idle: RefCell::default(),
            stats: Cell::default(),
            profile: (std::env::var("DDIR_RAM_PROFILE").as_deref() == Ok("1")).then(Cell::default),
        }
    }

    fn update(&self, change: impl FnOnce(&mut Stats)) {
        let mut s = self.stats.get();
        change(&mut s);
        s.peak_pinned = s.peak_pinned.max(s.pinned);
        s.peak_compressed = s.peak_compressed.max(s.compressed);
        s.peak_directory_bytes = s.peak_directory_bytes.max(s.directory_bytes);
        self.stats.set(s);
    }

    fn trim(&self) {
        loop {
            let current = self.stats.get();
            let excess = (current.decoded + current.compressed).saturating_sub(self.budget);
            if excess == 0 {
                return;
            }
            let Some((_, weak)) = self.idle.borrow_mut().pop_first() else {
                self.update(|s| {
                    s.peak_overflow = s.peak_overflow.max(excess);
                    // At this point every remaining redundant copy belongs to
                    // an active reader. Could dropping those alone be enough?
                    s.peak_excess_without_pinned_images = s
                        .peak_excess_without_pinned_images
                        .max(excess.saturating_sub(s.pinned_images));
                });
                return;
            };
            if let Some(entry) = weak.upgrade() {
                entry.evict();
            }
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        if let Some(r) = &self.readers {
            let r = r.borrow();
            for (site, (bytes, chunks)) in &r.peaks {
                let (at_peak, live) = r.together.get(site).copied().unwrap_or_default();
                eprintln!("DDIR_SITE {site} max_bytes={bytes} max_chunks={chunks} at_peak_bytes={at_peak} at_peak_chunks={live}");
            }
        }
        if let Some(disk) = &self.disk {
            eprintln!(
                "DDIR_DISK {:?} nocache={}",
                disk.stats(),
                cfg!(target_os = "macos")
            );
        }
        if let Some(profile) = &self.profile {
            eprintln!("DDIR_RAM_PROFILE {:?}", profile.get());
        }
        eprintln!(
            "DDIR_RAM budget={} keep={} {:?}",
            self.budget,
            self.keep,
            self.stats.get()
        );
    }
}

// Registration belongs to the physical unit, so handles in different batches
// share one charge, one optional image and one set of readers.
pub(super) struct Page<T, R> {
    pool: Rc<Pool>,
    victim: Weak<dyn Victim>,
    models: Option<Box<history::Sizes>>,
    idle_at: Cell<Option<usize>>,
    site: Cell<Option<Site>>,
    // A zero charge denotes a cold page.
    decoded: Cell<usize>,
    image: RefCell<Option<Box<[u8]>>>,
    extent: Cell<Option<Extent>>,
    attempted: Cell<bool>,
    rejected: Cell<bool>,
    directory: OnceCell<blocks::Directory>,
    // A sparse read is a separate, discardable decoded entry. A second
    // incompatible pin never changes the coordinates of an existing one.
    subset: RefCell<Option<(Vec<usize>, Rc<Entry<T, R>>)>>,
    fragment: bool,
    load: fn(&Rc<Entry<T, R>>, Option<&[i64]>) -> Option<Rc<Entry<T, R>>>,
}

impl<T, R> Page<T, R> {
    fn start_read(&self, site: Site) {
        if let Some(r) = &self.pool.readers {
            self.site.set(Some(site));
            let mut r = r.borrow_mut();
            let count = r.active.entry(site).or_default();
            count.0 += self.decoded.get();
            count.1 += 1;
            let now = *count;
            let peak = r.peaks.entry(site).or_default();
            peak.0 = peak.0.max(now.0);
            peak.1 = peak.1.max(now.1);
            let total = self.pool.stats.get().pinned;
            if total > r.high {
                r.high = total;
                r.together = r.active.clone();
            }
        }
    }

    fn finish_read(&self) {
        if let Some(r) = &self.pool.readers {
            let mut r = r.borrow_mut();
            let pair = r.active.get_mut(&self.site.take().unwrap()).unwrap();
            pair.0 -= self.decoded.get();
            pair.1 -= 1;
        }
    }

    fn idle(&self) {
        if self.rejected.get() {
            return;
        }
        let id = self.pool.clock.get();
        self.pool.clock.set(id + 1);
        assert!(self.idle_at.replace(Some(id)).is_none());
        self.pool
            .idle
            .borrow_mut()
            .insert(id, Weak::clone(&self.victim));
    }

    fn remove(&self) {
        if let Some(id) = self.idle_at.take() {
            self.pool.idle.borrow_mut().remove(&id);
        }
    }
}

impl<T, R> Drop for Page<T, R> {
    fn drop(&mut self) {
        self.remove();
        if let Some(extent) = self.extent.take() {
            self.pool.disk.as_ref().unwrap().release(extent);
        }
        if let (Some(cell), Some(sizes)) = (&self.pool.profile, &self.models) {
            let mut profile = cell.get();
            for (i, bytes) in sizes.iter().enumerate() {
                profile.live[i] -= bytes;
            }
            cell.set(profile);
        }
        self.pool.update(|s| {
            s.decoded -= self.decoded.get();
            s.compressed -= self.image.get_mut().as_ref().map_or(0, |x| x.len());
            s.retired_unencoded += usize::from(!self.fragment && !self.attempted.get());
            if let Some(dir) = self.directory.get() {
                s.directory_bytes -= dir.bytes();
            }
        });
    }
}

// Estimate resident payloads. Published roots already retain a frame.
fn charge<T, R>(data: &Indexed<T, R>) -> usize {
    data.keys().encoded().unwrap().len()
        + data.vals().encoded().unwrap().len()
        + data
            .times()
            .raw_lanes()
            .iter()
            .map(|v| v.capacity() * 8)
            .sum::<usize>()
        + data.columns.diffs.capacity() * size_of::<R>()
        + data.hashes.as_ref().map_or(0, |v| v.capacity() * 8)
}

fn decompress(image: &[u8]) -> Vec<u8> {
    lz4_flex::decompress_size_prepended(image).expect("local LZ4 image")
}

fn decode<T>(raw: Vec<u8>) -> Indexed<T, Diff> {
    let c = CorgiContainer::from_bytes(BytesMut::from(raw).freeze());
    Indexed::new(c.keys, c.vals, c.times, c.diffs)
}

pub(super) fn seal<T: 'static, R: 'static>(entry: &Rc<Entry<T, R>>) {
    if entry.rows == 0 || entry.page.get().is_some() {
        return;
    }
    ACTIVE.with(|pool| {
        if let Some(pool) = pool {
            // Only DDIR's concrete diff has a pager codec in this spike.
            // Leave generic chunk users independent of the exchange format.
            if let Some(entry) = (entry as &dyn Any).downcast_ref::<Rc<Entry<T, Diff>>>() {
                register(pool, entry);
            }
        }
    });
}

fn register<T: 'static>(pool: &Rc<Pool>, entry: &Rc<Entry<T, Diff>>) {
    attach(pool, entry, false);
}

fn attach<T: 'static>(pool: &Rc<Pool>, entry: &Rc<Entry<T, Diff>>, fragment: bool) {
    let bytes = charge(entry.data.borrow().as_ref().unwrap());
    let victim: Rc<dyn Victim> = Rc::clone(entry) as Rc<dyn Victim>;
    let page = entry.page.get_or_init(|| Page {
        pool: Rc::clone(pool),
        victim: Rc::downgrade(&victim),
        models: pool.profile.as_ref().filter(|_| !fragment).map(|cell| {
            let sizes = history::sizes(bytes, entry.data.borrow().as_ref().unwrap());
            let mut profile = cell.get();
            for (i, size) in sizes.iter().enumerate() {
                profile.live[i] += size;
                profile.peak[i] = profile.peak[i].max(profile.live[i]);
            }
            cell.set(profile);
            Box::new(sizes)
        }),
        idle_at: Cell::default(),
        site: Cell::default(),
        decoded: Cell::new(bytes),
        image: RefCell::default(),
        extent: Cell::default(),
        attempted: Cell::default(),
        rejected: Cell::default(),
        directory: OnceCell::new(),
        subset: RefCell::default(),
        fragment,
        load,
    });
    if fragment {
        // The caller pins this freshly loaded entry before trimming.
        pool.update(|s| s.decoded += bytes);
        return;
    }
    let idle = entry.readers.get() == 0;
    pool.update(|s| {
        s.sealed += 1;
        s.decoded += bytes;
        if !idle {
            s.pinned += bytes;
        }
    });
    if idle {
        page.idle();
    } else {
        page.start_read(Location::caller());
    }
    pool.trim();
    if pool.readers.is_some() {
        let s = pool.stats.get();
        eprintln!(
            "DDIR_SEAL sealed={} decoded={} compressed={} pinned={}",
            s.sealed, s.decoded, s.compressed, s.pinned
        );
    }
}

impl<T> Victim for Entry<T, Diff> {
    fn evict(&self) {
        assert_eq!(self.readers.get(), 0);
        let p = self.page.get().unwrap();
        p.idle_at.set(None);
        let bytes = p.decoded.get();
        // Both policies write at most once while the backing copy exists.
        // Disk holds the only encoded copy in spill mode. A second eviction
        // can just drop the clean decoded cache entry.
        if !p.fragment && p.extent.get().is_none() && p.image.borrow().is_none() {
            let start = Instant::now();
            if let Some(target) = p.pool.block_bytes {
                let disk = p.pool.disk.as_ref().unwrap();
                let (directory, image) = blocks::Directory::encode(
                    self.data.borrow().as_ref().unwrap(),
                    target,
                    disk.compress,
                );
                p.attempted.set(true);
                p.pool.update(|s| {
                    s.encoded += 1;
                    s.encode_ns += start.elapsed().as_nanos();
                    s.directory_bytes += directory.bytes();
                    s.blocks_written += directory.len();
                });
                p.extent.set(Some(disk.write(&image, false)));
                assert!(p.directory.set(directory).is_ok());
            } else {
                let mut raw = Vec::with_capacity(bytes);
                self.data
                    .borrow()
                    .as_ref()
                    .unwrap()
                    .columns
                    .into_bytes(&mut raw);
                // The LZ4 prefix is a u32. Disk can always take raw frames.
                let disk = p.pool.disk.as_ref();
                let image = (disk.is_none_or(|d| d.compress) && u32::try_from(raw.len()).is_ok())
                    .then(|| lz4_flex::compress_prepend_size(&raw).into_boxed_slice());
                p.attempted.set(true);
                p.pool.update(|s| {
                    s.encode_ns += start.elapsed().as_nanos();
                    s.encoded += 1;
                });
                if let Some(disk) = disk {
                    let compressed = image.as_deref().filter(|i| i.len() < raw.len());
                    let extent = disk.write(compressed.unwrap_or(&raw), compressed.is_some());
                    p.extent.set(Some(extent));
                } else if let Some(image) = image.filter(|i| i.len() < bytes) {
                    p.pool.update(|s| s.compressed += image.len());
                    p.image.replace(Some(image));
                } else {
                    // With RAM alone the decoded copy is cheaper.
                    p.rejected.set(true);
                    p.pool.update(|s| s.incompressible += 1);
                    return;
                }
            }
        }
        self.data.take();
        p.decoded.set(0);
        p.pool.update(|s| {
            s.decoded -= bytes;
            s.evictions += 1;
        });
    }
}

/// Fill the full entry or return a distinct, disposable view for a sparse
/// read. Both use the normal pin counts, budget and last-release queue.
fn load<T: 'static>(entry: &Rc<Entry<T, Diff>>, ids: Option<&[i64]>) -> Option<Rc<Entry<T, Diff>>> {
    let p = entry.page.get().unwrap();
    let (data, elapsed) = if let Some(dir) = p.directory.get() {
        let keep = dir.select(ids);
        if keep.is_empty() {
            p.pool.update(|s| s.directory_misses += 1);
            return None;
        }
        if let Some((cached, view)) = p.subset.borrow().as_ref() {
            if *cached == keep && view.data.borrow().is_some() {
                p.pool.update(|s| s.subset_hits += 1);
                return Some(Rc::clone(view));
            }
        }
        p.subset.take();
        let (data, elapsed) = dir.read(
            p.pool.disk.as_ref().unwrap(),
            p.extent.get().unwrap(),
            &keep,
        );
        p.pool.update(|s| {
            s.blocks_available += dir.len();
            s.blocks_decoded += keep.len();
        });
        if keep.len() < dir.len() {
            let view = super::CorgiChunk::from_indexed(data).0;
            attach(&p.pool, &view, true);
            p.subset.replace(Some((keep, Rc::clone(&view))));
            p.pool.update(|s| {
                s.loads += 1;
                s.load_ns += elapsed;
                s.subset_loads += 1;
            });
            return Some(view);
        }
        (data, elapsed)
    } else {
        let from_disk = p.extent.get().map(|extent| {
            let image = p.pool.disk.as_ref().unwrap().read(extent);
            (image, extent.compressed)
        });
        let start = Instant::now();
        let raw = match from_disk {
            Some((image, false)) => image,
            Some((image, true)) => decompress(&image),
            None => decompress(p.image.borrow().as_ref().unwrap()),
        };
        let data = decode(raw);
        (data, start.elapsed().as_nanos())
    };
    assert_eq!(data.times().len(), entry.rows);
    debug_assert!(data.ids().is_sorted());
    let bytes = charge(&data);
    p.decoded.set(bytes);
    entry.data.replace(Some(Rc::new(data)));
    p.pool.update(|s| {
        s.decoded += bytes;
        s.loads += 1;
        s.load_ns += elapsed;
        if p.pool.disk.is_none() && !p.pool.keep {
            s.compressed -= p.image.take().unwrap().len();
        }
    });
    Some(Rc::clone(entry))
}

#[track_caller]
pub(super) fn open<T, R>(entry: &Rc<Entry<T, R>>, ids: Option<&[i64]>) -> Option<Pinned<T, R>> {
    let loaded;
    let entry = match entry.page.get() {
        Some(p) if p.decoded.get() == 0 => {
            loaded = (p.load)(entry, ids)?;
            &loaded
        }
        _ => entry,
    };
    let first = entry.readers.get() == 0;
    if let Some(p) = entry.page.get() {
        p.remove();
        p.pool.update(|s| {
            s.pins += 1;
            if first {
                s.pinned += p.decoded.get();
                s.pinned_images += p.image.borrow().as_ref().map_or(0, |i| i.len());
            }
        });
        if first {
            p.start_read(Location::caller());
            p.pool.trim();
        }
    }
    entry.readers.set(entry.readers.get() + 1);
    let data = Rc::clone(entry.data.borrow().as_ref().unwrap());
    Some(Pinned {
        data,
        lease: Lease(Rc::clone(entry)),
    })
}

pub(super) struct Lease<T, R>(pub(super) Rc<Entry<T, R>>);

impl<T, R> Drop for Lease<T, R> {
    fn drop(&mut self) {
        let entry = &self.0;
        entry.readers.set(entry.readers.get() - 1);
        if entry.readers.get() != 0 {
            return;
        }
        if let Some(p) = entry.page.get() {
            p.finish_read();
            p.pool.update(|s| {
                s.pinned -= p.decoded.get();
                s.pinned_images -= p.image.borrow().as_ref().map_or(0, |i| i.len());
            });
            // No need to encode an entry whose last owner is this reader.
            if Rc::strong_count(entry) > 1 {
                p.idle();
                p.pool.trim();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{chunk::CorgiChunk, fixtures as f};

    #[test]
    fn other_diffs_need_no_exchange_codec() {
        use differential_dataflow::difference::{IsZero, Semigroup};

        #[derive(Clone)]
        struct Weight(i64);
        impl IsZero for Weight {
            fn is_zero(&self) -> bool {
                self.0 == 0
            }
        }
        impl Semigroup for Weight {
            fn plus_equals(&mut self, rhs: &Self) {
                self.0 += rhs.0;
            }
        }

        let chunk = CorgiChunk::from_columns(
            f::ints(vec![1, 1]),
            f::unit(2),
            [0u64; 2].into_iter().collect(),
            vec![Weight(2), Weight(-1)],
        );
        seal(&chunk.0);
        assert!(chunk.0.page.get().is_none());
        assert_eq!(chunk.full().diffs()[0].0, 1);
    }

    #[test]
    fn diff_payload_models() {
        let mut d = Vec::with_capacity(64);
        d.resize(17, -1);
        let bytes = 80 + d.capacity() * 8;
        assert_eq!(models(bytes, &d), [bytes, 216, 88, 88]);
        d[0] = 1;
        assert_eq!(models(bytes, &d), [bytes, 216, 216, 83]);
        d[0] = 2;
        assert_eq!(models(bytes, &d), [bytes, 216, 216, 216]);
    }

    fn run() -> CorgiChunk<u64, i64> {
        let n = 1024;
        let keys = f::product(vec![f::ints(vec![5; n]), f::ints(vec![-9; n])]);
        CorgiChunk::from_columns(keys, f::unit(n), (0..n as u64).collect(), vec![-2; n])
    }

    #[test]
    fn unpressured_payload_retires_without_encoding() {
        let pool = Rc::new(Pool::new(usize::MAX, true));
        let c = run();
        register(&pool, &c.0);
        let read = c.full();
        drop(c);
        assert_eq!(read.diffs()[0], -2);
        drop(read);
        let s = pool.stats.get();
        assert_eq!((s.sealed, s.retired_unencoded, s.encoded), (1, 1, 0));
        assert_eq!((s.decoded, s.compressed, s.pinned), (0, 0, 0));
        assert!(pool.idle.borrow().is_empty());
    }

    #[test]
    fn concurrent_reads_and_reload_share_one_copy() {
        for keep in [true, false] {
            let pool = Rc::new(Pool::new(0, keep));
            let c = run();
            let first = c.full();
            let keys = std::sync::Arc::clone(first.keys());
            let ids = first.ids().into_owned();
            register(&pool, &c.0);
            let second = c.clone().full();
            let pinned = pool.stats.get().pinned;
            assert!(pinned > 0);
            drop(first);
            assert_eq!(pool.stats.get().pinned, pinned);
            assert_eq!(pool.stats.get().encoded, 0);
            drop(second);
            assert_eq!(pool.stats.get().decoded, 0);
            assert!(pool.stats.get().compressed < pinned);
            assert_eq!(c.bounds(), Some((ids[0], ids[0])));
            assert!(c.pin(Some(&[ids[0] ^ 1])).is_none());
            assert_eq!(pool.stats.get().loads, 0);
            for round in 1..=2 {
                let read = c.pin(Some(&ids[..1])).unwrap();
                let another = c.full();
                assert!(Rc::ptr_eq(&read.data, &another.data));
                assert_eq!(read.keys(), &keys);
                assert_eq!(&*read.ids(), &ids);
                assert_eq!(read.times().to_vec(), (0..1024u64).collect::<Vec<_>>());
                assert_eq!(read.diffs(), &[-2; 1024]);
                assert_eq!(pool.stats.get().loads, round);
                assert_eq!(pool.stats.get().compressed > 0, keep);
                assert_eq!(pool.stats.get().pinned_images, pool.stats.get().compressed);
            }
            let s = pool.stats.get();
            assert_eq!(s.encoded, if keep { 1 } else { 3 });
            assert_eq!((s.evictions, s.pinned, s.decoded), (3, 0, 0));
            drop(c);
            assert_eq!(pool.stats.get().compressed, 0);
        }
    }

    #[test]
    fn disk_spills_on_last_release_and_reuses_clean_backing() {
        for compress in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut pool = Pool::new(0, true);
            pool.disk = Some(Disk::new(dir.path().into(), compress));
            let pool = Rc::new(pool);
            let disk = pool.disk.as_ref().unwrap();
            let c = run();
            let held = c.full();
            let ids = held.ids().into_owned();
            register(&pool, &c.0);
            let alias = c.clone();
            let second = alias.full();
            drop(held);
            assert_eq!(disk.stats().writes, 0);
            drop(second);
            assert_eq!(disk.stats().writes, 1);
            assert_eq!(pool.stats.get().decoded, 0);
            assert_eq!(pool.stats.get().compressed, 0);
            assert_eq!(
                c.0.page.get().unwrap().extent.get().unwrap().compressed,
                compress
            );
            assert!(c.pin(Some(&[ids[0] ^ 1])).is_none());
            assert_eq!(disk.stats().reads, 0);
            for round in 1..=2 {
                let read = c.pin(Some(&ids[..1])).unwrap();
                let other = alias.full();
                assert!(Rc::ptr_eq(&read.data, &other.data));
                assert_eq!(&*read.ids(), ids.as_slice());
                assert_eq!(read.times().get(17), 17);
                assert_eq!(read.diffs(), &vec![-2; ids.len()]);
                assert_eq!(disk.stats().reads, round);
                drop((other, read));
                assert_eq!(disk.stats().writes, 1);
                assert_eq!(pool.stats.get().decoded, 0);
            }
            let read = c.full();
            drop((c, alias));
            assert!(disk.stats().live_bytes > 0);
            assert_eq!(read.diffs()[0], -2);
            drop(read);
            assert_eq!(disk.stats().live_bytes, 0);
            assert_eq!(disk.stats().writes, 1);
            assert_eq!(pool.stats.get().pinned, 0);
        }
    }

    #[test]
    fn last_release_sets_recency() {
        let a = run();
        let bytes = charge(&a.full());
        let pool = Rc::new(Pool::new(bytes * 2 + bytes / 2, true));
        let (b, c) = (run(), run());
        register(&pool, &a.0);
        register(&pool, &b.0);
        drop(a.full());
        register(&pool, &c.0);
        assert!(a.0.data.borrow().is_some());
        assert!(b.0.data.borrow().is_none());
        assert!(c.0.data.borrow().is_some());
        assert_eq!(pool.stats.get().evictions, 1);
        drop((a, b, c));
        assert!(pool.idle.borrow().is_empty());
    }
}
