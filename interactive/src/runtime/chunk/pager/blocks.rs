//! A spilled chunk is a contiguous run of independently encoded blocks.
//! The directory stays with the descriptor. Routing hashes are regenerated
//! only for the selected rows, after stitching them into one ordered read.
use super::{CorgiContainer, Diff, Disk, Extent, Indexed};
use crate::runtime::col_times::ColTimes;
use corgi::{publish, Heap, Lens};
use std::ops::Range;
use timely::bytes::arc::BytesMut;
use timely::dataflow::channels::ContainerBytes;

struct Block {
    lo: i64,
    hi: i64,
    end: usize,
    rows: u32,
    compressed: bool,
}

pub(super) struct Directory {
    blocks: Box<[Block]>,
}

// Aim for the requested bytes on average. Prefer an identifier boundary
// within 1/8 of the target, but let very long runs span as many blocks
// as necessary. Never let the cut escape the chunk.
fn cut(ids: &[i64], start: usize, rows: usize) -> usize {
    let end = (start + rows).min(ids.len());
    if end == ids.len() || ids[end - 1] != ids[end] {
        return end;
    }
    for step in 1..=rows / 8 {
        if end + step >= ids.len() || ids[end + step] != ids[end] {
            return end + step;
        }
        if ids[end - step - 1] != ids[end] {
            return end - step;
        }
    }
    end
}

fn slice<T>(data: &Indexed<T, Diff>, rows: Range<usize>) -> CorgiContainer<T, Diff> {
    let mut h = Heap::new();
    let [keys, vals] = [data.keys(), data.vals()].map(|root| {
        let col = root.import(&mut h);
        let part = h.gather_spans(&[&col], &[0], &[rows.start], Lens::All(rows.len()));
        publish(&mut h, part).unwrap()
    });
    let mut times = ColTimes::new();
    times.push_range(data.times(), rows.start, rows.end);
    CorgiContainer {
        keys,
        vals,
        times,
        diffs: data.diffs()[rows].to_vec(),
    }
}

fn join<T>(mut parts: Vec<CorgiContainer<T, Diff>>) -> Indexed<T, Diff> {
    if parts.len() == 1 {
        let c = parts.pop().unwrap();
        return Indexed::new(c.keys, c.vals, c.times, c.diffs);
    }
    let lens: Vec<_> = parts.iter().map(|c| c.diffs.len()).collect();
    let tags: Vec<_> = (0..parts.len()).collect();
    let starts = vec![0; parts.len()];
    let mut h = Heap::new();
    let [keys, vals] = [true, false].map(|key| {
        let cols: Vec<_> = parts
            .iter()
            .map(|c| if key { &c.keys } else { &c.vals }.import(&mut h))
            .collect();
        let col = h.gather_spans(
            &cols.iter().collect::<Vec<_>>(),
            &tags,
            &starts,
            Lens::Each(&lens),
        );
        publish(&mut h, col).unwrap()
    });
    let mut times = ColTimes::new();
    let mut diffs = Vec::with_capacity(lens.iter().sum());
    for c in &parts {
        times.push_range(&c.times, 0, c.times.len());
        diffs.extend_from_slice(&c.diffs);
    }
    Indexed::new(keys, vals, times, diffs)
}

impl Directory {
    pub(super) fn encode<T>(
        data: &Indexed<T, Diff>,
        target: usize,
        compress: bool,
    ) -> (Self, Vec<u8>) {
        let ids = data.ids();
        let n = ids.len();
        let bytes = data.keys().encoded().unwrap().len()
            + data.vals().encoded().unwrap().len()
            + 8 * n * (1 + data.times().raw_lanes().len());
        let rows = (target.saturating_mul(n) / bytes).clamp(1, n);
        let mut blocks = Vec::with_capacity(n.div_ceil(rows));
        let (mut image, mut raw) = (Vec::new(), Vec::new());
        let mut start = 0;
        while start < n {
            let end = cut(&ids, start, rows);
            raw.clear();
            if end - start == n {
                data.columns.into_bytes(&mut raw);
            } else {
                slice(data, start..end).into_bytes(&mut raw);
            }
            let packed = (compress && u32::try_from(raw.len()).is_ok())
                .then(|| lz4_flex::compress_prepend_size(&raw))
                .filter(|packed| packed.len() < raw.len());
            image.extend_from_slice(packed.as_deref().unwrap_or(&raw));
            blocks.push(Block {
                lo: ids[start],
                hi: ids[end - 1],
                end: image.len(),
                rows: (end - start).try_into().unwrap(),
                compressed: packed.is_some(),
            });
            start = end;
        }
        (
            Self {
                blocks: blocks.into_boxed_slice(),
            },
            image,
        )
    }

    pub(super) fn len(&self) -> usize {
        self.blocks.len()
    }
    pub(super) fn bytes(&self) -> usize {
        std::mem::size_of_val(&*self.blocks)
    }

    /// A sparse search skips gaps with binary searches. Keep equality at
    /// both ends, including every continuation of a shared identifier.
    pub(super) fn select(&self, ids: Option<&[i64]>) -> Vec<usize> {
        let Some(mut wanted) = ids else {
            return (0..self.len()).collect();
        };
        let mut next = 0;
        let mut keep = Vec::new();
        while let Some(&first) = wanted.first() {
            next += self.blocks[next..].partition_point(|b| b.hi < first);
            let Some(block) = self.blocks.get(next) else {
                break;
            };
            wanted = &wanted[wanted.partition_point(|&id| id < block.lo)..];
            if wanted.first().is_some_and(|&id| id <= block.hi) {
                keep.push(next);
            }
            next += 1;
        }
        // Dense requests get a single reusable whole-chunk pin.
        if 2 * keep.len() >= self.len() {
            return (0..self.len()).collect();
        }
        keep
    }

    fn start(&self, i: usize) -> usize {
        if i == 0 {
            0
        } else {
            self.blocks[i - 1].end
        }
    }

    /// Join nearby reads but skip decoding intervening blocks.
    pub(super) fn read<T>(
        &self,
        disk: &Disk,
        extent: Extent,
        keep: &[usize],
    ) -> (Indexed<T, Diff>, u128) {
        let groups = || keep.chunk_by(|&a, &b| self.start(b) - self.blocks[a].end <= disk.read_gap);
        let ranges = groups().map(|g| self.start(g[0])..self.blocks[*g.last().unwrap()].end);
        let images = disk.read_ranges(extent, ranges);
        let start = std::time::Instant::now();
        let mut parts = Vec::with_capacity(keep.len());
        for (g, image) in groups().zip(images) {
            let base = self.start(g[0]);
            for &i in g {
                let b = &self.blocks[i];
                let bytes = &image[self.start(i) - base..b.end - base];
                let raw = if b.compressed {
                    super::decompress(bytes)
                } else {
                    bytes.to_vec()
                };
                let c = CorgiContainer::from_bytes(BytesMut::from(raw).freeze());
                assert_eq!(c.times.len(), b.rows as usize);
                parts.push(c);
            }
        }
        let data = join(parts);
        (data, start.elapsed().as_nanos())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{
        chunk::{
            pager::{register, Pool},
            CorgiChunk, TEST_HASH,
        },
        fixtures as f,
    };
    use std::rc::Rc;

    fn pool(dir: &tempfile::TempDir, compress: bool, block: usize, budget: usize) -> Rc<Pool> {
        let mut pool = Pool::new(budget, true);
        pool.disk = Some(Disk::new(dir.path().into(), compress));
        pool.block_bytes = Some(block);
        Rc::new(pool)
    }

    /// Isolate the cost of one cold read. Each selected identifier
    /// contributes eight distinct values. Force eviction between pins.
    #[test]
    #[ignore = "one million updates per layout, run in release mode"]
    fn cold_read_sweep() {
        const KEYS: usize = 1 << 17;
        const ROWS: usize = KEYS * 8;
        let dir = tempfile::tempdir().unwrap();
        println!("PROBE block_kib\tkeys\treturned_rows\tread_calls\tread_bytes\tmedian_us");
        for kib in [0, 4, 16, 64, 256] {
            let mut owner = Pool::new(0, true);
            owner.disk = Some(Disk::new(dir.path().into(), true));
            owner.block_bytes = (kib != 0).then_some(kib * 1024);
            let pool = Rc::new(owner);
            let disk = pool.disk.as_ref().unwrap();
            let col = |factor| f::ints((0..ROWS).map(|r| (r / 8) as i64 * factor));
            let ch = CorgiChunk::from_columns(
                f::product(vec![col(1i64), col(7i64)]),
                f::ints((0..ROWS).map(|r| (r % 8) as i64)),
                std::iter::repeat_n(0u64, ROWS).collect(),
                vec![1; ROWS],
            );
            let mut ids = ch.full().ids().into_owned();
            ids.dedup();
            assert_eq!(ids.len(), KEYS);
            register(&pool, &ch.0);
            for count in [1, 8, 128, 2048, KEYS] {
                let ask: Vec<_> = (0..count)
                    .map(|i| ids[(2 * i + 1) * KEYS / (2 * count)])
                    .collect();
                let mut elapsed = [0; 5];
                let mut reported = None;
                for time in &mut elapsed {
                    let before = (disk.stats().read_calls, disk.stats().read_bytes);
                    let start = std::time::Instant::now();
                    let read = ch.pin(Some(&ask)).unwrap();
                    *time = start.elapsed().as_micros();
                    let current = (
                        read.diffs().len(),
                        disk.stats().read_calls - before.0,
                        disk.stats().read_bytes - before.1,
                    );
                    if let Some(last) = reported.replace(current) {
                        assert_eq!(last, current);
                    }
                    let lane = read.ids();
                    for key in &ask {
                        let first = lane.partition_point(|id| id < key);
                        assert_eq!(lane.partition_point(|id| id <= key) - first, 8);
                    }
                    drop(lane);
                    drop(read);
                    assert_eq!(pool.stats.get().decoded, 0);
                }
                elapsed.sort_unstable();
                let (rows, calls, bytes) = reported.unwrap();
                println!(
                    "PROBE {kib}\t{count}\t{rows}\t{calls}\t{bytes}\t{}",
                    elapsed[2]
                );
            }
            assert_eq!(disk.stats().writes, 1);
        }
    }

    #[test]
    fn cuts_prefer_boundaries_and_make_progress_through_long_runs() {
        assert_eq!(cut(&[0, 1, 2, 3, 4, 5, 6, 7, 7, 7], 0, 8), 7);
        assert_eq!(cut(&[0, 1, 2, 3, 4, 5, 6, 6, 6, 7], 0, 8), 9);
        assert_eq!(cut(&[7; 30], 8, 8), 16);
        assert_eq!(cut(&[7; 30], 24, 8), 30);
    }

    #[test]
    fn overlapping_pins_keep_their_own_rows_and_share_the_backing() {
        let dir = tempfile::tempdir().unwrap();
        for compress in [false, true] {
            // Even the first two rows occupy separate blocks, so there
            // are gaps inside the chunk bounds known from metadata.
            let pool = pool(&dir, compress, 1, 0);
            let disk = pool.disk.as_ref().unwrap();
            let ids = [i64::MIN, -9, -3, 0, 1, 1, 1, 3, 4, 9, 12, i64::MAX];
            let ch = CorgiChunk::from_columns(
                f::ints(ids),
                f::unit(ids.len()),
                (0..ids.len() as u64).collect(),
                vec![1; ids.len()],
            );
            register(&pool, &ch.0);
            assert!(ch.pin(Some(&[-4, 2, 8])).is_none());
            assert_eq!(disk.stats().reads, 0);
            let ends = ch.pin(Some(&[i64::MIN, i64::MAX])).unwrap();
            assert_eq!(&*ends.ids(), &[i64::MIN, i64::MAX]);
            let again = ch.pin(Some(&[i64::MIN, i64::MAX])).unwrap();
            assert!(Rc::ptr_eq(&ends.data, &again.data));
            drop(again);
            let middle = ch.pin(Some(&[1, 1])).unwrap();
            assert_eq!(middle.times().to_vec(), [4, 5, 6]);
            let whole = ch.full();
            assert_eq!(&*whole.ids(), &ids);
            assert_eq!(disk.stats().reads, 3);
            assert_eq!(pool.stats.get().blocks_decoded, 2 + 3 + ids.len());
            assert_eq!(pool.stats.get().subset_hits, 1);
            drop((ch, whole));
            // Independent reads survive both a full pin and retirement.
            assert_eq!(ends.times().to_vec(), [0, 11]);
            assert_eq!(&*middle.ids(), &[1, 1, 1]);
            drop((middle, ends));
            assert_eq!(disk.stats().writes, 1);
            assert_eq!(disk.stats().live_bytes, 0);
            let s = pool.stats.get();
            assert_eq!((s.decoded, s.pinned, s.directory_bytes), (0, 0, 0));
            assert!(pool.idle.borrow().is_empty());
        }
    }

    #[test]
    fn coalescing_changes_io_without_changing_decoded_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut results = Vec::new();
        for gap in [0, usize::MAX] {
            let mut disk = Disk::new(dir.path().into(), true);
            disk.read_gap = gap;
            // Each row is its own block. The two requested rows bracket
            // seven irrelevant rows, including some variable-length lists.
            let lists = corgi::build(|h| {
                let values = h.i64((0..45).collect());
                h.list_from_ends((1..=9).map(|i| i * (i + 1) / 2).collect(), values)
                    .unwrap()
            })
            .unwrap();
            let data = Indexed::new(f::ints(-4..=4), lists, (0u64..9).collect(), vec![1; 9]);
            let (directory, image) = Directory::encode(&data, 1, true);
            let extent = disk.write(&image, false);
            let keep = directory.select(Some(&[-4, -4, 4]));
            assert_eq!(keep, [0, 8]);
            let (read, _) = directory.read::<u64>(&disk, extent, &keep);
            assert_eq!(&*read.ids(), &[-4, 4]);
            assert_eq!(read.times().to_vec(), [0, 8]);
            let expected = slice(&data, 0..1)
                .into_updates()
                .into_iter()
                .chain(slice(&data, 8..9).into_updates())
                .collect::<Vec<_>>();
            assert_eq!(read.container().into_updates(), expected);
            assert_eq!(disk.stats().reads, 1);
            results.push(disk.stats().read_calls);
            disk.release(extent);
        }
        assert_eq!(results, [2, 1]);
    }

    #[test]
    fn sparse_hashed_reads_rebuild_collisions_and_are_evictable() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool(&dir, true, 512, 8192);
        let disk = pool.disk.as_ref().unwrap();
        TEST_HASH.set(Some(|keys| {
            keys.root()
                .child(0)
                .unwrap()
                .ints()
                .iter()
                .map(|k| k / 20)
                .collect()
        }));
        let n = 2000usize;
        let keys = f::product(vec![f::ints(0..n as i64), f::ints([17; 2000])]);
        use crate::runtime::chunk::{forced, Key};
        let ch = forced(
            Key::admit(keys),
            f::ints(0..n as i64),
            (0..n as u64).collect(),
            vec![-1; n],
        );
        register(&pool, &ch.0);
        for _ in 0..2 {
            let read = ch.pin(Some(&[12, 75])).unwrap();
            assert!(read.ids_are_hashes());
            let vals = read.vals().root().ints();
            let matched: Vec<_> = read
                .ids()
                .iter()
                .zip(vals.iter())
                .filter_map(|(&id, &v)| [12, 75].contains(&id).then_some(v))
                .collect();
            assert_eq!(matched, (240..260).chain(1500..1520).collect::<Vec<_>>());
            assert!(vals.len() < 100);
        }
        assert_eq!(disk.stats().reads, 1);
        assert_eq!(pool.stats.get().subset_hits, 1);
        let full = ch.full();
        assert_eq!(full.ids().len(), n);
        assert_eq!(full.ids()[1517], 75);
        drop(full);
        assert_eq!(pool.stats.get().decoded, 0);
        drop(ch.pin(Some(&[12, 75])).unwrap());
        assert_eq!(disk.stats().reads, 3);
        assert_eq!(disk.stats().writes, 1);
        drop(ch);
        assert_eq!(pool.stats.get().decoded, 0);
        TEST_HASH.set(None);
    }
}
