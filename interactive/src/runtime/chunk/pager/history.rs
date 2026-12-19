//! Payload models only. One block here contains up to 512 adjacent updates.
//! All variants hold the ordering of the trace fixed.
use super::{Diff, Indexed};
use crate::runtime::col_times::ColTimes;

const ROWS: usize = 512;
const HISTORY: usize = 9;
const IDS: usize = 14;
pub(super) type Sizes = [usize; 4 + HISTORY + IDS];

/// Dense, constant-or-dense, u16 codes, minimum fixed-width codes.
/// A single value needs no codes. Allow dense fallback for every lane.
fn lane(n: usize, count: usize, width: usize) -> [usize; 4] {
    let dense = n * width;
    let dict = count * width;
    let bits = (usize::BITS - (count - 1).leading_zeros()) as usize;
    [
        dense,
        if count == 1 { width } else { dense },
        if count == 1 {
            width
        } else {
            dense.min(dict + 2 * n)
        },
        dense.min(dict + (bits * n).div_ceil(8)),
    ]
}

fn distinct(rows: &mut [usize], cmp: impl Fn(usize, usize) -> std::cmp::Ordering) -> usize {
    if rows[1..].iter().all(|&i| cmp(i, rows[0]).is_eq()) {
        return 1;
    }
    rows.sort_unstable_by(|&a, &b| cmp(a, b));
    1 + rows.windows(2).filter(|w| !cmp(w[0], w[1]).is_eq()).count()
}

fn history<T>(times: &ColTimes<T>, diffs: &[Diff]) -> [usize; HISTORY] {
    let mut result = [0; HISTORY];
    let mut rows = Vec::with_capacity(ROWS.min(diffs.len()));
    let time_width = times.raw_lanes().len() * 8;
    let diff_width = size_of::<Diff>();
    for start in (0..diffs.len()).step_by(ROWS) {
        let end = (start + ROWS).min(diffs.len());
        let n = end - start;
        rows.clear();
        rows.extend(start..end);
        let pair = |i: usize, j: usize| times.cmp(i, j).then_with(|| diffs[i].cmp(&diffs[j]));
        let runs = 1
            + (start + 1..end)
                .filter(|&i| !pair(i - 1, i).is_eq())
                .count();
        let t = distinct(&mut rows, |i, j| times.cmp(i, j));
        let d = distinct(&mut rows, |i, j| diffs[i].cmp(&diffs[j]));
        let td = if t == 1 || d == 1 {
            t.max(d)
        } else {
            distinct(&mut rows, pair)
        };
        let ts = lane(n, t, time_width);
        let ds = lane(n, d, diff_width);
        for i in 0..4 {
            result[i] += ts[i] + ds[i];
        }
        let pairs = lane(n, td, time_width + diff_width);
        result[4] += pairs[2];
        // Store an exclusive u16 end per run, elided for a uniform block.
        result[5] += pairs[1].min(runs * (time_width + diff_width + 2));
        // Change one column at a time, keeping the other densely packed.
        result[6] += ts[2] + ds[0];
        result[7] += ts[0] + ds[2];
        // One byte if the entire dictionary fits, otherwise two.
        let narrow = |count, width, fixed: usize| {
            if (2..=256).contains(&count) {
                fixed.min(count * width + n)
            } else {
                fixed
            }
        };
        result[8] += narrow(t, time_width, ts[2]) + narrow(d, diff_width, ds[2]);
    }
    result
}

// Direct u32 is the baseline for pre-encoded Datalog fields. Keep other
// shapes (and roots already smaller than u32) at their current frame size.
fn integers<'a>(field: corgi::Field<'a>, cols: &mut Vec<std::borrow::Cow<'a, [i64]>>) -> bool {
    match field.shape() {
        corgi::Shape::Unit => true,
        corgi::Shape::Prod(items) => {
            (0..items.len()).all(|i| integers(field.child(i).unwrap(), cols))
        }
        corgi::Shape::Int => {
            let values = field.ints();
            if !values.iter().all(|&v| u32::try_from(v).is_ok()) {
                return false;
            }
            cols.push(values);
            true
        }
        _ => false,
    }
}

// Payload for plain ids, a dictionary for whole tuples, dictionaries for
// individual fields, bit-packed FOR, and FOR with per-field dictionary fallback.
fn ids(root: &corgi::Root) -> [usize; 11] {
    let frame = root.encoded().unwrap().len();
    let mut cols = Vec::new();
    if !integers(root.root(), &mut cols) || cols.is_empty() {
        return [frame; 11];
    }
    let mut sizes = [0; 11];
    let mut rows = Vec::with_capacity(ROWS.min(root.len()));
    for start in (0..root.len()).step_by(ROWS) {
        let end = (start + ROWS).min(root.len());
        let n = end - start;
        rows.clear();
        rows.extend(start..end);
        sizes[0] += 4 * n * cols.len();
        // Count adjacent whole-row runs before sorting any offsets.
        let runs = 1
            + (start + 1..end)
                .filter(|&i| cols.iter().any(|c| c[i - 1] != c[i]))
                .count();
        let mut full = 0;
        let mut heads = 0;
        for col in &cols {
            let count = distinct(&mut rows, |i, j| col[i].cmp(&col[j]));
            let [_, _, dict, packed_dict] = lane(n, count, 4);
            let range = (col[rows[n - 1]] - col[rows[0]]) as u32;
            let bits = (32 - range.leading_zeros()) as usize;
            let packed = (4 + (bits * n).div_ceil(8)).min(4 * n);
            if cols.len() == 1 {
                sizes[1] += dict;
            }
            sizes[2] += dict;
            sizes[3] += packed;
            sizes[4] += packed.min(dict);
            sizes[5] += packed_dict;
            sizes[6] += packed.min(packed_dict);
            // Controls for the CSPA 15/64 input. Widen for outliers, so
            // every model can also represent inputs outside this fixture.
            let high = col[rows[n - 1]] as u32;
            let width = (32 - high.leading_zeros()) as usize;
            sizes[7] += (n * width.max(19)).div_ceil(8);
            sizes[8] += (n * width).div_ceil(8);
            full += packed;
            heads += (4 + (bits * runs).div_ceil(8)).min(4 * runs);
        }
        // A first row is implicit. A bitmap uses one bit per row. Both
        // representations allow heads to be read without expanding runs.
        let ends = 2 * (runs - 1);
        sizes[9] += full.min(heads + ends);
        sizes[10] += full.min(heads + ends.min(n.div_ceil(8)));
        if cols.len() > 1 {
            let tuples = distinct(&mut rows, |i, j| {
                cols.iter().map(|c| c[i]).cmp(cols.iter().map(|c| c[j]))
            });
            sizes[1] += lane(n, tuples, 4 * cols.len())[2];
        }
    }
    sizes.map(|b| b.min(frame))
}

pub(super) fn sizes<T>(bytes: usize, data: &Indexed<T, Diff>) -> Sizes {
    let diffs = &data.columns.diffs;
    let mut sizes = [0; 4 + HISTORY + IDS];
    sizes[..4].copy_from_slice(&super::models(bytes, diffs));
    let times = data.times();
    let rest = bytes
        - diffs.capacity() * size_of::<Diff>()
        - times
            .raw_lanes()
            .iter()
            .map(|lane| lane.capacity() * 8)
            .sum::<usize>();
    let costs = history(times, diffs);
    for (slot, cost) in sizes[4..].iter_mut().zip(costs) {
        *slot = rest + cost;
    }
    let k = ids(data.keys());
    let v = ids(data.vals());
    // Include the same u16 histories and the original routing hashes.
    let base =
        sizes[6] - data.keys().encoded().unwrap().len() - data.vals().encoded().unwrap().len();
    sizes[4 + HISTORY..].copy_from_slice(&[
        base + k[0] + v[0],
        base + k[1] + v[0],
        base + k[0] + v[1],
        base + k[2] + v[2],
        base + k[3] + v[3],
        base + k[4] + v[4],
        base + k[5] + v[5],
        base + k[6] + v[6],
        base + k[7] + v[7],
        base + k[8] + v[8],
        base + k[3] + v[8],
        base + k[8] + v[3],
        base + k[9] + v[3],
        base + k[10] + v[3],
    ]);
    sizes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn id_models_use_local_ranges_and_respect_the_declared_tuple() {
        use crate::runtime::fixtures as f;
        let a = f::ints((0..64).map(|x| if x % 2 == 0 { 0 } else { u32::MAX as i64 }));
        let b = f::ints(500..564);
        let both = f::product(vec![a, b]);
        assert_eq!(
            ids(&both),
            [512, 512, 392, 308, 188, 272, 68, 408, 336, 308, 308]
        );
        let negative = f::ints(vec![-1; 64]);
        assert_eq!(ids(&negative), [negative.encoded().unwrap().len(); 11]);
    }

    #[test]
    fn runs_restart_and_use_whole_keys() {
        use crate::runtime::fixtures as f;
        let a = f::ints((0..1024).map(|i| 200000 + i / 8));
        let b = f::ints((0..1024).map(|i| i % 2));
        // Each block has 64 distinct heads using six bits each.
        assert_eq!(&ids(&a)[7..], &[2432, 2304, 356, 232]);
        let tuple = ids(&f::product(vec![a, b]));
        assert_eq!(tuple[10], tuple[3]);
    }

    #[test]
    fn costs_use_original_order_and_restart_per_block() {
        let times = (0..32u64).map(|i| i % 2).collect();
        let diffs = [1; 32];
        assert_eq!(
            history(&times, &diffs),
            [512, 264, 88, 28, 96, 512, 336, 264, 56]
        );
        let times = (0..32u64).map(|i| i / 16).collect();
        assert_eq!(
            history(&times, &diffs),
            [512, 264, 88, 28, 96, 36, 336, 264, 56]
        );
        let times = (0..513u64).map(|i| i / 512).collect();
        assert_eq!(
            history(&times, &[1; 513]),
            [8208, 32, 32, 32, 32, 32, 4120, 4120, 32]
        );
    }

    #[test]
    fn correlated_lanes_can_share_one_code() {
        let times = (0..32u64).map(|i| i % 2).collect();
        let diffs: Vec<_> = (0..32).map(|i| 1 + i % 2).collect();
        assert_eq!(
            history(&times, &diffs),
            [512, 512, 160, 40, 96, 512, 336, 336, 96]
        );
    }
}
