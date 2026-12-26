use std::fmt::Write as _;

use serde::Deserialize;
use tracing::warn;

const EXPECTED_STAT_VERSION: u32 = 7;
const SIZE_CLASSES: [&str; 6] = [
    "0-64B",
    "64B-512B",
    "512B-4KiB",
    "4KiB-16KiB",
    "16KiB-80KiB",
    ">80KiB",
];
// Upper bounds of the 5 finite histogram buckets. The final bound (80 KiB = 81,920 B) matches
// mimalloc's `MI_LARGE_MAX_OBJ_SIZE` when `MI_ENABLE_LARGE_PAGES=0` (the default); anything
// larger lands in `MI_BIN_SINGLETON` (`page_size == 0`) and is counted only in `le="+Inf"`.
const HISTOGRAM_BOUNDS: [u64; 5] = [64, 512, 4_096, 16_384, 81_920];

#[derive(Debug, Deserialize)]
struct StatCount {
    total: i64,
    current: i64,
}

#[derive(Debug, Deserialize)]
struct ProcessStats {
    rss_current: u64,
}

#[derive(Debug, Deserialize)]
struct BinStat {
    total: i64,
    current: i64,
    block_size: u64,
    page_size: u64,
}

#[derive(Debug, Deserialize)]
struct Stats {
    stat_version: u32,
    process: ProcessStats,
    allocated: StatCount,
    committed: StatCount,
    reserved: StatCount,
    pages: StatCount,
    pages_abandoned: StatCount,
    pages_os_allocated: StatCount,
    // Marked deprecated in `mimalloc-stats.h`, but still populated and used by
    // `mi_stats_print_bins` for >80 KiB singleton-allocation byte totals; guarded by
    // `EXPECTED_STAT_VERSION` and the live test.
    malloc_huge: StatCount,
    #[cfg(test)]
    malloc_count: i64,
    purged: i64,
    mmap_calls: i64,
    purge_calls: i64,
    malloc_bins: Vec<BinStat>,
}

/// Snapshots process-wide mimalloc statistics and appends them in Prometheus text format.
pub(super) fn encode(buf: &mut String) {
    let Some(raw) = ::mimalloc::stats_json() else {
        warn!("mimalloc::stats_json returned null");
        return;
    };
    let stats: Stats = match serde_json::from_str(&raw) {
        Ok(stats) => stats,
        Err(err) => {
            warn!(%err, "failed to parse mimalloc::stats_json output");
            return;
        }
    };
    if stats.stat_version != EXPECTED_STAT_VERSION {
        warn!(
            stat_version = stats.stat_version,
            expected = EXPECTED_STAT_VERSION,
            "unexpected mimalloc MI_STAT_VERSION; skipping mimalloc metrics"
        );
        return;
    }
    encode_stats(&stats, buf);
}

fn encode_stats(stats: &Stats, buf: &mut String) {
    if !buf.is_empty() && !buf.ends_with('\n') {
        buf.push('\n');
    }

    write_sample(
        buf,
        "mimalloc_allocated_bytes",
        "Current block bytes allocated through mimalloc.",
        "gauge",
        non_neg(stats.allocated.current),
    );
    write_sample(
        buf,
        "mimalloc_committed_bytes",
        "Current bytes committed from the OS by mimalloc.",
        "gauge",
        non_neg(stats.committed.current),
    );
    write_sample(
        buf,
        "mimalloc_reserved_bytes",
        "Current virtual memory bytes reserved by mimalloc.",
        "gauge",
        non_neg(stats.reserved.current),
    );
    write_sample(
        buf,
        "mimalloc_rss_bytes",
        "Current process resident set size reported by mimalloc.",
        "gauge",
        stats.process.rss_current,
    );

    write_sample(
        buf,
        "mimalloc_purged_bytes_total",
        "Cumulative bytes mimalloc attempted to purge back to the OS.",
        "counter",
        non_neg(stats.purged),
    );
    write_sample(
        buf,
        "mimalloc_purge_calls_total",
        "Cumulative OS purge attempts made by mimalloc.",
        "counter",
        non_neg(stats.purge_calls),
    );
    write_sample(
        buf,
        "mimalloc_mmap_calls_total",
        "Cumulative OS mmap calls made by mimalloc.",
        "counter",
        non_neg(stats.mmap_calls),
    );

    write_sample(
        buf,
        "mimalloc_pages",
        "Current active mimalloc pages.",
        "gauge",
        non_neg(stats.pages.current),
    );
    write_sample(
        buf,
        "mimalloc_pages_abandoned",
        "Current abandoned mimalloc pages.",
        "gauge",
        non_neg(stats.pages_abandoned.current),
    );
    write_sample(
        buf,
        "mimalloc_pages_os_allocated",
        "Current mimalloc pages allocated directly from the OS outside arenas.",
        "gauge",
        non_neg(stats.pages_os_allocated.current),
    );

    encode_bin_metrics(stats, buf);
}

fn encode_bin_metrics(stats: &Stats, buf: &mut String) {
    let bins = rollup_bins(stats);

    let _ = writeln!(
        buf,
        "# HELP mimalloc_bin_allocated_bytes Current block bytes allocated by coarse mimalloc size class.\n\
         # TYPE mimalloc_bin_allocated_bytes gauge"
    );
    for (size_class, bytes) in SIZE_CLASSES.iter().zip(bins.live_bytes) {
        let _ = writeln!(
            buf,
            "mimalloc_bin_allocated_bytes{{size_class=\"{size_class}\"}} {bytes}"
        );
    }

    let _ = writeln!(
        buf,
        "# HELP mimalloc_allocation_size_bytes Cumulative distribution of mimalloc allocation block sizes in bytes.\n\
         # TYPE mimalloc_allocation_size_bytes histogram"
    );
    for (bound, count) in HISTOGRAM_BOUNDS.iter().zip(bins.cumulative_counts) {
        let _ = writeln!(
            buf,
            "mimalloc_allocation_size_bytes_bucket{{le=\"{bound}\"}} {count}"
        );
    }
    let _ = writeln!(
        buf,
        "mimalloc_allocation_size_bytes_bucket{{le=\"+Inf\"}} {}\n\
         mimalloc_allocation_size_bytes_sum {}\n\
         mimalloc_allocation_size_bytes_count {}",
        bins.total_count,
        non_neg(stats.allocated.total),
        bins.total_count
    );
}

fn write_sample(buf: &mut String, name: &str, help: &str, kind: &str, value: u64) {
    let _ = writeln!(
        buf,
        "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
    );
}

fn non_neg(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

struct BinRollup {
    /// Non-cumulative current live block bytes per coarse size class (`SIZE_CLASSES`).
    live_bytes: [u64; 6],
    /// Cumulative allocation counts for the 5 finite `HISTOGRAM_BOUNDS`.
    cumulative_counts: [u64; 5],
    /// Total allocation count across all size classes (`+Inf` bucket and `_count`).
    total_count: u64,
}

/// Folds mimalloc's size bins into 6 coarse buckets.
///
/// In mimalloc's `stats_json()`, normal bins (`page_size > 0`) report block counts, so bytes are
/// `count * block_size`. The singleton/huge bin (`page_size == 0`) also reports block counts,
/// while actual huge-allocation bytes live in top-level `malloc_huge`.
fn rollup_bins(stats: &Stats) -> BinRollup {
    // Accumulate signed bytes per coarse class before clamping once per class so a transiently
    // negative fine bin from cross-thread frees offsets a positive sibling in the same class.
    let mut live_bytes = [0i64; 6];
    let mut alloc_counts = [0u64; 6];

    for bin in &stats.malloc_bins {
        let count = non_neg(bin.total);
        if bin.page_size == 0 {
            alloc_counts[5] = alloc_counts[5].saturating_add(count);
            continue;
        }
        let idx = HISTOGRAM_BOUNDS.partition_point(|&bound| bound < bin.block_size);
        let block_size = i64::try_from(bin.block_size).unwrap_or(i64::MAX);
        live_bytes[idx] = live_bytes[idx].saturating_add(bin.current.saturating_mul(block_size));
        alloc_counts[idx] = alloc_counts[idx].saturating_add(count);
    }

    live_bytes[5] = live_bytes[5].saturating_add(stats.malloc_huge.current);

    let mut cumulative = 0u64;
    let mut cumulative_counts = [0u64; 5];
    for (dst, &count) in cumulative_counts.iter_mut().zip(&alloc_counts[..5]) {
        cumulative = cumulative.saturating_add(count);
        *dst = cumulative;
    }
    let total_count = cumulative.saturating_add(alloc_counts[5]);

    BinRollup {
        live_bytes: live_bytes.map(non_neg),
        cumulative_counts,
        total_count,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        alloc::{GlobalAlloc, Layout},
        hint::black_box,
        ptr::NonNull,
    };

    use super::{
        BinStat, EXPECTED_STAT_VERSION, HISTOGRAM_BOUNDS, ProcessStats, SIZE_CLASSES, StatCount,
        Stats, encode_stats, non_neg, rollup_bins,
    };

    struct MiAllocBuf {
        ptr: NonNull<u8>,
        layout: Layout,
    }

    impl MiAllocBuf {
        fn new(size: usize, fill: u8) -> Self {
            let layout = Layout::from_size_align(size, 8).unwrap();
            #[expect(
                unsafe_code,
                reason = "allocates directly via MiMalloc in library tests where global allocator is system"
            )]
            let ptr = unsafe {
                let raw = ::mimalloc::MiMalloc.alloc(layout);
                let ptr = NonNull::new(raw).expect("mimalloc allocation failed");
                ptr.as_ptr().write_bytes(fill, size);
                ptr
            };
            Self { ptr, layout }
        }
    }

    impl Drop for MiAllocBuf {
        fn drop(&mut self) {
            #[expect(
                unsafe_code,
                reason = "frees buffer allocated with MiMalloc::alloc using the same layout"
            )]
            unsafe {
                ::mimalloc::MiMalloc.dealloc(self.ptr.as_ptr(), self.layout);
            }
        }
    }

    #[test]
    fn live_stats_json_invariants_and_encoding() {
        // Hold a small allocation and a >80 KiB singleton allocation (128 KiB) directly in
        // mimalloc and flush thread-local stats so `stats_json()` reflects both.
        let small = black_box(MiAllocBuf::new(64, 1));
        let huge = black_box(MiAllocBuf::new(128 * 1024, 2));
        ::mimalloc::collect(false);

        let raw = ::mimalloc::stats_json().expect("mimalloc::stats_json should return JSON");
        let stats: Stats = serde_json::from_str(&raw).expect("mimalloc stats JSON should parse");
        assert_eq!(
            stats.stat_version, EXPECTED_STAT_VERSION,
            "unexpected mimalloc MI_STAT_VERSION; review Stats fields for schema changes"
        );

        // Pin the final finite histogram bound to the compiled allocator's actual max regular bin
        // so enabling `MI_ENABLE_LARGE_PAGES` or changing bin limits fails this test immediately.
        let max_regular_block = stats
            .malloc_bins
            .iter()
            .filter(|b| b.page_size > 0)
            .map(|b| b.block_size)
            .max();
        assert_eq!(max_regular_block, HISTOGRAM_BOUNDS.last().copied());
        assert!(stats.process.rss_current > 0);
        assert!(stats.committed.current > 0);
        assert!(stats.malloc_huge.current >= 128 * 1024);

        // Cross-component C unit invariants: fail immediately if mimalloc changes whether
        // `malloc_bins` counts blocks vs. bytes or how `malloc_huge` / `allocated` / `malloc_count`
        // relate.
        let rollup = rollup_bins(&stats);
        assert_eq!(
            rollup.live_bytes.iter().sum::<u64>(),
            non_neg(stats.allocated.current),
            "sum of rolled-up bin live bytes should equal allocated.current"
        );
        let regular_total_bytes: u64 = stats
            .malloc_bins
            .iter()
            .filter(|b| b.page_size > 0)
            .map(|b| non_neg(b.total).saturating_mul(b.block_size))
            .sum();
        assert_eq!(
            regular_total_bytes + non_neg(stats.malloc_huge.total),
            non_neg(stats.allocated.total),
            "sum of bin total block bytes + malloc_huge.total should equal allocated.total"
        );
        assert_eq!(
            rollup.total_count,
            non_neg(stats.malloc_count),
            "sum of all bin totals should equal malloc_count"
        );
        assert!(
            rollup.live_bytes[5] >= 128 * 1024,
            "128 KiB allocation should land in the >80KiB size class"
        );
        assert!(
            rollup.cumulative_counts.windows(2).all(|w| w[0] <= w[1]),
            "histogram bucket counts must be monotonically non-decreasing: {:?}",
            rollup.cumulative_counts
        );
        assert!(
            rollup.cumulative_counts[4] < rollup.total_count,
            "128 KiB huge allocation should increment +Inf without incrementing le=81920"
        );

        let mut out = String::new();
        encode_stats(&stats, &mut out);
        for (size_class, bytes) in SIZE_CLASSES.iter().zip(rollup.live_bytes) {
            let line =
                format!("mimalloc_bin_allocated_bytes{{size_class=\"{size_class}\"}} {bytes}\n");
            assert!(out.contains(&line), "missing `{line}` in:\n{out}");
        }
        for (bound, count) in HISTOGRAM_BOUNDS.iter().zip(rollup.cumulative_counts) {
            let line = format!("mimalloc_allocation_size_bytes_bucket{{le=\"{bound}\"}} {count}\n");
            assert!(out.contains(&line), "missing `{line}` in:\n{out}");
        }
        assert!(out.contains(&format!(
            "mimalloc_allocation_size_bytes_bucket{{le=\"+Inf\"}} {}\n\
             mimalloc_allocation_size_bytes_sum {}\n\
             mimalloc_allocation_size_bytes_count {}\n",
            non_neg(stats.malloc_count),
            non_neg(stats.allocated.total),
            non_neg(stats.malloc_count),
        )));

        drop((small, huge));
    }

    #[test]
    fn rollup_offsets_negative_fine_bins_within_same_coarse_class() {
        let stats = Stats {
            stat_version: EXPECTED_STAT_VERSION,
            process: ProcessStats { rss_current: 4096 },
            allocated: StatCount {
                total: 1000,
                current: 24,
            },
            committed: StatCount {
                total: 4096,
                current: 4096,
            },
            reserved: StatCount {
                total: 4096,
                current: 4096,
            },
            pages: StatCount {
                total: 1,
                current: 1,
            },
            pages_abandoned: StatCount {
                total: 0,
                current: 0,
            },
            pages_os_allocated: StatCount {
                total: 0,
                current: 0,
            },
            malloc_huge: StatCount {
                total: 0,
                current: -128,
            },
            malloc_count: 5,
            purged: 0,
            mmap_calls: 1,
            purge_calls: 0,
            malloc_bins: vec![
                BinStat {
                    total: 2,
                    current: -1,
                    block_size: 16,
                    page_size: 65_536,
                },
                BinStat {
                    total: 3,
                    current: 1,
                    block_size: 40,
                    page_size: 65_536,
                },
            ],
        };

        let rollup = rollup_bins(&stats);
        assert_eq!(rollup.live_bytes, [24, 0, 0, 0, 0, 0]);
        assert_eq!(rollup.cumulative_counts, [5, 5, 5, 5, 5]);
        assert_eq!(rollup.total_count, 5);
    }
}
