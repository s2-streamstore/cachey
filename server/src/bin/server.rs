#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> eyre::Result<()> {
    #[cfg(feature = "mimalloc")]
    cachey::server::configure_mimalloc_defaults();

    tracing_subscriber::fmt::init();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(cachey::server::run([]))
}

#[cfg(all(test, feature = "mimalloc"))]
mod tests {
    #[cfg(target_os = "linux")]
    #[test]
    fn mimalloc_overrides_c_malloc_on_linux() {
        use std::ffi::{c_int, c_void};

        #[expect(
            unsafe_code,
            reason = "verifies mimalloc's Linux override intercepts libc allocator symbols"
        )]
        unsafe extern "C" {
            fn malloc(size: usize) -> *mut c_void;
            fn calloc(nmemb: usize, size: usize) -> *mut c_void;
            fn posix_memalign(memptr: *mut *mut c_void, alignment: usize, size: usize) -> c_int;
            fn free(ptr: *mut c_void);
        }

        #[expect(
            unsafe_code,
            reason = "allocates and frees small test blocks to verify mimalloc owns them"
        )]
        unsafe {
            let p = malloc(128);
            assert!(!p.is_null());
            assert!(mimalloc::sys::mi_any_heap_contains(p));
            free(p);

            let q = calloc(8, 32);
            assert!(!q.is_null());
            assert!(mimalloc::sys::mi_any_heap_contains(q));
            free(q);

            let mut aligned: *mut c_void = std::ptr::null_mut();
            assert_eq!(posix_memalign(&raw mut aligned, 64, 256), 0);
            assert!(!aligned.is_null());
            assert!(mimalloc::sys::mi_any_heap_contains(aligned));
            free(aligned);
        }
    }

    #[test]
    fn global_allocator_reports_live_stats() {
        let small = std::hint::black_box(vec![1u8; 64]);
        let huge = std::hint::black_box(vec![2u8; 128 * 1024]);
        mimalloc::collect(false);

        let raw = mimalloc::stats_json().expect("mimalloc::stats_json should return JSON");
        assert!(raw.contains("\"stat_version\": 7"), "{raw}");

        let mut prom = String::new();
        cachey::metrics::encode_mimalloc(&mut prom);
        assert!(prom.contains("mimalloc_allocated_bytes "), "{prom}");
        assert!(
            prom.contains("mimalloc_bin_allocated_bytes{size_class=\">80KiB\"} "),
            "{prom}"
        );

        drop((small, huge));
    }
}
