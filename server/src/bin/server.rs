#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[tokio::main]
async fn main() -> eyre::Result<()> {
    tracing_subscriber::fmt::init();
    cachey::server::run([]).await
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
            let malloc_ptr = malloc(128);
            assert!(!malloc_ptr.is_null());
            assert!(mimalloc::sys::mi_any_heap_contains(malloc_ptr));
            free(malloc_ptr);

            let calloc_ptr = calloc(8, 32);
            assert!(!calloc_ptr.is_null());
            assert!(mimalloc::sys::mi_any_heap_contains(calloc_ptr));
            free(calloc_ptr);

            let mut aligned_ptr: *mut c_void = std::ptr::null_mut();
            assert_eq!(posix_memalign(&raw mut aligned_ptr, 64, 256), 0);
            assert!(!aligned_ptr.is_null());
            assert!(mimalloc::sys::mi_any_heap_contains(aligned_ptr));
            free(aligned_ptr);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn mimalloc_disables_thp_by_default_on_linux() {
        let env_override =
            std::env::vars_os().any(|(key, _)| key.eq_ignore_ascii_case("MIMALLOC_ALLOW_THP"));
        if !env_override {
            assert_eq!(mimalloc::option_get(mimalloc::sys::mi_option_allow_thp), 0);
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
