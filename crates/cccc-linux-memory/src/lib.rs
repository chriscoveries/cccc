#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![deny(unsafe_code)]

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[allow(unsafe_code)]
mod sys {
    unsafe extern "C" {
        fn malloc_trim(pad: usize) -> std::ffi::c_int;
    }

    /// Ask glibc to return unused pages, reporting whether it released memory.
    /// This does not guarantee a particular change in process RSS.
    pub fn trim_unused_pages() -> bool {
        // SAFETY: glibc's malloc_trim takes only an integer, not caller-owned
        // memory. It locks each arena and is safe in ordinary threads. This
        // function must not be used from an asynchronous signal handler.
        unsafe { malloc_trim(0) != 0 }
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
pub use sys::trim_unused_pages;

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
mod tests {
    #[test]
    fn trimming_preserves_live_allocations() {
        let held = vec![37_u8; 64 * 1024];
        let _released = super::trim_unused_pages();
        assert!(held.iter().all(|byte| *byte == 37));
    }
}

/// Count bytes requested by Rust in the isolated benchmark process.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[allow(unsafe_code)]
pub mod meter {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicU64, Ordering};

    static REQUESTED: AtomicU64 = AtomicU64::new(0);
    pub struct Meter;
    pub fn requested() -> u64 {
        REQUESTED.load(Ordering::Relaxed)
    }

    // SAFETY: every operation forwards the original pointer and layout to
    // System unchanged. The counter needs no memory allocation of its own.
    unsafe impl GlobalAlloc for Meter {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            REQUESTED.fetch_add(layout.size() as u64, Ordering::Relaxed);
            unsafe { System.alloc(layout) }
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            REQUESTED.fetch_add(layout.size() as u64, Ordering::Relaxed);
            unsafe { System.alloc_zeroed(layout) }
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            REQUESTED.fetch_add(size as u64, Ordering::Relaxed);
            unsafe { System.realloc(ptr, layout, size) }
        }
    }
}
