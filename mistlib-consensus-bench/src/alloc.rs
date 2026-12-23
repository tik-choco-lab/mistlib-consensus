//! Counts live heap bytes per thread, so that dropping an engine tells how
//! much memory it held.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static LIVE: Cell<i64> = const { Cell::new(0) };
}

pub struct CountingAlloc;

fn add(bytes: i64) {
    // The thread-local is gone while a thread shuts down; nothing to count then.
    let _ = LIVE.try_with(|live| live.set(live.get() + bytes));
}

// SAFETY: every call is forwarded unchanged to `System`.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        add(layout.size() as i64);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        add(-(layout.size() as i64));
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        add(new_size as i64 - layout.size() as i64);
        System.realloc(ptr, layout, new_size)
    }
}

/// Drops `value` and returns the heap bytes that freed. Zero unless the binary
/// installs [`CountingAlloc`].
pub fn heap_bytes_of<T>(value: T) -> u64 {
    let before = LIVE.with(Cell::get);
    drop(value);
    (before - LIVE.with(Cell::get)).max(0) as u64
}
