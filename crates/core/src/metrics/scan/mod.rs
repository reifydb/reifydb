// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

thread_local! {
	static DEAD_ENTRIES: Cell<u64> = const { Cell::new(0) };
	static PAGE_REQUESTS: Cell<u64> = const { Cell::new(0) };
	static STORED_ROWS_READ: Cell<u64> = const { Cell::new(0) };
	static MEMORY_ROWS_READ: Cell<u64> = const { Cell::new(0) };
}

pub fn record_page_request() {
	PAGE_REQUESTS.with(|c| c.set(c.get().wrapping_add(1)));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageRequests(u64);

impl PageRequests {
	pub fn sample() -> Self {
		Self(PAGE_REQUESTS.with(|c| c.get()))
	}

	pub fn since(self) -> u64 {
		Self::sample().0.wrapping_sub(self.0)
	}
}

pub fn record_stored_rows_read(rows: u64) {
	STORED_ROWS_READ.with(|c| c.set(c.get().wrapping_add(rows)));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredRowsRead(u64);

impl StoredRowsRead {
	pub fn sample() -> Self {
		Self(STORED_ROWS_READ.with(|c| c.get()))
	}

	pub fn since(self) -> u64 {
		Self::sample().0.wrapping_sub(self.0)
	}
}

pub fn record_memory_rows_read(rows: u64) {
	MEMORY_ROWS_READ.with(|c| c.set(c.get().wrapping_add(rows)));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryRowsRead(u64);

impl MemoryRowsRead {
	pub fn sample() -> Self {
		Self(MEMORY_ROWS_READ.with(|c| c.get()))
	}

	pub fn since(self) -> u64 {
		Self::sample().0.wrapping_sub(self.0)
	}
}

pub fn record_dead_entries(entries: u64) {
	DEAD_ENTRIES.with(|c| c.set(c.get().wrapping_add(entries)));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadEntries(u64);

impl DeadEntries {
	pub fn sample() -> Self {
		Self(DEAD_ENTRIES.with(|c| c.get()))
	}

	pub fn since(self) -> u64 {
		Self::sample().0.wrapping_sub(self.0)
	}
}

#[cfg(test)]
mod tests;
