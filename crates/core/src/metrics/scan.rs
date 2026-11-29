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
mod tests {
	use super::*;

	#[test]
	fn since_reports_only_what_the_caller_bracketed() {
		// The counter is process-lifetime and shared by every scan on this thread, so a call site
		// can only attribute the delta across its own execution. Reading the absolute value would
		// bill each site for every scan that ran before it.
		record_stored_rows_read(100);
		record_dead_entries(90);
		let rows = StoredRowsRead::sample();
		let dead = DeadEntries::sample();
		record_stored_rows_read(7);
		record_dead_entries(3);

		assert_eq!(rows.since(), 7, "rows read before the bracket must not be attributed to it");
		assert_eq!(dead.since(), 3);
	}

	#[test]
	fn a_bracket_with_no_scan_reports_nothing() {
		record_stored_rows_read(5);
		record_dead_entries(5);
		let rows = StoredRowsRead::sample();
		let dead = DeadEntries::sample();

		assert_eq!((rows.since(), dead.since()), (0, 0));
	}
}
