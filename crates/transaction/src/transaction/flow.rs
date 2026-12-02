// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_core::interface::{catalog::object::ObjectId, change::Diff};

use crate::transaction::Transaction;

impl<'a> Transaction<'a> {
	pub fn has_unprocessed_flow_changes(&self) -> bool {
		match self {
			Self::Command(txn) => txn.accumulator.has_touched(),
			Self::Admin(txn) => txn.accumulator.has_touched(),
			Self::Test(t) => t.inner.accumulator.has_touched(),
			Self::Query(_) => false,
		}
	}

	pub fn has_pending_catalog_changes(&self) -> bool {
		match self {
			Self::Admin(txn) => txn.changes.has_catalog_changes(),
			Self::Test(t) => t.inner.changes.has_catalog_changes(),
			Self::Command(_) => false,
			Self::Query(_) => false,
		}
	}

	pub fn unprocessed_flow_change_objects(&self) -> Vec<ObjectId> {
		match self {
			Self::Command(txn) => txn.accumulator.pending_objects(),
			Self::Admin(txn) => txn.accumulator.pending_objects(),
			Self::Test(t) => t.inner.accumulator.pending_objects(),
			Self::Query(_) => Vec::new(),
		}
	}

	pub fn flow_diff_need_loaded(&self) -> bool {
		match self {
			Self::Command(txn) => txn.accumulator.need_loaded(),
			Self::Admin(txn) => txn.accumulator.need_loaded(),
			Self::Query(_) => true,
			Self::Test(t) => t.inner.accumulator.need_loaded(),
		}
	}

	pub fn set_flow_diff_need(&mut self, objects: BTreeSet<ObjectId>) {
		match self {
			Self::Command(txn) => txn.accumulator.set_needed_objects(objects),
			Self::Admin(txn) => txn.accumulator.set_needed_objects(objects),
			Self::Query(_) => panic!("Write operations not supported on Query transaction"),
			Self::Test(t) => t.inner.accumulator.set_needed_objects(objects),
		}
	}

	pub fn flow_cursor(&self) -> usize {
		match self {
			Self::Command(txn) => txn.accumulator.cursor(),
			Self::Admin(txn) => txn.accumulator.cursor(),
			Self::Query(_) => 0,
			Self::Test(t) => t.inner.accumulator.cursor(),
		}
	}

	pub fn set_flow_cursor(&mut self, at: usize) {
		match self {
			Self::Command(txn) => txn.accumulator.set_cursor(at),
			Self::Admin(txn) => txn.accumulator.set_cursor(at),
			Self::Query(_) => panic!("Write operations not supported on Query transaction"),
			Self::Test(t) => t.inner.accumulator.set_cursor(at),
		}
	}

	pub fn flow_entries_from(&self, at: usize) -> &[(ObjectId, Diff)] {
		match self {
			Self::Command(txn) => txn.accumulator.entries_from(at),
			Self::Admin(txn) => txn.accumulator.entries_from(at),
			Self::Query(_) => &[],
			Self::Test(t) => t.inner.accumulator.entries_from(at),
		}
	}
}
