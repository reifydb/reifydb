// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeSet;

use reifydb_model::interface::{catalog::object::ObjectId, change::Diff};

use crate::transaction::Transaction;

impl<'a> Transaction<'a> {
	pub fn has_unprocessed_flow_changes(&self) -> bool {
		match self {
			Transaction::Command(txn) => txn.accumulator.has_touched(),
			Transaction::Admin(txn) => txn.accumulator.has_touched(),
			Transaction::Test(t) => t.inner.accumulator.has_touched(),
			Transaction::Query(_) => false,
		}
	}

	pub fn has_pending_catalog_changes(&self) -> bool {
		match self {
			Transaction::Admin(txn) => txn.changes.has_catalog_changes(),
			Transaction::Test(t) => t.inner.changes.has_catalog_changes(),
			Transaction::Command(_) => false,
			Transaction::Query(_) => false,
		}
	}

	pub fn unprocessed_flow_change_objects(&self) -> Vec<ObjectId> {
		match self {
			Transaction::Command(txn) => txn.accumulator.pending_objects(),
			Transaction::Admin(txn) => txn.accumulator.pending_objects(),
			Transaction::Test(t) => t.inner.accumulator.pending_objects(),
			Transaction::Query(_) => Vec::new(),
		}
	}

	pub fn flow_diff_need_loaded(&self) -> bool {
		match self {
			Transaction::Command(txn) => txn.accumulator.need_loaded(),
			Transaction::Admin(txn) => txn.accumulator.need_loaded(),
			Transaction::Query(_) => true,
			Transaction::Test(t) => t.inner.accumulator.need_loaded(),
		}
	}

	pub fn set_flow_diff_need(&mut self, objects: BTreeSet<ObjectId>) {
		match self {
			Transaction::Command(txn) => txn.accumulator.set_needed_objects(objects),
			Transaction::Admin(txn) => txn.accumulator.set_needed_objects(objects),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
			Transaction::Test(t) => t.inner.accumulator.set_needed_objects(objects),
		}
	}

	pub fn flow_cursor(&self) -> usize {
		match self {
			Transaction::Command(txn) => txn.accumulator.cursor(),
			Transaction::Admin(txn) => txn.accumulator.cursor(),
			Transaction::Query(_) => 0,
			Transaction::Test(t) => t.inner.accumulator.cursor(),
		}
	}

	pub fn set_flow_cursor(&mut self, at: usize) {
		match self {
			Transaction::Command(txn) => txn.accumulator.set_cursor(at),
			Transaction::Admin(txn) => txn.accumulator.set_cursor(at),
			Transaction::Query(_) => panic!("Write operations not supported on Query transaction"),
			Transaction::Test(t) => t.inner.accumulator.set_cursor(at),
		}
	}

	pub fn flow_entries_from(&self, at: usize) -> &[(ObjectId, Diff)] {
		match self {
			Transaction::Command(txn) => txn.accumulator.entries_from(at),
			Transaction::Admin(txn) => txn.accumulator.entries_from(at),
			Transaction::Query(_) => &[],
			Transaction::Test(t) => t.inner.accumulator.entries_from(at),
		}
	}
}
