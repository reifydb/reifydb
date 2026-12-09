// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod column;
pub(crate) mod forget;
pub(crate) mod kept;
pub mod operator;
pub(crate) mod published;
pub(crate) mod rows;
pub mod state;
pub mod store;
pub mod strategy;

use reifydb_codec::row::view::Row;
use reifydb_core::interface::change::Diff;
use reifydb_value::value::row_number::RowNumber;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Identity<'a> {
	Mint,
	Existing,
	Consume,
	Carried(&'a [(RowNumber, bool)]),
}

pub(crate) struct Emitted {
	pub(crate) fresh: Vec<Row>,
	pub(crate) existing: Vec<Row>,
}

impl Emitted {
	pub(crate) fn empty() -> Self {
		Self {
			fresh: Vec::new(),
			existing: Vec::new(),
		}
	}

	pub(crate) fn is_empty(&self) -> bool {
		self.fresh.is_empty() && self.existing.is_empty()
	}

	pub(crate) fn published(self) -> Vec<Diff> {
		let mut out = Vec::new();
		if !self.fresh.is_empty() {
			out.push(Diff::insert(self.fresh));
		}
		if !self.existing.is_empty() {
			out.push(Diff::update(self.existing.clone(), self.existing));
		}
		out
	}

	pub(crate) fn withdrawn(self) -> Option<Diff> {
		(!self.existing.is_empty()).then(|| Diff::remove(self.existing))
	}
}
