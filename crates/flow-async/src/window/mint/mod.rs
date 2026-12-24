// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{key::operator::state::group::GroupId, state::timer::StateStore};
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::window::meta::WindowMeta;

pub struct Mint<'a> {
	meta: &'a mut WindowMeta,
}

impl<'a> Mint<'a> {
	pub fn new(meta: &'a mut WindowMeta) -> Self {
		Self {
			meta,
		}
	}

	pub fn membership(
		&mut self,
		store: &mut dyn StateStore,
		group: GroupId,
		row_number: RowNumber,
	) -> Result<Vec<u64>, ValueError> {
		self.meta.lookup_row_index(store, group, row_number)
	}

	pub fn record_membership(
		&mut self,
		store: &mut dyn StateStore,
		group: GroupId,
		row_number: RowNumber,
		window_id: u64,
	) -> Result<(), ValueError> {
		self.meta.store_row_index(store, group, row_number, window_id)
	}

	pub fn withdraw_membership(
		&mut self,
		store: &mut dyn StateStore,
		group: GroupId,
		row_number: RowNumber,
		window_id: u64,
	) -> Result<(), ValueError> {
		self.meta.withdraw_row_index(store, group, row_number, window_id)
	}

	pub fn drop_membership(
		&mut self,
		store: &mut dyn StateStore,
		group: GroupId,
		row_number: RowNumber,
	) -> Result<(), ValueError> {
		self.meta.drop_row_index(store, group, row_number)
	}
}

#[cfg(test)]
mod tests;
