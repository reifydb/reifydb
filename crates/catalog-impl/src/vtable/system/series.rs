// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_model::interface::catalog::{
	series::{SeriesKey, TimestampPrecision},
	vtable::VTable,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemSeries {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
}

impl Default for SystemSeries {
	fn default() -> Self {
		Self::new()
	}
}

impl SystemSeries {
	pub fn new() -> Self {
		Self {
			vtable: SystemCatalog::get_system_series_table().clone(),
			exhausted: false,
		}
	}
}

impl BaseVTable for SystemSeries {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let all_series = CatalogStore::list_series(txn)?;

		let rows = all_series
			.into_iter()
			.map(|s| {
				let key_kind = match &s.key {
					SeriesKey::DateTime {
						precision,
						..
					} => match precision {
						TimestampPrecision::Second => "datetime(second)",
						TimestampPrecision::Millisecond => "datetime(millisecond)",
						TimestampPrecision::Microsecond => "datetime(microsecond)",
						TimestampPrecision::Nanosecond => "datetime(nanosecond)",
					},
					SeriesKey::Integer {
						..
					} => "integer",
				};
				vec![
					Value::uint64(s.id.number()),
					Value::uint64(s.namespace.0),
					Value::utf8(s.name.as_str()),
					s.tag.map(|t| Value::Uint64(t.0)).unwrap_or(Value::none_of(ValueType::Uint64)),
					Value::utf8(s.key.column()),
					Value::utf8(key_kind),
					Value::utf8(s.time.domain().as_str()),
					s.time.ts().map_or(Value::none(), Value::utf8),
					Value::utf8(s.id.durability().as_str()),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&[
				"id",
				"namespace_id",
				"name",
				"tag_id",
				"key_column",
				"key_kind",
				"time_domain",
				"time_column",
				"durability",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
