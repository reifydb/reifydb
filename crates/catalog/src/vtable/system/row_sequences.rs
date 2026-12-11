// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, ops::Bound, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::pod::EncodedPodRow};
use reifydb_core::{
	interface::{
		catalog::{storage::StorageId, vtable::VTable},
		store::SingleVersionRange,
	},
	key::row::meta::RowSequenceKey,
	return_internal_error,
	value::{batch::batch, column::builder::ColumnBuilder},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{
	catalog::Catalog,
	store::sequence::generator::u64,
	system::SystemCatalog,
	vtable::{BaseVTable, Batch, VTableContext},
};

pub struct SystemRowSequences {
	pub(crate) vtable: Arc<VTable>,
	pub(crate) catalog: Catalog,
	exhausted: bool,
}

impl SystemRowSequences {
	pub fn new(catalog: Catalog) -> Self {
		Self {
			vtable: SystemCatalog::get_system_row_sequences_table().clone(),
			catalog,
			exhausted: false,
		}
	}
}

#[derive(Default)]
struct RowSequenceState {
	persisted: Option<u64>,
	block: Option<(u64, u64)>,
}

fn persisted_row_sequences(
	txn: &mut Transaction<'_>,
	states: &mut BTreeMap<StorageId, RowSequenceState>,
) -> Result<(), ValueError> {
	let store = txn.single().read_store();
	let ctx = txn.context();
	let scan = RowSequenceKey::full_scan().encode();
	let mut next = Some(scan.clone());
	while let Some(range) = next {
		let page = SingleVersionRange::range_batch(&store, ctx, range, 1024)?;
		next = match (page.has_more, page.items.last()) {
			(true, Some(last)) => {
				Some(EncodedKeyRange::new(Bound::Excluded(last.key.clone()), scan.end.clone()))
			}
			_ => None,
		};
		for item in &page.items {
			let Some(key) = RowSequenceKey::decode(&item.key) else {
				return_internal_error!(
					"a row sequence scan yielded a key that is not a RowSequenceKey"
				);
			};
			states.entry(key.storage).or_default().persisted =
				Some(u64::decode(EncodedPodRow::view(&item.bytes))?);
		}
	}
	Ok(())
}

fn kind(storage: StorageId) -> &'static str {
	match storage {
		StorageId::Table(_) => "table",
		StorageId::View(_) => "view",
		StorageId::RingBuffer(_) => "ringbuffer",
		StorageId::Series(_) => "series",
		StorageId::Queue(_) => "queue",
	}
}

fn optional(value: Option<u64>) -> Value {
	match value {
		Some(value) => Value::Uint64(value),
		None => Value::none_of(ValueType::Uint64),
	}
}

impl BaseVTable for SystemRowSequences {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let mut states = BTreeMap::new();
		persisted_row_sequences(txn, &mut states)?;
		for (storage, block) in self.catalog.cache.row_sequences().snapshot() {
			states.entry(storage).or_insert_with(RowSequenceState::default).block = block;
		}

		let mut ids = ColumnBuilder::with_capacity(ValueType::Uint64, states.len());
		let mut kinds = ColumnBuilder::with_capacity(ValueType::Utf8, states.len());
		let mut persisted = ColumnBuilder::with_capacity(ValueType::Uint64, states.len());
		let mut nexts = ColumnBuilder::with_capacity(ValueType::Uint64, states.len());
		let mut ends = ColumnBuilder::with_capacity(ValueType::Uint64, states.len());

		for (storage, state) in states {
			ids.push(storage.as_u64());
			kinds.push(kind(storage));
			persisted.push_value(optional(state.persisted));
			nexts.push_value(optional(state.block.map(|(next, _)| next)));
			ends.push_value(optional(state.block.map(|(_, end)| end)));
		}

		let columns = vec![
			ids.finish("id"),
			kinds.finish("kind"),
			persisted.finish("persisted"),
			nexts.finish("next"),
			ends.finish("end"),
		];

		self.exhausted = true;
		Ok(Some(Batch {
			batch: batch(columns)?,
		}))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
