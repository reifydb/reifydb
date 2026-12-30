// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use postcard::from_bytes;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::interface::store::SingleVersionRange;
use reifydb_model::{
	interface::{catalog::dictionary::Dictionary, resolved::buffer::ResolvedDictionary},
	internal_error,
	key::{any::TaggedKey, bound::TaggedKeyBoundRange, catalog::dictionary::DictionaryEntryIndexKey},
};
use reifydb_rql_evaluate::tree::row::overlay_row;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::DictionaryEntryId,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

pub struct DictionaryScanNode {
	dictionary: ResolvedDictionary,
	context: Arc<QueryContext>,
	layout: RowLayout,
	ready: VecDeque<Row>,
	last_key: Option<TaggedKey>,
	exhausted: bool,
}

impl DictionaryScanNode {
	pub fn new(dictionary: ResolvedDictionary, context: Arc<QueryContext>) -> Result<Self, ValueError> {
		let def = dictionary.def();
		let layout = RowLayout::overlay([
			("id".to_string(), FieldType::from(def.id_type.clone())),
			("value".to_string(), FieldType::from(def.value_type.clone())),
		])?;

		Ok(Self {
			dictionary,
			context,
			layout,
			ready: VecDeque::new(),
			last_key: None,
			exhausted: false,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::dictionary::drain")]
	fn drain_batch<'a>(
		rx: &mut Transaction<'a>,
		range: TaggedKeyBoundRange,
		batch_size: u64,
		dict_def: &Dictionary,
	) -> Result<(Vec<DictionaryEntryId>, Vec<Value>, Option<TaggedKey>), ValueError> {
		let mut ids: Vec<DictionaryEntryId> = Vec::new();
		let mut values: Vec<Value> = Vec::new();
		let mut new_last_key = None;

		let single = rx.single();
		let store = single.read_store();
		let batch = SingleVersionRange::range_batch(&store, rx.context(), range.encode(), batch_size)?;

		for entry in batch.items {
			let Some(key) = DictionaryEntryIndexKey::decode(&entry.key) else {
				panic!(
					"dictionary {} holds an entry index key that does not decode: {:?}",
					dict_def.id, entry.key
				);
			};

			let entry_id = DictionaryEntryId::from_u128(key.id, dict_def.id_type.clone())?;
			new_last_key = Some(TaggedKey::from(key));

			let value: Value = from_bytes(&entry.bytes)
				.map_err(|e| internal_error!("Failed to deserialize dictionary value: {}", e))?;

			ids.push(entry_id);
			values.push(value);
		}

		Ok((ids, values, new_last_key))
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::dictionary::fetch")]
	fn fetch<'a>(&mut self, rx: &mut Transaction<'a>) -> Result<(), ValueError> {
		let dict_def = self.dictionary.def();
		let range = self.next_range();
		let (ids, values, new_last_key) = Self::drain_batch(rx, range, self.context.batch_size, dict_def)?;
		if ids.is_empty() {
			return self.finish();
		}
		self.last_key = new_last_key;
		let ready = overlay_rows(ids, values, &dict_def.id_type)?;
		self.ready = ready;
		Ok(())
	}

	fn next_range(&self) -> TaggedKeyBoundRange {
		DictionaryEntryIndexKey::full_scan(self.dictionary.def().id).resume_after(self.last_key.as_ref())
	}

	fn finish(&mut self) -> Result<(), ValueError> {
		self.exhausted = true;
		Ok(())
	}

	fn needs_batch(&self) -> bool {
		self.ready.is_empty() && !self.exhausted
	}
}

fn overlay_rows(
	ids: Vec<DictionaryEntryId>,
	values: Vec<Value>,
	id_type: &ValueType,
) -> Result<VecDeque<Row>, ValueError> {
	let count = ids.len();
	let mut ready = VecDeque::with_capacity(count);
	let ids = ids.into_iter();
	for (id, value) in ids.zip(values) {
		add_entry(&mut ready, id, value, id_type)?;
	}
	Ok(ready)
}

fn add_entry(
	ready: &mut VecDeque<Row>,
	id: DictionaryEntryId,
	value: Value,
	id_type: &ValueType,
) -> Result<(), ValueError> {
	let id = typed_value(id, id_type)?;
	push_entry(ready, id, value);
	Ok(())
}

fn push_entry(ready: &mut VecDeque<Row>, id: Value, value: Value) {
	ready.push_back(overlay_row([id, value]));
}

impl QueryNode for DictionaryScanNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(name = "volcano::scan::dictionary::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		while self.needs_batch() {
			self.fetch(rx)?;
		}
		let row = self.ready.pop_front();
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("DictionaryScanNode", self.dictionary.fully_qualified_name())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

fn typed_value(id: DictionaryEntryId, id_type: &ValueType) -> Result<Value, ValueError> {
	let raw = id.to_u128();
	Ok(match id_type {
		ValueType::Uint8 => Value::Uint8(raw as u8),
		ValueType::Uint16 => Value::Uint16(raw as u16),
		ValueType::Uint32 => Value::Uint32(raw as u32),
		ValueType::Uint64 => Value::Uint64(raw as u64),
		ValueType::Uint128 => Value::Uint128(raw),
		_ => return Err(internal_error!("Invalid dictionary id_type: {:?}", id_type)),
	})
}
