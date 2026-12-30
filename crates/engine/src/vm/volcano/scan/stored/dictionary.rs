// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_model::{interface::catalog::dictionary::Dictionary, internal_error, value::rows::resolved_values};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::ValueType,
	},
};

use crate::vm::volcano::{query::QueryContext, scan::stored::StoredRows};

pub(crate) struct DictionaryRead {
	pub(crate) position: usize,
	pub(crate) index: u16,
	pub(crate) id: DictionaryId,
	pub(crate) dictionary: Option<Dictionary>,
	pub(crate) optional: bool,
	pub(crate) storage: ValueType,
}

impl StoredRows {
	pub(crate) fn decode_dictionaries(
		&mut self,
		rx: &mut Transaction<'_>,
		ctx: &QueryContext,
		rows: &[Row],
	) -> Result<Vec<Vec<Value>>, ValueError> {
		let mut decoded = Vec::with_capacity(self.dictionaries.len());
		for read in &mut self.dictionaries {
			let dictionary = match &read.dictionary {
				Some(dictionary) => dictionary.clone(),
				None => {
					let found = ctx.services.catalog.find_dictionary(rx, read.id)?.ok_or_else(
						|| {
							internal_error!(
								"dictionary {:?} of {} is not in the catalog",
								read.id,
								self.shapes.source
							)
						},
					)?;
					read.dictionary = Some(found.clone());
					found
				}
			};
			let slot = RowSlot::Base {
				base: 0,
				index: read.index,
			};
			let mut distinct: Vec<DictionaryEntryId> = Vec::new();
			let mut positions: HashMap<u128, usize> = HashMap::new();
			let picks: Vec<Option<usize>> = rows
				.iter()
				.map(|row| {
					row.dictionary_id(slot).map(|id| {
						*positions.entry(id.to_u128()).or_insert_with(|| {
							distinct.push(id);
							distinct.len() - 1
						})
					})
				})
				.collect();
			let found = match distinct.is_empty() {
				true => Vec::new(),
				false => rx.get_from_dictionary(&dictionary, &distinct)?,
			};
			decoded.push(resolved_values(&dictionary, &distinct, picks, found)?);
		}
		Ok(decoded)
	}
}
