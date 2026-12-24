// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice;

use reifydb_model::{
	interface::catalog::{
		partition::{PartitionColumn, PartitionMode},
		table::Table,
	},
	internal_error,
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, interned::TypeRef},
	},
};

use crate::{transaction::operation::dictionary::DictionaryOperations, vm::services::Services};

pub(crate) struct BoundPartition<'a> {
	pub(crate) services: &'a Services,
	pub(crate) table: &'a Table,
	pub(crate) values: &'a [(String, String)],
}

impl BoundPartition<'_> {
	pub(crate) fn resolve_column(
		&self,
		transaction: &mut AdminTransaction,
		declared: &PartitionColumn,
	) -> Result<Option<Value>, ValueError> {
		let name = declared.name.as_str();
		let Some((_, text)) = self.values.iter().find(|(bound, _)| bound == name) else {
			return Err(internal_error!("DROP PARTITION must bind partition column {}", name));
		};
		let column = self.table.columns.iter().find(|column| column.name == name);
		let is_utf8 = column.map(|column| column.constraint.get_type()) == Some(ValueType::Utf8);
		if !is_utf8 {
			return Err(internal_error!(
				"DROP PARTITION currently supports only Utf8 partition columns (column {})",
				name
			));
		}
		let value = Value::Utf8(text.clone());
		let keyed_by_id = declared.mode == PartitionMode::Stored;
		let Some(dictionary_id) = column.and_then(|column| column.dictionary_id).filter(|_| keyed_by_id) else {
			return Ok(Some(value));
		};
		let dictionary = self
			.services
			.catalog
			.find_dictionary(&mut Transaction::Admin(transaction), dictionary_id)?
			.ok_or_else(|| {
				internal_error!("Dictionary {:?} not found for column {}", dictionary_id, name)
			})?;
		let entry = transaction.find_in_dictionary(&dictionary, slice::from_ref(&value))?.remove(0);
		Ok(entry.map(|entry_id| entry_id.to_value(TypeRef::UTF8)))
	}
}
