// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice;

use reifydb_catalog_api::error::CatalogError;
use reifydb_model::{
	interface::catalog::{
		partition::{PartitionColumn, PartitionMode},
		table::Table,
	},
	internal_error,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, scalar::ScalarType},
	},
};

use crate::{transaction::operation::dictionary::DictionaryOperations, vm::services::Services};

pub(crate) struct BoundPartition<'a> {
	pub(crate) services: &'a Services,
	pub(crate) namespace: &'a str,
	pub(crate) table: &'a Table,
	pub(crate) values: &'a [(Fragment, String)],
}

impl BoundPartition<'_> {
	pub(crate) fn refuse_other_columns(&self, target: &Fragment) -> Result<(), ValueError> {
		let declared = &self.table.partition_by;
		if declared.is_empty() {
			return Err(CatalogError::TableNotPartitioned {
				namespace: self.namespace.to_string(),
				table: self.table.name.clone(),
				fragment: target.clone(),
			}
			.into());
		}
		let mut missing: Vec<&str> = declared.iter().map(|column| column.name.as_str()).collect();
		for (bound, _) in self.values {
			let Some(index) = missing.iter().position(|name| *name == bound.text()) else {
				return Err(self.columns_mismatch(bound));
			};
			missing.remove(index);
		}
		match missing.is_empty() {
			true => Ok(()),
			false => Err(self.columns_mismatch(target)),
		}
	}

	fn columns_mismatch(&self, fragment: &Fragment) -> ValueError {
		CatalogError::PartitionColumnsMismatch {
			namespace: self.namespace.to_string(),
			table: self.table.name.clone(),
			columns: self.table.partition_by.iter().map(|column| column.name.clone()).collect(),
			fragment: fragment.clone(),
		}
		.into()
	}

	pub(crate) fn resolve_column(
		&self,
		transaction: &mut AdminTransaction,
		declared: &PartitionColumn,
	) -> Result<Option<Value>, ValueError> {
		let name = declared.name.as_str();
		let Some((bound, text)) = self.values.iter().find(|(bound, _)| bound.text() == name) else {
			return Err(internal_error!("DROP PARTITION must bind partition column {}", name));
		};
		let Some(column) = self.table.columns.iter().find(|column| column.name == name) else {
			return Err(internal_error!("partition column {} is not a column of its table", name));
		};
		let ty = column.constraint.get_type();
		if ty != ValueType::Utf8 {
			return Err(CatalogError::PartitionColumnTypeUnsupported {
				column: name.to_string(),
				ty,
				fragment: bound.clone(),
			}
			.into());
		}
		let value = Value::Utf8(text.clone());
		let keyed_by_id = declared.mode == PartitionMode::Stored;
		let Some(dictionary_id) = column.dictionary_id.filter(|_| keyed_by_id) else {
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
		Ok(entry.map(|entry_id| entry_id.to_value(ScalarType::Utf8)))
	}
}
