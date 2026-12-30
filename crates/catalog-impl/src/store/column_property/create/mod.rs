// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_model::{
	interface::catalog::{
		id::column::ColumnId,
		property::{ColumnProperty, ColumnPropertyKind},
	},
	key::catalog::object::ColumnPropertyKey,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::{column_property::shape::column_property, sequence::system::SystemSequence},
};

impl CatalogStore {
	pub(crate) fn create_column_property(
		txn: &mut AdminTransaction,
		column: ColumnId,
		property: ColumnPropertyKind,
	) -> Result<ColumnProperty, ValueError> {
		let (property_kind, _value_kind) = property.to_u8();
		for existing in Self::list_column_properties(&mut Transaction::Admin(&mut *txn), column)? {
			let (existing_kind, _) = existing.property.to_u8();
			if existing_kind == property_kind {
				let column = Self::get_column(&mut Transaction::Admin(&mut *txn), column)?;

				return Err(CatalogError::ColumnPropertyAlreadyExists {
					policy: property.to_string(),
					column: column.name,
				}
				.into());
			}
		}

		let id = SystemSequence::next_column_property_id(txn)?;

		let mut row = column_property::allocate();
		column_property::set_id(&mut row, u64::from(id));
		column_property::set_column(&mut row, u64::from(column));

		{
			let (kind, value) = property.to_u8();
			column_property::set_policy(&mut row, kind);
			column_property::set_value(&mut row, value);
		}

		txn.set(vec![(ColumnPropertyKey::new(column, id).into(), row.freeze().into())])?;

		Ok(ColumnProperty {
			id,
			column,
			property,
		})
	}
}

#[cfg(test)]
pub mod tests;
