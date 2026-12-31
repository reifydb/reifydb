// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField, registered::RegisteredRowShape};
use reifydb_model::{
	interface::catalog::{
		change::CatalogTrackRowShapeChangeOperations, column::Column, row_shape::OwnedRowShape,
		series::SeriesKey, storage::StorageId,
	},
	internal_err, internal_error,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::{row_shape::create::create_row_shape, sequence::row_shape::next_row_shape_id},
};

impl CatalogStore {
	pub(crate) fn register_row_shape(
		txn: &mut Transaction<'_>,
		owner: StorageId,
		family: RowFamily,
		fields: Vec<RowShapeField>,
	) -> Result<RegisteredRowShape, ValueError> {
		Self::register_shape(txn, owner, RowShape::new(family, fields))
	}

	pub(crate) fn register_shape(
		txn: &mut Transaction<'_>,
		owner: StorageId,
		shape: RowShape,
	) -> Result<RegisteredRowShape, ValueError> {
		let registered = match txn.reborrow() {
			Transaction::Admin(_) | Transaction::Test(_) => {
				RegisteredRowShape::new(shape, next_row_shape_id(txn)?)
			}
			Transaction::Command(_) | Transaction::Query(_) => {
				return internal_err!(
					"a {:?} row shape must be registered by its ddl in an admin transaction",
					shape.family()
				);
			}
		};
		let owned = OwnedRowShape::new(owner, registered);
		create_row_shape(txn, &owned)?;
		match txn.reborrow() {
			Transaction::Admin(admin) => admin.track_row_shape_created(owned.clone())?,
			Transaction::Test(test) => test.inner.track_row_shape_created(owned.clone())?,
			Transaction::Command(_) | Transaction::Query(_) => {}
		}
		Ok(owned.shape)
	}

	pub(crate) fn table_shape(txn: &mut Transaction<'_>, columns: &[Column]) -> Result<RowShape, ValueError> {
		let fields = Self::column_shape_fields(txn, columns)?;
		Ok(RowShape::new(RowFamily::Table, fields)
			.with_columns(columns.iter().map(|column| column.id.0).collect()))
	}

	pub(crate) fn column_shape_fields<'a>(
		txn: &mut Transaction<'_>,
		columns: impl IntoIterator<Item = &'a Column>,
	) -> Result<Vec<RowShapeField>, ValueError> {
		let mut fields = Vec::new();
		for col in columns {
			let constraint = match col.dictionary_id {
				Some(dict_id) => match CatalogStore::find_dictionary(txn, dict_id)? {
					Some(dict) => TypeConstraint::dictionary(
						dict_id,
						dict.id_type,
						col.decoded_type().map_err(|error| {
							internal_error!(
								"dictionary column {} cannot be shaped: {}",
								col.name,
								error
							)
						})?,
					)
					.optional_if(col.constraint.is_optional()),
					None => col.constraint.clone(),
				},
				None => col.constraint.clone(),
			};
			fields.push(RowShapeField::new(col.name.clone(), constraint));
		}
		Ok(fields)
	}

	pub(crate) fn series_shape_fields(
		txn: &mut Transaction<'_>,
		key: &SeriesKey,
		columns: &[Column],
	) -> Result<Vec<RowShapeField>, ValueError> {
		let key_column = key.column();
		let key_type = columns
			.iter()
			.find(|c| c.name == key_column)
			.map(|c| c.constraint.clone())
			.unwrap_or_else(|| TypeConstraint::of(ValueType::Int64));
		let mut fields = vec![RowShapeField::new(key_column.to_string(), key_type)];
		fields.extend(Self::column_shape_fields(txn, columns.iter().filter(|c| c.name != key_column))?);
		Ok(fields)
	}
}
