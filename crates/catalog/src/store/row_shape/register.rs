// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField, registered::RegisteredRowShape};
use reifydb_model::{
	interface::catalog::{change::CatalogTrackRowShapeChangeOperations, column::Column, series::SeriesKey},
	internal_err,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::TypeConstraint,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::{
	CatalogStore,
	store::{row_shape::create::create_row_shape, sequence::row_shape::next_row_shape_id},
};

impl CatalogStore {
	pub(crate) fn register_row_shape(
		txn: &mut Transaction<'_>,
		family: RowFamily,
		fields: Vec<RowShapeField>,
	) -> Result<RegisteredRowShape, ValueError> {
		let shape = RowShape::new(family, fields);
		let registered = match txn.reborrow() {
			Transaction::Admin(_) | Transaction::Test(_) => {
				RegisteredRowShape::new(shape, next_row_shape_id(txn)?)
			}
			Transaction::Command(_) | Transaction::Query(_) => {
				return internal_err!(
					"a {:?} row shape must be registered by its ddl in an admin transaction",
					family
				);
			}
		};
		create_row_shape(txn, &registered)?;
		match txn.reborrow() {
			Transaction::Admin(admin) => admin.track_row_shape_created(registered.clone())?,
			Transaction::Test(test) => test.inner.track_row_shape_created(registered.clone())?,
			Transaction::Command(_) | Transaction::Query(_) => {}
		}
		Ok(registered)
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
						TypeSpec::bare(col.constraint.get_type()),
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
