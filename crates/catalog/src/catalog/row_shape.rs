// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::shape::{
	RowFamily, RowShape, RowShapeField, fingerprint::RowShapeFingerprint, id::RowShapeId,
	registered::RegisteredRowShape,
};
use reifydb_core::{
	interface::catalog::{change::CatalogTrackRowShapeChangeOperations, column::Column, table::Table},
	internal_err,
	key::row::meta::RowShapeKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{constraint::TypeConstraint, value_type::type_spec::TypeSpec},
};
use tracing::{Span, field, instrument};

use crate::{
	catalog::Catalog,
	store::{
		row_shape::{
			create::create_row_shape,
			find::{find_row_shape_by_id, find_row_shape_id_by_fingerprint},
		},
		sequence::row_shape::next_row_shape_id,
	},
};

impl Catalog {
	#[instrument(
		name = "catalog::row_shape::get_or_create",
		level = "trace",
		skip(self, txn, fields),
		fields(fingerprint = field::Empty, field_count = fields.len())
	)]
	pub fn get_or_create_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		family: RowFamily,
		fields: Vec<RowShapeField>,
	) -> Result<RegisteredRowShape, ValueError> {
		let shape = RowShape::new(family, fields);
		let fingerprint = shape.fingerprint();
		Span::current().record("fingerprint", field::debug(&fingerprint));

		if let Some(registered) = self.find_registered_row_shape(txn, fingerprint)? {
			return Ok(registered);
		}

		let registered = match txn.reborrow() {
			Transaction::Admin(_) | Transaction::Test(_) => {
				RegisteredRowShape::new(shape, next_row_shape_id(txn)?)
			}
			Transaction::Command(_) | Transaction::Query(_) => {
				return internal_err!(
					"row shape {:?} must be registered by its ddl in an admin transaction",
					fingerprint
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

	pub fn find_table_shape(
		&self,
		txn: &mut Transaction<'_>,
		table: &Table,
	) -> Result<RegisteredRowShape, ValueError> {
		let fields = self.column_shape_fields(txn, &table.columns)?;
		self.find_row_shape(txn, RowFamily::Table, fields)
	}

	pub fn find_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		family: RowFamily,
		fields: Vec<RowShapeField>,
	) -> Result<RegisteredRowShape, ValueError> {
		let fingerprint = RowShape::new(family, fields).fingerprint();
		match self.find_registered_row_shape(txn, fingerprint)? {
			Some(registered) => Ok(registered),
			None => internal_err!("row shape {:?} was never registered by its ddl", fingerprint),
		}
	}

	pub fn list_row_shapes(&self, txn: &mut Transaction<'_>) -> Vec<RegisteredRowShape> {
		let created = match txn.reborrow() {
			Transaction::Admin(admin) => admin.changes.row_shape.clone(),
			Transaction::Test(test) => test.inner.changes.row_shape.clone(),
			Transaction::Command(_) | Transaction::Query(_) => Vec::new(),
		};
		let mut shapes: BTreeMap<_, _> =
			self.cache.list_row_shapes().into_iter().map(|shape| (shape.id(), shape)).collect();
		shapes.extend(created.into_iter().map(|shape| (shape.id(), shape)));
		shapes.into_values().collect()
	}

	#[instrument(
		name = "catalog::row_shape::get_or_load",
		level = "trace",
		skip(self, txn),
		fields(
			id = %id,
			cache_hit = field::Empty,
			field_count = field::Empty
		)
	)]
	pub fn get_or_load_row_shape(
		&self,
		id: RowShapeId,
		txn: &mut Transaction<'_>,
	) -> Result<Option<RowShape>, ValueError> {
		if let Some(registered) = self.cache.find_row_shape(id) {
			Span::current().record("cache_hit", true);
			Span::current().record("field_count", registered.field_count());
			return Ok(Some(registered.into_shape()));
		}
		Span::current().record("cache_hit", false);
		let Some(shape) = find_row_shape_by_id(txn, id)? else {
			Span::current().record("field_count", 0);
			return Ok(None);
		};
		Span::current().record("field_count", shape.field_count());
		self.cache_committed_row_shape(txn, &RegisteredRowShape::new(shape.clone(), id))?;
		Ok(Some(shape))
	}

	fn find_registered_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		fingerprint: RowShapeFingerprint,
	) -> Result<Option<RegisteredRowShape>, ValueError> {
		if let Some(registered) =
			self.cache.find_row_shape_id(fingerprint).and_then(|id| self.cache.find_row_shape(id))
		{
			return Ok(Some(registered));
		}
		let Some(id) = find_row_shape_id_by_fingerprint(txn, fingerprint)? else {
			return Ok(None);
		};
		let Some(shape) = find_row_shape_by_id(txn, id)? else {
			return internal_err!(
				"row shape index points {:?} at shape {}, which is not stored",
				fingerprint,
				id
			);
		};
		let registered = RegisteredRowShape::new(shape, id);
		self.cache_committed_row_shape(txn, &registered)?;
		Ok(Some(registered))
	}

	fn cache_committed_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		shape: &RegisteredRowShape,
	) -> Result<(), ValueError> {
		let key = RowShapeKey::new(shape.id()).into();
		if txn.get_committed(&[key])?.pop().flatten().is_some() {
			self.cache.set_row_shape(shape.clone());
		}
		Ok(())
	}

	pub(crate) fn column_shape_fields<'a>(
		&self,
		txn: &mut Transaction<'_>,
		columns: impl IntoIterator<Item = &'a Column>,
	) -> Result<Vec<RowShapeField>, ValueError> {
		let mut fields = Vec::new();
		for col in columns {
			let constraint = match col.dictionary_id {
				Some(dict_id) => match self.find_dictionary(txn, dict_id)? {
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
}
