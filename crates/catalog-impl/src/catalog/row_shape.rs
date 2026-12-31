// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape};
use reifydb_model::{
	interface::catalog::{row_shape::OwnedRowShape, storage::StorageId, table::Table},
	internal_err,
	key::row::meta::RowShapeKey,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::{Span, field, instrument};

use crate::{CatalogStore, catalog::CatalogImpl, store::row_shape::find::find_row_shape_by_id};

impl CatalogImpl {
	pub fn register_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		owner: StorageId,
		family: RowFamily,
		fields: Vec<RowShapeField>,
	) -> Result<RegisteredRowShape, ValueError> {
		CatalogStore::register_row_shape(txn, owner, family, fields)
	}

	pub fn find_table_shape(
		&self,
		txn: &mut Transaction<'_>,
		table: &Table,
	) -> Result<RegisteredRowShape, ValueError> {
		self.registered_row_shape(txn, table.row_shape)
	}

	pub(crate) fn registered_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		id: RowShapeId,
	) -> Result<RegisteredRowShape, ValueError> {
		match self.get_or_load_row_shape(id, txn)? {
			Some(shape) => Ok(RegisteredRowShape::new(shape, id)),
			None => internal_err!("row shape {} is named by a definition but was never registered", id),
		}
	}

	pub(crate) fn current_or_registered_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		owner: StorageId,
		current: RowShapeId,
		wanted: RowShape,
	) -> Result<RegisteredRowShape, ValueError> {
		if let Some(shape) = self.get_or_load_row_shape(current, txn)?
			&& shape == wanted
		{
			return Ok(RegisteredRowShape::new(shape, current));
		}
		CatalogStore::register_shape(txn, owner, wanted)
	}

	pub fn list_row_shapes(&self, txn: &mut Transaction<'_>) -> Vec<RegisteredRowShape> {
		let created = match txn.reborrow() {
			Transaction::Admin(admin) => admin.changes.row_shape.clone(),
			Transaction::Test(test) => test.inner.changes.row_shape.clone(),
			Transaction::Command(_) | Transaction::Query(_) => Vec::new(),
		};
		let mut shapes: BTreeMap<_, _> =
			self.cache.list_row_shapes().into_iter().map(|shape| (shape.id(), shape)).collect();
		shapes.extend(created.into_iter().map(|created| (created.id(), created.shape)));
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
		self.cache_committed_row_shape(txn, &shape)?;
		Ok(Some(shape.shape.into_shape()))
	}

	fn cache_committed_row_shape(
		&self,
		txn: &mut Transaction<'_>,
		shape: &OwnedRowShape,
	) -> Result<(), ValueError> {
		let key = RowShapeKey::new(shape.id()).into();
		if txn.get_committed(&[key])?.pop().flatten().is_some() {
			self.cache.set_row_shape(shape.clone());
		}
		Ok(())
	}
}
