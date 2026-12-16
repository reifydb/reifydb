// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::{
	constraint::decode_type_constraint_info,
	reader::Reader,
	row::{
		pod::EncodedPodRow,
		shape::{RowFamily, RowShape, RowShapeField, fingerprint::RowShapeFingerprint},
	},
};
use reifydb_core::{
	error::diagnostic::internal::internal,
	interface::catalog::{change::CatalogTrackRowShapeChangeOperations, column::Column},
	key::row::meta::{RowShapeFieldKey, RowShapeKey},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{constraint::TypeConstraint, value_type::type_spec::TypeSpec},
};
use tracing::{Span, field, instrument};

use crate::{
	catalog::Catalog,
	store::row_shape::{
		create::create_row_shape,
		find::find_row_shape_by_fingerprint,
		shape::{shape_field, shape_header},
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
	) -> Result<RowShape, ValueError> {
		let shape = RowShape::new(family, fields);
		let fingerprint = shape.fingerprint();
		Span::current().record("fingerprint", field::debug(&fingerprint));

		if let Some(cached) = self.cache.find_row_shape(fingerprint) {
			return Ok(cached);
		}

		if let Some(stored_shape) = find_row_shape_by_fingerprint(txn, fingerprint)? {
			self.cache_committed_row_shape(txn, &stored_shape)?;
			return Ok(stored_shape);
		}

		create_row_shape(txn, &shape)?;
		match txn.reborrow() {
			Transaction::Admin(admin) => admin.track_row_shape_created(shape.clone())?,
			Transaction::Test(test) => test.inner.track_row_shape_created(shape.clone())?,
			Transaction::Command(_) | Transaction::Query(_) => {}
		}
		Ok(shape)
	}

	pub fn list_row_shapes(&self, txn: &mut Transaction<'_>) -> Vec<RowShape> {
		let created = match txn.reborrow() {
			Transaction::Admin(admin) => admin.changes.row_shape.clone(),
			Transaction::Test(test) => test.inner.changes.row_shape.clone(),
			Transaction::Command(_) | Transaction::Query(_) => Vec::new(),
		};
		let mut shapes: BTreeMap<_, _> =
			self.cache.list_row_shapes().into_iter().map(|shape| (shape.fingerprint(), shape)).collect();
		shapes.extend(created.into_iter().map(|shape| (shape.fingerprint(), shape)));
		shapes.into_values().collect()
	}

	fn cache_committed_row_shape(&self, txn: &mut Transaction<'_>, shape: &RowShape) -> Result<(), ValueError> {
		let key = RowShapeKey::new(shape.fingerprint()).into();
		if txn.get_committed(&[key])?.pop().flatten().is_some() {
			self.cache.set_row_shape(shape.clone());
		}
		Ok(())
	}

	#[instrument(
		name = "catalog::row_shape::get_or_load",
		level = "trace",
		skip(self, txn),
		fields(
			fingerprint = ?fingerprint,
			cache_hit = field::Empty,
			field_count = field::Empty
		)
	)]
	pub fn get_or_load_row_shape(
		&self,
		fingerprint: RowShapeFingerprint,
		txn: &mut Transaction<'_>,
	) -> Result<Option<RowShape>, ValueError> {
		if let Some(shape) = self.cache.find_row_shape(fingerprint) {
			Span::current().record("cache_hit", true);
			Span::current().record("field_count", shape.field_count());
			return Ok(Some(shape));
		}

		let header_key = RowShapeKey::new(fingerprint);
		let header_entry = match txn.get(&[header_key.clone().into()])?.pop().flatten() {
			Some(entry) => entry,
			None => {
				Span::current().record("cache_hit", false);
				Span::current().record("field_count", 0);
				return Ok(None);
			}
		};

		let (family, field_count) = shape_header::decode(EncodedPodRow::view(&header_entry.bytes))?;
		let field_count = field_count as usize;

		let mut fields = Vec::with_capacity(field_count);
		for i in 0..field_count {
			let field_key = RowShapeFieldKey::new(fingerprint, i as u16);
			let field_entry = txn.get(&[field_key.clone().into()])?.pop().flatten().ok_or_else(|| {
				ValueError(Box::new(internal(format!(
					"RowShape field {} missing for fingerprint {:?}",
					i, fingerprint
				))))
			})?;

			let name = shape_field::SHAPE.get_utf8(&field_entry.bytes, shape_field::NAME).to_string();
			let constraint = decode_type_constraint_info(&mut Reader::new(
				shape_field::SHAPE.get_blob_slice(&field_entry.bytes, shape_field::TYPE_CONSTRAINT),
			))
			.unwrap_or_else(|error| panic!("invalid persisted type of row shape field {name}: {error}"));
			let offset = shape_field::SHAPE.get::<u32>(&field_entry.bytes, shape_field::OFFSET);
			let size = shape_field::SHAPE.get::<u32>(&field_entry.bytes, shape_field::SIZE);

			fields.push(RowShapeField {
				name,
				constraint,
				offset,
				size,
			});
		}

		let shape = RowShape::from_parts(family, fingerprint, fields);
		Span::current().record("cache_hit", false);
		Span::current().record("field_count", shape.field_count());
		self.cache_committed_row_shape(txn, &shape)?;

		Ok(Some(shape))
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
