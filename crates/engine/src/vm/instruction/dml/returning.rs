// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::{LayoutColumn, RowLayout},
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	table::EncodedTableRow,
	view::{OVERLAY_INLINE_CAP, Row, RowBase, RowHeader, RowOverlayIndex, RowSlot},
};
use reifydb_core::{
	expression::Expression,
	interface::catalog::{column::Column, dictionary::Dictionary, table::Table},
	internal_err, internal_error,
};
use reifydb_evaluate::{
	expression::context::EvalContext,
	stack::{SymbolTable, Variable},
	tree::row::{RowExpr, overlay_row},
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value, dictionary::DictionaryEntryId, identity::IdentityId, row_number::RowNumber,
		system_columns::SystemColumn, value_type::field::FieldType,
	},
};
use smallvec::{SmallVec, smallvec};

use crate::{transaction::operation::table::load_stored_shape, vm::services::Services};

pub(crate) struct Image {
	pub(crate) row_number: RowNumber,
	pub(crate) bytes: EncodedBytes,
	pub(crate) shape: RowShape,
}

pub(crate) enum PreImage {
	Omitted,
	Absent,
	Same,
	Stored(Vec<Image>),
}

pub(crate) fn table_images(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	table: &Table,
	shape: &RowShape,
	rows: impl IntoIterator<Item = (RowNumber, EncodedBytes)>,
) -> Result<Vec<Image>, ValueError> {
	let mut loaded: HashMap<RowShapeFingerprint, RowShape> = HashMap::new();
	let mut images = Vec::new();
	for (row_number, bytes) in rows {
		let fingerprint = EncodedTableRow::view(&bytes).fingerprint();
		let shape = match fingerprint == shape.fingerprint() {
			true => shape.clone(),
			false => match loaded.get(&fingerprint) {
				Some(stored) => stored.clone(),
				None => {
					let stored = load_stored_shape(catalog, txn, table, fingerprint)?;
					loaded.insert(fingerprint, stored.clone());
					stored
				}
			},
		};
		images.push(Image {
			row_number,
			bytes,
			shape,
		});
	}
	Ok(images)
}

pub(crate) fn same_shape_images(
	shape: &RowShape,
	rows: impl IntoIterator<Item = (RowNumber, EncodedBytes)>,
) -> Vec<Image> {
	rows.into_iter()
		.map(|(row_number, bytes)| Image {
			row_number,
			bytes,
			shape: shape.clone(),
		})
		.collect()
}

pub(crate) struct ImageRows {
	pub(crate) layout: RowLayout,
	pub(crate) rows: Vec<Row>,
}

impl ImageRows {
	pub(crate) fn with_column(
		self,
		name: &str,
		field_type: FieldType,
		values: impl IntoIterator<Item = Value>,
	) -> Result<Self, ValueError> {
		let overlay = self
			.layout
			.columns()
			.iter()
			.filter(|column| matches!(column.slot, RowSlot::Overlay(_)))
			.count();
		let mut columns = self.layout.columns().to_vec();
		columns.push(LayoutColumn {
			name: name.to_string(),
			field_type,
			slot: RowSlot::Overlay(RowOverlayIndex::try_from(overlay)?),
		});
		let mut values = values.into_iter();
		let mut rows = Vec::with_capacity(self.rows.len());
		for row in self.rows {
			let (bases, mut cells) = row.into_parts();
			if cells.len() != overlay {
				return Err(internal_error!(
					"an image row holds {} overlay values, its layout {}",
					cells.len(),
					overlay
				));
			}
			cells.push(values
				.next()
				.ok_or_else(|| internal_error!("an image row has no value for {}", name))?);
			rows.push(Row::new(bases, cells));
		}
		Ok(Self {
			layout: RowLayout::new(columns),
			rows,
		})
	}
}

struct ImageField {
	name: String,
	field_type: FieldType,
	dictionary: Option<Dictionary>,
}

type Decoded = HashMap<u128, Option<Value>>;

pub(crate) fn image_rows(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	shape: &RowShape,
	columns: &[Column],
	posts: Vec<Image>,
	pre: PreImage,
) -> Result<ImageRows, ValueError> {
	let mut fields = Vec::with_capacity(columns.len());
	for field in shape.fields().iter().take(columns.len()) {
		let column = columns.iter().find(|column| column.name == field.name);
		let dictionary = match column.and_then(|column| column.dictionary_id) {
			Some(id) => catalog.find_dictionary(txn, id)?,
			None => None,
		};
		let constraint = match (&dictionary, column) {
			(Some(_), Some(column)) => &column.constraint,
			_ => &field.constraint,
		};
		fields.push(ImageField {
			name: field.name.clone(),
			field_type: FieldType {
				optional: constraint.is_optional(),
				..FieldType::from(constraint.get_type())
			},
			dictionary,
		});
	}
	let system = system_columns(&posts)?;
	let pres: &[Image] = match &pre {
		PreImage::Stored(pres) => pres,
		PreImage::Omitted | PreImage::Absent | PreImage::Same => &[],
	};
	let mut decoded: Vec<Option<(&Dictionary, Decoded)>> = Vec::with_capacity(fields.len());
	for (index, field) in fields.iter().enumerate() {
		decoded.push(match &field.dictionary {
			Some(dictionary) => {
				Some((dictionary, decode_entries(txn, dictionary, index, posts.iter().chain(pres))?))
			}
			None => None,
		});
	}

	let mut overlay_columns: Vec<(String, FieldType)> = Vec::new();
	let mut system_out = Vec::with_capacity(system.len());
	for column in &system {
		let field_type = FieldType::from(column.ty());
		let slot = match header_of(*column) {
			Some(value) => RowSlot::Header {
				base: 0,
				value,
			},
			None => push_overlay(&mut overlay_columns, column.name(), &field_type)?,
		};
		system_out.push(LayoutColumn {
			name: column.name().to_string(),
			field_type,
			slot,
		});
	}
	let mut columns_out: Vec<LayoutColumn> = Vec::new();
	let mut post_slots = Vec::with_capacity(fields.len());
	for (index, field) in fields.iter().enumerate() {
		let slot = match field.dictionary {
			Some(_) => push_overlay(&mut overlay_columns, &field.name, &field.field_type)?,
			None => base_slot(0, index)?,
		};
		post_slots.push(slot);
		columns_out.push(LayoutColumn {
			name: field.name.clone(),
			field_type: field.field_type.clone(),
			slot,
		});
	}
	for (index, field) in fields.iter().enumerate() {
		let name = format!("pre_{}", field.name);
		let (slot, field_type) = match &pre {
			PreImage::Omitted => break,
			PreImage::Same => (post_slots[index], field.field_type.clone()),
			PreImage::Stored(_) => match field.dictionary {
				Some(_) => (
					push_overlay(&mut overlay_columns, &name, &field.field_type)?,
					field.field_type.clone(),
				),
				None => (base_slot(1, index)?, field.field_type.clone()),
			},
			PreImage::Absent => {
				let optional = optional(&field.field_type);
				(push_overlay(&mut overlay_columns, &name, &optional)?, optional)
			}
		};
		columns_out.push(LayoutColumn {
			name,
			field_type,
			slot,
		});
	}
	columns_out.extend(system_out);

	if let PreImage::Stored(pres) = &pre
		&& pres.len() != posts.len()
	{
		return internal_err!("{} pre images for {} written rows", pres.len(), posts.len());
	}
	let absent = matches!(pre, PreImage::Absent);
	let mut pres = match pre {
		PreImage::Stored(pres) => pres.into_iter().map(Some).collect::<Vec<_>>(),
		PreImage::Omitted | PreImage::Absent | PreImage::Same => Vec::new(),
	};
	let mut rows = Vec::with_capacity(posts.len());
	for (row, post) in posts.into_iter().enumerate() {
		let mut overlay: SmallVec<[Value; OVERLAY_INLINE_CAP]> = SmallVec::new();
		for column in system.iter().filter(|column| header_of(**column).is_none()) {
			overlay.push(system_value(*column, &post));
		}
		for (index, field) in fields.iter().enumerate() {
			if let Some((dictionary, entries)) = &decoded[index] {
				overlay.push(entry_value(dictionary, entries, &post, index, &field.field_type)?);
			}
		}
		let pre = pres.get_mut(row).and_then(Option::take);
		if let Some(pre) = &pre {
			for (index, field) in fields.iter().enumerate() {
				if let Some((dictionary, entries)) = &decoded[index] {
					overlay.push(entry_value(dictionary, entries, pre, index, &field.field_type)?);
				}
			}
		} else if absent {
			for field in &fields {
				overlay.push(none_of(&field.field_type));
			}
		}
		let post_base = RowBase::new(post.bytes, post.shape, post.row_number);
		let bases: SmallVec<[RowBase; 2]> = match pre {
			Some(pre) => smallvec![post_base, RowBase::new(pre.bytes, pre.shape, pre.row_number)],
			None => smallvec![post_base],
		};
		rows.push(Row::new(bases, overlay));
	}
	Ok(ImageRows {
		layout: RowLayout::new(columns_out),
		rows,
	})
}

fn system_columns(posts: &[Image]) -> Result<Vec<SystemColumn>, ValueError> {
	let Some(first) = posts.first() else {
		return Ok(Vec::new());
	};
	let mut system = vec![SystemColumn::RowNumbers];
	let carried = first.shape.family().system_columns();
	for column in [SystemColumn::CreatedAt, SystemColumn::UpdatedAt] {
		if carried.contains(&column) {
			system.push(column);
		}
	}
	let stamped = posts.iter().filter(|post| post.shape.time(&post.bytes).is_some()).count();
	match stamped {
		0 => {}
		stamped if stamped == posts.len() => system.push(SystemColumn::Time),
		stamped => {
			return internal_err!(
				"{} of {} rows carry a {} stamp",
				stamped,
				posts.len(),
				SystemColumn::Time
			);
		}
	}
	if carried.contains(&SystemColumn::Sequence) {
		system.push(SystemColumn::Sequence);
	}
	Ok(system)
}

fn header_of(column: SystemColumn) -> Option<RowHeader> {
	match column {
		SystemColumn::CreatedAt => Some(RowHeader::CreatedAt),
		SystemColumn::UpdatedAt => Some(RowHeader::UpdatedAt),
		SystemColumn::Time => Some(RowHeader::Time),
		_ => None,
	}
}

fn system_value(column: SystemColumn, image: &Image) -> Value {
	match column {
		SystemColumn::Sequence => Value::Uint64(image.shape.sequence(&image.bytes)),
		_ => Value::Uint64(image.row_number.0),
	}
}

fn decode_entries<'i>(
	txn: &mut Transaction<'_>,
	dictionary: &Dictionary,
	index: usize,
	images: impl Iterator<Item = &'i Image>,
) -> Result<Decoded, ValueError> {
	let mut ids: Vec<DictionaryEntryId> = Vec::new();
	let mut seen: HashSet<u128> = HashSet::new();
	for image in images {
		if let Some(id) = entry_id(image, index)
			&& seen.insert(id.to_u128())
		{
			ids.push(id);
		}
	}
	if ids.is_empty() {
		return Ok(HashMap::new());
	}
	let values = txn.get_from_dictionary(dictionary, &ids)?;
	if values.len() != ids.len() {
		return internal_err!("a dictionary batch get answered {} values for {} ids", values.len(), ids.len());
	}
	Ok(ids.into_iter().map(|id| id.to_u128()).zip(values).collect())
}

fn entry_id(image: &Image, index: usize) -> Option<DictionaryEntryId> {
	(index < image.shape.field_count() && image.shape.is_defined(&image.bytes, index))
		.then(|| image.shape.get_dictionary_id(&image.bytes, index))
}

fn entry_value(
	dictionary: &Dictionary,
	entries: &Decoded,
	image: &Image,
	index: usize,
	field_type: &FieldType,
) -> Result<Value, ValueError> {
	let Some(id) = entry_id(image, index) else {
		return Ok(none_of(field_type));
	};
	entries.get(&id.to_u128()).cloned().flatten().ok_or_else(|| {
		internal_error!(
			"dictionary {} ({:?}) has no entry for id {}",
			dictionary.name,
			dictionary.id,
			id.to_u128()
		)
	})
}

fn none_of(field_type: &FieldType) -> Value {
	Value::none_of(field_type.value_type.clone())
}

fn optional(field_type: &FieldType) -> FieldType {
	match field_type.optional {
		true => field_type.clone(),
		false => FieldType {
			optional: true,
			..FieldType::from(field_type.value_type.clone())
		},
	}
}

fn base_slot(base: u8, index: usize) -> Result<RowSlot, ValueError> {
	let index = u16::try_from(index)
		.map_err(|_| internal_error!("field {} is past what a row slot can name", index))?;
	Ok(RowSlot::Base {
		base,
		index,
	})
}

fn push_overlay(
	columns: &mut Vec<(String, FieldType)>,
	name: &str,
	field_type: &FieldType,
) -> Result<RowSlot, ValueError> {
	columns.push((name.to_string(), field_type.clone()));
	Ok(RowSlot::Overlay(RowOverlayIndex::try_from(columns.len() - 1)?))
}

pub(crate) fn evaluate_returning(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	returning_exprs: &[Expression],
	images: ImageRows,
	identity: IdentityId,
	statement: &StatementContext,
) -> Result<Variable, ValueError> {
	let ImageRows {
		layout,
		rows,
	} = images;
	let row_number = layout.columns().iter().find(|column| column.name == SystemColumn::RowNumbers.name()).cloned();
	if let Some(mut passthrough) = column_passthrough(returning_exprs, &layout) {
		passthrough.extend(row_number);
		return Ok(Variable::rows(Arc::new(RowLayout::new(passthrough)), Arc::new(rows)));
	}

	let ctx = EvalContext {
		params: &Params::None,
		symbols,
		routines: &services.routines,
		runtime_context: &services.runtime_context,
		statement,
		identity,
		target: None,
		take: None,
	};
	let bound =
		returning_exprs.iter().map(|expr| RowExpr::bind(expr, &layout, &ctx)).collect::<Result<Vec<_>, _>>()?;
	let mut output = Vec::with_capacity(bound.len() + 1);
	for expr in &bound {
		output.push((expr.name().to_string(), expr.field_type()?));
	}
	if let Some(column) = &row_number {
		output.push((column.name.clone(), column.field_type.clone()));
	}
	let mut evaluated = Vec::with_capacity(rows.len());
	for row in &rows {
		let mut values = Vec::with_capacity(output.len());
		for expr in &bound {
			values.push(expr.eval(row, statement)?);
		}
		if let Some(column) = &row_number {
			values.push(row.value(column.slot));
		}
		evaluated.push(overlay_row(values));
	}
	Ok(Variable::rows(Arc::new(RowLayout::overlay(output)?), Arc::new(evaluated)))
}

fn column_passthrough(exprs: &[Expression], layout: &RowLayout) -> Option<Vec<LayoutColumn>> {
	let mut columns = Vec::with_capacity(exprs.len() + 1);
	for expr in exprs {
		let Expression::Column(column) = expr else {
			return None;
		};
		let name = column.0.name.text();
		columns.push(layout.user_columns().find(|input| input.name == name)?.clone());
	}
	Some(columns)
}

#[cfg(test)]
mod tests {
	use reifydb_codec::row::{
		bytes::EncodedBytes,
		shape::{RowFamily, RowShape, RowShapeField},
	};
	use reifydb_core::interface::catalog::{dictionary::Dictionary, id::object::NamespaceId};
	use reifydb_value::value::{
		Value,
		constraint::TypeConstraint,
		dictionary::{DictionaryEntryId, DictionaryId},
		row_number::RowNumber,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	};

	use super::{Decoded, Image, entry_value};

	fn symbols() -> Dictionary {
		Dictionary {
			id: DictionaryId(1),
			namespace: NamespaceId::SYSTEM,
			name: "symbols".to_string(),
			value_type: ValueType::Utf8,
			id_type: ValueType::Uint64,
		}
	}

	fn image(cell: &Value) -> Image {
		let shape = RowShape::new(
			RowFamily::Table,
			vec![RowShapeField::new(
				"sym",
				TypeConstraint::dictionary(
					DictionaryId(1),
					ValueType::Uint64,
					TypeSpec::bare(ValueType::Utf8),
				)
				.optional_if(true),
			)],
		);
		let mut row = shape.allocate_table();
		shape.set_value(&mut row, 0, cell);
		Image {
			row_number: RowNumber(1),
			bytes: EncodedBytes::from(row.freeze()),
			shape,
		}
	}

	fn field_type() -> FieldType {
		FieldType {
			optional: true,
			..FieldType::from(ValueType::Utf8)
		}
	}

	#[test]
	fn returning_a_dictionary_cell_whose_entry_is_missing_is_an_internal_error() {
		// A defined id with no entry is corruption; returning it as none would hand a client a value that was
		// never written.
		let image = image(&Value::dictionary_id(DictionaryEntryId::U64(5), TypeSpec::bare(ValueType::Utf8)));

		let result = entry_value(&symbols(), &Decoded::new(), &image, 0, &field_type());

		let err = format!("{:?}", result.expect_err("a missing entry must fail the returning row"));
		assert!(
			err.contains("symbols") && err.contains('5'),
			"the error must name the dictionary and the id: {err}"
		);
	}
}
