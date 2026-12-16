// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod entries;
mod layout;

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::{LayoutColumn, RowLayout},
	shape::{RowShape, fingerprint::RowShapeFingerprint},
	table::EncodedTableRow,
	view::{OVERLAY_INLINE_CAP, Row, RowBase, RowOverlayIndex, RowSlot},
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

use self::{
	entries::decode_fields,
	layout::{ImageField, build_image_columns, header_slot, read_image_fields, system_columns},
};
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
	pub(crate) fn with_absent(self, absent: &[bool]) -> Result<Self, ValueError> {
		if !absent.contains(&true) {
			return Ok(self);
		}
		if absent.len() != self.rows.len() {
			return internal_err!("{} absent flags for {} image rows", absent.len(), self.rows.len());
		}
		let columns = self
			.layout
			.columns()
			.iter()
			.enumerate()
			.map(|(index, column)| {
				Ok(LayoutColumn {
					name: column.name.clone(),
					field_type: column.field_type.clone(),
					slot: RowSlot::Overlay(RowOverlayIndex::try_from(index)?),
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let rows = self
			.rows
			.iter()
			.zip(absent)
			.map(|(row, &absent)| {
				let values: Overlay = self
					.layout
					.columns()
					.iter()
					.map(|column| {
						match absent
							&& SystemColumn::from_name(&column.name)
								!= Some(SystemColumn::RowNumbers)
						{
							true => Value::none_of(column.field_type.value_type.clone()),
							false => row.value(column.slot),
						}
					})
					.collect();
				Row::new(SmallVec::new(), values)
			})
			.collect();
		Ok(Self {
			layout: RowLayout::new(columns),
			rows,
		})
	}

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

type Decoded = HashMap<u128, Option<Value>>;

struct DictionaryField<'a> {
	dictionary: &'a Dictionary,
	entries: Decoded,
	index: usize,
	field_type: &'a FieldType,
}

impl DictionaryField<'_> {
	fn value_of(&self, image: &Image) -> Result<Value, ValueError> {
		entry_value(self.dictionary, &self.entries, image, self.index, self.field_type)
	}
}

impl PreImage {
	fn stored(&self) -> &[Image] {
		match self {
			PreImage::Stored(pres) => pres,
			PreImage::Omitted | PreImage::Absent | PreImage::Same => &[],
		}
	}

	fn into_stored(self) -> Vec<Image> {
		match self {
			PreImage::Stored(pres) => pres,
			PreImage::Omitted | PreImage::Absent | PreImage::Same => Vec::new(),
		}
	}
}

impl Image {
	fn entry_id(&self, index: usize) -> Option<DictionaryEntryId> {
		(index < self.shape.field_count() && self.shape.is_defined(&self.bytes, index))
			.then(|| self.shape.get_dictionary_id(&self.bytes, index))
	}

	fn system_value(&self, column: SystemColumn) -> Value {
		match column {
			SystemColumn::Sequence => Value::Uint64(self.shape.sequence(&self.bytes)),
			_ => Value::Uint64(self.row_number.0),
		}
	}
}

pub(crate) fn image_rows(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	shape: &RowShape,
	columns: &[Column],
	posts: Vec<Image>,
	pre: PreImage,
) -> Result<ImageRows, ValueError> {
	let fields = read_image_fields(catalog, txn, shape, columns)?;
	let system = system_columns(&posts)?;
	let dictionary_fields = decode_fields(txn, &fields, &posts, &pre)?;
	let image_columns = build_image_columns(&system, &fields, &pre)?;
	check_pre_count(&posts, &pre)?;
	let has_absent_pre = matches!(pre, PreImage::Absent);
	let assembly = RowAssembly {
		system: &system,
		fields: &fields,
		dictionary_fields: &dictionary_fields,
		has_absent_pre,
	};
	let rows = build_rows(&assembly, posts, pre)?;
	let layout = RowLayout::new(image_columns);
	let images = ImageRows {
		layout,
		rows,
	};
	Ok(images)
}

fn check_pre_count(posts: &[Image], pre: &PreImage) -> Result<(), ValueError> {
	if let PreImage::Stored(pres) = pre
		&& pres.len() != posts.len()
	{
		return internal_err!("{} pre images for {} written rows", pres.len(), posts.len());
	}
	Ok(())
}

fn build_rows(assembly: &RowAssembly<'_>, posts: Vec<Image>, pre: PreImage) -> Result<Vec<Row>, ValueError> {
	let mut pres = pre.into_stored().into_iter();
	let mut rows = Vec::with_capacity(posts.len());
	for post in posts {
		rows.push(assembly.build_row(post, pres.next())?);
	}
	Ok(rows)
}

struct RowAssembly<'a> {
	system: &'a [SystemColumn],
	fields: &'a [ImageField],
	dictionary_fields: &'a [DictionaryField<'a>],
	has_absent_pre: bool,
}

type Overlay = SmallVec<[Value; OVERLAY_INLINE_CAP]>;

impl RowAssembly<'_> {
	fn build_row(&self, post: Image, pre: Option<Image>) -> Result<Row, ValueError> {
		let mut overlay = Overlay::new();
		self.push_system(&post, &mut overlay);
		self.push_entries(&post, &mut overlay)?;
		match &pre {
			Some(pre) => self.push_entries(pre, &mut overlay)?,
			None => self.push_absent(&mut overlay),
		}
		let bases = build_bases(post, pre);
		let row = Row::new(bases, overlay);
		Ok(row)
	}

	fn push_system(&self, post: &Image, overlay: &mut Overlay) {
		for column in self.system.iter().filter(|column| header_slot(**column).is_none()) {
			overlay.push(post.system_value(*column));
		}
	}

	fn push_entries(&self, image: &Image, overlay: &mut Overlay) -> Result<(), ValueError> {
		for field in self.dictionary_fields {
			overlay.push(field.value_of(image)?);
		}
		Ok(())
	}

	fn push_absent(&self, overlay: &mut Overlay) {
		if self.has_absent_pre {
			overlay.extend(self.fields.iter().map(ImageField::none));
		}
	}
}

fn build_bases(post: Image, pre: Option<Image>) -> SmallVec<[RowBase; 2]> {
	let post_base = RowBase::new(post.bytes, post.shape, post.row_number);
	match pre {
		Some(pre) => smallvec![post_base, RowBase::new(pre.bytes, pre.shape, pre.row_number)],
		None => smallvec![post_base],
	}
}

fn entry_value(
	dictionary: &Dictionary,
	entries: &Decoded,
	image: &Image,
	index: usize,
	field_type: &FieldType,
) -> Result<Value, ValueError> {
	let Some(id) = image.entry_id(index) else {
		return Ok(Value::none_of(field_type.value_type.clone()));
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

pub(crate) fn evaluate_returning(
	services: &Arc<Services>,
	symbols: &SymbolTable,
	returning_exprs: &[Expression],
	images: ImageRows,
	identity: IdentityId,
	statement: &StatementContext,
) -> Result<Variable, ValueError> {
	let row_number = find_row_number(&images.layout);
	if let Some(columns) = column_passthrough(returning_exprs, &images.layout) {
		return pass_rows_through(columns, row_number, images.rows);
	}
	let context = EvalContext {
		params: &Params::None,
		symbols,
		routines: &services.routines,
		runtime_context: &services.runtime_context,
		statement,
		identity,
		target: None,
		take: None,
	};
	let bound = bind_expressions(returning_exprs, &images.layout, &context)?;
	let output = BoundReturning {
		bound: &bound,
		row_number: &row_number,
		statement,
	};
	evaluate_rows(&output, &images.rows)
}

fn find_row_number(layout: &RowLayout) -> Option<LayoutColumn> {
	layout.columns().iter().find(|column| column.name == SystemColumn::RowNumbers.name()).cloned()
}

fn pass_rows_through(
	mut columns: Vec<LayoutColumn>,
	row_number: Option<LayoutColumn>,
	rows: Vec<Row>,
) -> Result<Variable, ValueError> {
	columns.extend(row_number);
	Ok(Variable::rows(Arc::new(RowLayout::new(columns)), Arc::new(rows)))
}

fn bind_expressions(
	expressions: &[Expression],
	layout: &RowLayout,
	context: &EvalContext<'_>,
) -> Result<Vec<RowExpr>, ValueError> {
	expressions.iter().map(|expression| RowExpr::bind(expression, layout, context)).collect()
}

struct BoundReturning<'a> {
	bound: &'a [RowExpr],
	row_number: &'a Option<LayoutColumn>,
	statement: &'a StatementContext,
}

impl BoundReturning<'_> {
	fn fields(&self) -> Result<Vec<(String, FieldType)>, ValueError> {
		let mut fields = Vec::with_capacity(self.bound.len() + 1);
		for expression in self.bound {
			fields.push((expression.name().to_string(), expression.field_type()?));
		}
		if let Some(column) = self.row_number {
			fields.push((column.name.clone(), column.field_type.clone()));
		}
		Ok(fields)
	}

	fn evaluate(&self, row: &Row) -> Result<Row, ValueError> {
		let mut values = Vec::with_capacity(self.bound.len() + 1);
		for expression in self.bound {
			values.push(expression.eval(row, self.statement)?);
		}
		if let Some(column) = self.row_number {
			values.push(row.value(column.slot));
		}
		Ok(overlay_row(values))
	}
}

fn evaluate_rows(output: &BoundReturning<'_>, rows: &[Row]) -> Result<Variable, ValueError> {
	let fields = output.fields()?;
	let mut evaluated = Vec::with_capacity(rows.len());
	for row in rows {
		evaluated.push(output.evaluate(row)?);
	}
	Ok(Variable::rows(Arc::new(RowLayout::overlay(fields)?), Arc::new(evaluated)))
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
mod tests;
