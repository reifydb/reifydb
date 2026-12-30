// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod entries;
mod layout;

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::{LayoutColumn, RowLayout},
	shape::{RowShape, id::RowShapeId, registered::RegisteredRowShape},
	table::EncodedTableRow,
	view::{OVERLAY_INLINE_CAP, Row, RowBase, RowOverlayIndex, RowSlot},
};
use reifydb_model::{
	interface::catalog::{
		column::Column,
		config::{ConfigKey, GetConfig},
		dictionary::Dictionary,
		series::Series,
		table::Table,
	},
	internal_err, internal_error,
	key::any::TaggedKey,
};
use reifydb_rql_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql_plan::query::QueryPlan;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		dictionary::DictionaryEntryId,
		identity::IdentityId,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use smallvec::{SmallVec, smallvec};

use self::{
	entries::decode_fields,
	layout::{build_image_columns, header_slot, read_image_fields, system_columns},
};
use crate::{
	transaction::operation::table::load_stored_shape,
	vm::{
		services::Services,
		volcano::{
			compile::compile,
			query::{Drain, QueryContext, QueryNode, query_budget},
			returning::{ImageRowsHalf, ReturningRows},
		},
	},
};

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
	shape: &RegisteredRowShape,
	rows: impl IntoIterator<Item = (RowNumber, EncodedBytes)>,
) -> Result<Vec<Image>, ValueError> {
	let mut loaded: HashMap<RowShapeId, RowShape> = HashMap::new();
	let mut images = Vec::new();
	for (row_number, bytes) in rows {
		let shape_id = EncodedTableRow::view(&bytes).shape_id();
		let shape = match shape_id == shape.id() {
			true => shape.shape().clone(),
			false => match loaded.get(&shape_id) {
				Some(stored) => stored.clone(),
				None => {
					let stored = load_stored_shape(catalog, txn, table, shape_id)?;
					loaded.insert(shape_id, stored.clone());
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
	pub(crate) pre: Option<RowLayout>,
	pub(crate) rows: Vec<Row>,
}

impl ImageRows {
	pub(crate) fn with_absent(self, absent: &[bool]) -> Result<Self, ValueError> {
		if !absent.contains(&true) {
			return Ok(self);
		}
		if self.pre.is_some() {
			return internal_err!("absent rows over images that carry a pre half");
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
			pre: None,
			rows,
		})
	}

	pub(crate) fn with_column(
		self,
		name: &str,
		field_type: FieldType,
		values: impl IntoIterator<Item = Value>,
	) -> Result<Self, ValueError> {
		let posts = self.layout.columns();
		let pres = self.pre.iter().flat_map(|pre| pre.columns());
		let overlay = pres
			.filter(|column| !posts.iter().any(|post| post.slot == column.slot))
			.chain(posts)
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
			pre: self.pre,
			rows,
		})
	}
}

impl ImageRows {
	pub(crate) fn with_series_tag(self, series: &Series, tags: &[Option<u8>]) -> Result<Self, ValueError> {
		let Some(sumtype) = series.tag else {
			return Ok(self);
		};
		if tags.len() != self.rows.len() {
			return internal_err!("{} series tags for {} image rows", tags.len(), self.rows.len());
		}
		let field_type = FieldType {
			sumtype: Some(sumtype),
			..FieldType::from(ValueType::Uint8)
		};
		let tags = tags.iter().map(|tag| Value::Uint8(tag.unwrap_or(0)));
		let mut images = self.with_column("tag", field_type, tags)?;
		if let (Some(pre), Some(column)) = (&images.pre, images.layout.columns().last()) {
			let mut columns = pre.columns().to_vec();
			columns.push(LayoutColumn {
				name: "tag_tag".to_string(),
				..column.clone()
			});
			images.pre = Some(RowLayout::new(columns));
		}
		Ok(images)
	}
}

pub(crate) fn series_tag(key: &TaggedKey) -> Option<u8> {
	match key {
		TaggedKey::SeriesRow(key) => key.variant_tag,
		TaggedKey::PartitionedSeriesRow(key) => key.variant_tag,
		_ => None,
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
	let (image_columns, pre_columns) = build_image_columns(&system, &fields, &pre)?;
	check_pre_count(&posts, &pre)?;
	let assembly = RowAssembly {
		system: &system,
		dictionary_fields: &dictionary_fields,
	};
	let rows = build_rows(&assembly, posts, pre)?;
	let images = ImageRows {
		layout: RowLayout::new(image_columns),
		pre: pre_columns.map(RowLayout::new),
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
	dictionary_fields: &'a [DictionaryField<'a>],
}

type Overlay = SmallVec<[Value; OVERLAY_INLINE_CAP]>;

impl RowAssembly<'_> {
	fn build_row(&self, post: Image, pre: Option<Image>) -> Result<Row, ValueError> {
		let mut overlay = Overlay::new();
		self.push_system(&post, &mut overlay);
		self.push_entries(&post, &mut overlay)?;
		if let Some(pre) = &pre {
			self.push_entries(pre, &mut overlay)?;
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

pub(crate) fn run_returning(
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
	plan: &QueryPlan,
	images: ImageRows,
	identity: IdentityId,
	statement: &StatementContext,
) -> Result<Variable, ValueError> {
	let rows = Arc::new(images.rows);
	let post_layout = Arc::new(images.layout);
	let pre = match images.pre {
		Some(layout) => ImageRowsHalf {
			layout: Arc::new(layout),
			rows: rows.clone(),
		},
		None => ImageRowsHalf {
			layout: post_layout.clone(),
			rows: Arc::new(Vec::new()),
		},
	};
	let returning = ReturningRows {
		post: ImageRowsHalf {
			layout: post_layout,
			rows,
		},
		pre,
	};
	let mut context = QueryContext {
		services: services.clone(),
		source: None,
		batch_size: services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
		params: Params::None,
		symbols: symbols.clone(),
		identity,
		memory: query_budget(services),
		statement: *statement,
		io: None,
		returning: Some(Arc::new(returning)),
	};
	let mut node = compile(plan.clone(), txn, Arc::new(context.clone()))?;
	let mut drain = Drain::default();
	if drain.fill(&mut node, txn, &mut context)?.is_some() {
		return internal_err!("a RETURNING pipeline waited on rows that are already written");
	}
	let layout = Arc::new(node.layout().clone());
	Ok(Variable::rows(layout, Arc::new(drain.take())))
}

#[cfg(test)]
mod tests;
