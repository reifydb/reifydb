// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Display, ptr};

use reifydb_codec::row::{
	layout::RowLayout,
	shape::{RowFamily, RowShape, RowShapeField},
	view::{Row, RowSlot},
	wire::{encode_shape, encode_values_row},
};
use reifydb_model::{
	error::diagnostic::flow::external::extern_column_type_unsupported,
	interface::{
		catalog::object::ObjectId,
		change::{Change, ChangeOrigin, Diff},
	},
	internal_error,
};
use reifydb_value::{
	error,
	error::ValueError,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		dictionary::DictionaryId,
		diff_type::DiffType,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use tracing::instrument;

use crate::{
	common::extern_c::wire::buffer::ExternCBuffer,
	error::SdkError,
	flow::{
		extern_c::wire::change::{ExternCChange, ExternCDiff, ExternCOrigin, ExternCRows},
		operator::extern_c::binding::arena::Arena,
	},
};

pub struct InputShapes {
	layout: RowLayout,
	border: RowLayout,
	slotted: bool,
	user: Vec<usize>,
	stored_order: bool,
	row_numbers: Option<usize>,
	time: Option<usize>,
	dictionaries: Vec<u64>,
	shape: RowShape,
	shape_bytes: Vec<u8>,
	stored: StoredShapes,
}

impl InputShapes {
	pub fn new(layout: RowLayout, id_types: &HashMap<DictionaryId, ValueType>) -> Result<Self, ValueError> {
		let user: Vec<usize> = layout
			.columns()
			.iter()
			.enumerate()
			.filter(|(_, column)| SystemColumn::from_name(&column.name).is_none())
			.map(|(position, _)| position)
			.collect();
		let stored_order = user.iter().enumerate().all(|(index, &position)| {
			matches!(layout.columns()[position].slot, RowSlot::Base { base: 0, index: field } if usize::from(field) == index)
		});
		let row_numbers = layout.position(SystemColumn::RowNumbers.name());
		let time = layout.position(SystemColumn::Time.name());
		let border = RowLayout::overlay(
			layout.columns().iter().map(|column| (column.name.clone(), column.field_type.clone())),
		)?;
		let slotted = layout.columns().iter().any(|column| !matches!(column.slot, RowSlot::Overlay(_)));
		let mut fields = Vec::with_capacity(user.len());
		let mut dictionaries = Vec::with_capacity(user.len());
		for &position in &user {
			let column = &layout.columns()[position];
			fields.push(RowShapeField::new(
				column.name.clone(),
				field_constraint(&column.name, &column.field_type, id_types)?,
			));
			dictionaries.push(column.field_type.dictionary_id.map_or(0, |id| id.0));
		}
		let shape = RowShape::new(RowFamily::Operator, fields);
		let shape_bytes = encode_shape(&shape).map_err(encode_error)?;
		Ok(Self {
			layout,
			border,
			slotted,
			user,
			stored_order,
			row_numbers,
			time,
			dictionaries,
			shape,
			shape_bytes,
			stored: StoredShapes::new(),
		})
	}

	fn stored_index(&mut self, stored: &RowShape) -> Result<Option<usize>, ValueError> {
		let stored_order = self.stored_order;
		let user = self.user.len();
		let shape = &self.shape;
		self.stored.index_of(stored, |stored| {
			stored_order
				&& stored.field_count() == user
				&& stored.fields().iter().zip(shape.fields()).all(|(stored, layout)| {
					stored.name == layout.name
						&& stored.constraint.get_type() == layout.constraint.get_type()
				})
		})
	}
}

pub struct StoredShapes {
	matching: Vec<(RowShape, Vec<u8>)>,
	rejected: Vec<RowShape>,
}

impl StoredShapes {
	pub fn new() -> Self {
		Self {
			matching: Vec::new(),
			rejected: Vec::new(),
		}
	}

	pub fn index_of(
		&mut self,
		stored: &RowShape,
		accept: impl FnOnce(&RowShape) -> bool,
	) -> Result<Option<usize>, ValueError> {
		if let Some(index) = self.matching.iter().position(|(known, _)| known == stored) {
			return Ok(Some(index));
		}
		if self.rejected.contains(stored) {
			return Ok(None);
		}
		if !accept(stored) {
			self.rejected.push(stored.clone());
			return Ok(None);
		}
		self.matching.push((stored.clone(), encode_shape(stored).map_err(encode_error)?));
		Ok(Some(self.matching.len() - 1))
	}

	pub fn encoded(&self, index: usize) -> &[u8] {
		&self.matching[index].1
	}
}

pub fn field_constraint(
	name: &str,
	field_type: &FieldType,
	id_types: &HashMap<DictionaryId, ValueType>,
) -> Result<TypeConstraint, ValueError> {
	let optional = field_type.optional;
	Ok(match field_type.value_type.clone() {
		ValueType::Enum(_) => TypeConstraint::of(ValueType::Utf8).optional_if(optional),
		ValueType::DictionaryId(decoded) => {
			let dictionary = field_type.dictionary_id.ok_or_else(|| {
				internal_error!("column {} is a dictionary id with no dictionary", name)
			})?;
			let id_type = id_types.get(&dictionary).cloned().ok_or_else(|| {
				internal_error!("dictionary {:?} of column {} has no id type", dictionary, name)
			})?;
			TypeConstraint::dictionary(dictionary, id_type, decoded.spec()).optional_if(optional)
		}
		ValueType::Digest {
			..
		}
		| ValueType::List(_)
		| ValueType::Record(_)
		| ValueType::Tuple(_) => return Err(error!(extern_column_type_unsupported(name, field_type.value_type.clone()))),
		value_type => TypeConstraint::of(value_type).optional_if(optional),
	})
}

fn corrupt_system_cell(column: SystemColumn, found: &Value) -> ValueError {
	SdkError::InvalidInput(format!("system column {} cannot hold {found:?}", column.name())).into()
}

fn encode_error(err: impl Display) -> ValueError {
	SdkError::Other(err.to_string()).into()
}

impl Arena {
	#[instrument(name = "flow::marshal::change", level = "trace", skip_all, fields(diff_count = change.diffs.len()))]
	pub fn marshal_change(
		&mut self,
		change: &Change,
		shapes: &mut InputShapes,
	) -> Result<ExternCChange, ValueError> {
		let rows = change.diffs.iter().flat_map(diff_sides).flatten().flat_map(|rows| rows.iter());
		let stored = stored_shape(rows, shapes)?;
		let shape_bytes = match stored {
			Some(index) => shapes.stored.encoded(index),
			None => &shapes.shape_bytes,
		};
		let shape = ExternCBuffer {
			ptr: self.copy_bytes(shape_bytes),
			len: shape_bytes.len(),
			cap: 0,
		};
		let dictionaries = self.alloc(shapes.dictionaries.len() * size_of::<u64>()) as *mut u64;
		// SAFETY: `alloc` reserved `dictionaries.len()` u64 slots at alignment 8 when non-empty, and
		// the copy writes exactly that many from the separate `shapes` vector.
		unsafe {
			if !dictionaries.is_null() {
				ptr::copy_nonoverlapping(
					shapes.dictionaries.as_ptr(),
					dictionaries,
					shapes.dictionaries.len(),
				);
			}
		}
		let diffs_count = change.diffs.len();
		let diffs = self.alloc(diffs_count * size_of::<ExternCDiff>()) as *mut ExternCDiff;
		for (index, diff) in change.diffs.iter().enumerate() {
			let marshalled = self.marshal_diff(diff, shapes, stored.is_some())?;
			// SAFETY: `alloc` reserved `diffs_count` ExternCDiff slots at alignment 8, and
			// `index < diffs_count`; ExternCDiff is Copy, so the store drops nothing.
			unsafe { diffs.add(index).write(marshalled) };
		}
		Ok(ExternCChange {
			origin: marshal_origin(&change.origin),
			diff_count: diffs_count,
			diffs,
			version: change.version.source.0,
			changed_at: change.changed_at.to_nanos(),
			shape,
			field_dictionaries: dictionaries,
		})
	}

	#[instrument(name = "flow::marshal::diff", level = "trace", skip_all)]
	fn marshal_diff(&mut self, diff: &Diff, shapes: &InputShapes, stored: bool) -> Result<ExternCDiff, ValueError> {
		let [pre, post] = diff_sides(diff);
		let diff_type = match diff {
			Diff::Insert {
				..
			} => DiffType::Insert,
			Diff::Update {
				..
			} => DiffType::Update,
			Diff::Remove {
				..
			} => DiffType::Remove,
		};
		Ok(ExternCDiff {
			diff_type,
			pre: self.marshal_rows(pre, shapes, stored)?,
			post: self.marshal_rows(post, shapes, stored)?,
		})
	}

	fn marshal_rows(
		&mut self,
		rows: Option<&[Row]>,
		shapes: &InputShapes,
		stored: bool,
	) -> Result<ExternCRows, ValueError> {
		let Some(rows) = rows.filter(|rows| !rows.is_empty()) else {
			return Ok(ExternCRows::empty());
		};
		let count = rows.len();
		let layout = match shapes.slotted && rows[0].bases().is_empty() {
			true => &shapes.border,
			false => &shapes.layout,
		};
		let buffers = self.alloc(count * size_of::<ExternCBuffer>()) as *mut ExternCBuffer;
		for (index, row) in rows.iter().enumerate() {
			let buffer = match stored {
				true => {
					let bytes = row.bases()[0].bytes().as_slice();
					ExternCBuffer {
						ptr: bytes.as_ptr(),
						len: bytes.len(),
						cap: 0,
					}
				}
				false => {
					let encoded =
						encode_values_row(&shapes.shape, &user_values(row, shapes, layout))
							.map_err(encode_error)?;
					ExternCBuffer {
						ptr: self.copy_bytes(&encoded),
						len: encoded.len(),
						cap: 0,
					}
				}
			};
			// SAFETY: `alloc` reserved `count` ExternCBuffer slots at alignment 8 and `index < count`;
			// ExternCBuffer is Copy, so the store drops nothing.
			unsafe { buffers.add(index).write(buffer) };
		}
		let row_numbers = match shapes.row_numbers.map(|position| layout.columns()[position].slot) {
			Some(slot) => {
				let out = self.alloc(count * size_of::<u64>()) as *mut u64;
				for (index, row) in rows.iter().enumerate() {
					let number = match row.value(slot) {
						Value::Uint64(number) => number,
						other => {
							return Err(corrupt_system_cell(
								SystemColumn::RowNumbers,
								&other,
							));
						}
					};
					// SAFETY: `alloc` reserved `count` u64 slots at alignment 8 and `index <
					// count`.
					unsafe { out.add(index).write(number) };
				}
				out as *const u64
			}
			None => ptr::null(),
		};
		let (times, times_defined) = match shapes.time.map(|position| layout.columns()[position].slot) {
			Some(slot) => {
				let out = self.alloc(count * size_of::<DateTime>()) as *mut DateTime;
				let mut defined = vec![0u8; count.div_ceil(8)];
				let mut all_defined = true;
				for (index, row) in rows.iter().enumerate() {
					let time = match row.value(slot) {
						Value::DateTime(time) => Some(time),
						Value::None {
							..
						} => None,
						other => return Err(corrupt_system_cell(SystemColumn::Time, &other)),
					};
					all_defined &= time.is_some();
					if time.is_some() {
						defined[index / 8] |= 1 << (index % 8);
					}
					// SAFETY: `alloc` reserved `count` DateTime slots at alignment 8 and `index <
					// count`; DateTime is Copy, so the store drops nothing.
					unsafe { out.add(index).write(time.unwrap_or(DateTime::from_nanos(0))) };
				}
				let defined = match all_defined {
					true => ExternCBuffer::empty(),
					false => ExternCBuffer {
						ptr: self.copy_bytes(&defined),
						len: defined.len(),
						cap: 0,
					},
				};
				(out as *const i64, defined)
			}
			None => (ptr::null(), ExternCBuffer::empty()),
		};
		Ok(ExternCRows {
			row_count: count,
			rows: buffers,
			row_numbers,
			times,
			times_defined,
		})
	}
}

fn stored_shape<'r>(
	mut rows: impl Iterator<Item = &'r Row>,
	shapes: &mut InputShapes,
) -> Result<Option<usize>, ValueError> {
	let Some(first) = rows.next() else {
		return Ok(None);
	};
	let [base] = first.bases() else {
		return Ok(None);
	};
	let one_shape = rows.all(|row| matches!(row.bases(), [other] if other.shape() == base.shape()));
	if !one_shape {
		return Ok(None);
	}
	shapes.stored_index(base.shape())
}

fn user_values(row: &Row, shapes: &InputShapes, layout: &RowLayout) -> Vec<Value> {
	shapes.user
		.iter()
		.zip(shapes.shape.fields())
		.map(|(&position, field)| {
			let value = row.value(layout.columns()[position].slot);
			match (value, field.constraint.get_type()) {
				(
					value @ Value::None {
						..
					},
					_,
				) => value,
				(Value::Enum(variant, _), _) => Value::Utf8(variant.variant),
				(value @ Value::Any(_), ValueType::Any) => value,
				(value, ValueType::Any) => Value::Any(Box::new(value)),
				(value, _) => value,
			}
		})
		.collect()
}

fn diff_sides(diff: &Diff) -> [Option<&[Row]>; 2] {
	match diff {
		Diff::Insert {
			post,
			..
		} => [None, Some(post)],
		Diff::Update {
			pre,
			post,
			..
		} => [Some(pre), Some(post)],
		Diff::Remove {
			pre,
			..
		} => [Some(pre), None],
	}
}

fn marshal_origin(origin: &ChangeOrigin) -> ExternCOrigin {
	match origin {
		ChangeOrigin::Flow(operator_id) => ExternCOrigin {
			origin: 0,
			id: operator_id.0,
		},
		ChangeOrigin::Object(object_id) => match object_id {
			ObjectId::Table(id) => ExternCOrigin {
				origin: 1,
				id: id.number(),
			},
			ObjectId::View(id) => ExternCOrigin {
				origin: 2,
				id: id.0,
			},
			ObjectId::TableVirtual(id) => ExternCOrigin {
				origin: 3,
				id: id.0,
			},
			ObjectId::RingBuffer(id) => ExternCOrigin {
				origin: 4,
				id: id.number(),
			},
			ObjectId::Dictionary(id) => ExternCOrigin {
				origin: 6,
				id: id.0,
			},
			ObjectId::Series(id) => ExternCOrigin {
				origin: 7,
				id: id.number(),
			},
			ObjectId::Queue(id) => ExternCOrigin {
				origin: 8,
				id: id.0,
			},
		},
	}
}
