// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, HashMap, HashSet},
	sync::Arc,
};

use reifydb_codec::row::{
	bytes::EncodedBytes,
	envelope::{Envelope, EnvelopeBuilder},
	layout::{LayoutColumn, RowLayout},
	pod::EncodedPodRow,
	shape::{RowFamily, RowShape, RowShapeField},
	view::{Row, RowSlot},
};
use reifydb_core::{
	interface::{catalog::flow::OperatorId, change::Diff},
	internal_err,
	metrics::heap::HeapSize,
};
use reifydb_macro::operator_state;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		enum_variant::EnumVariant,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

mod apply;
mod host;
mod state;

#[operator_state]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, HeapSize)]
struct RowAge {
	created_at: DateTime,
	row: RowNumber,
}

impl RowAge {
	fn of(created_at: Option<DateTime>, row: RowNumber) -> Result<Self, ValueError> {
		let Some(created_at) = created_at else {
			return internal_err!(
				"row {:?} reached take without a {}",
				row,
				SystemColumn::CreatedAt.name()
			);
		};
		Ok(Self {
			created_at,
			row,
		})
	}
}

#[operator_state]
#[derive(Debug, Clone, Default, HeapSize)]
pub(crate) struct TakeState {
	by_age: BTreeMap<RowAge, RowNumber>,
	by_row: HashMap<RowNumber, (RowAge, usize, bool)>,
	candidates_by_age: BTreeMap<RowAge, RowNumber>,
	candidates_by_row: HashMap<RowNumber, (RowAge, usize, bool)>,
}

impl TakeState {
	fn holds(&self, row: &RowNumber) -> bool {
		self.by_row.contains_key(row) || self.candidates_by_row.contains_key(row)
	}
}

pub(crate) struct TakeRows {
	stored: HashSet<RowNumber>,
	fresh: HashMap<RowNumber, EncodedBytes>,
}

impl TakeRows {
	fn of(state: &TakeState) -> Self {
		Self {
			stored: state.by_row.keys().chain(state.candidates_by_row.keys()).copied().collect(),
			fresh: HashMap::new(),
		}
	}
}

pub struct TakePlan {
	parent_layout: Option<RowLayout>,
	input_layout: Option<RowLayout>,
	operator: OperatorId,
	limit: usize,
}

pub struct TakeOperator {
	plan: TakePlan,
	shape: Option<(Vec<(String, TypeSpec)>, RowShape)>,
}

pub(crate) fn stored_type(column: &LayoutColumn, rows: &[Row]) -> Result<TypeSpec, ValueError> {
	let declared = TypeSpec {
		value_type: match &column.field_type.value_type {
			ValueType::Enum(_) => ValueType::Utf8,
			value_type => value_type.clone(),
		},
		optional: column.field_type.optional,
	};
	if declared.value_type != ValueType::Any {
		return Ok(declared);
	}
	let mut found: Option<ValueType> = None;
	let mut optional = false;
	for row in rows {
		match stored_value(row.value(column.slot)) {
			Value::None {
				..
			} => optional = true,
			value => {
				let value_type = value.get_type();
				match &found {
					None => found = Some(value_type),
					Some(known) if *known == value_type => {}
					Some(known) => {
						return internal_err!(
							"column {} declared any holds {} and {} values",
							column.name,
							known,
							value_type
						);
					}
				}
			}
		}
	}
	Ok(match found {
		None => declared,
		Some(found) => TypeSpec {
			value_type: found,
			optional,
		},
	})
}

pub(crate) fn stored_constraint(stored: &TypeSpec) -> TypeConstraint {
	TypeConstraint::of(stored.value_type.clone()).optional_if(stored.optional)
}

pub(crate) fn stored_value(value: Value) -> Value {
	match value {
		Value::Enum(variant, _) => Value::Utf8(variant.variant),
		other => other,
	}
}

pub(crate) fn enum_value(value: Value, value_type: Option<&ValueType>) -> Value {
	match (value, value_type) {
		(Value::Utf8(variant), Some(ValueType::Enum(r#enum))) => {
			Value::Enum(EnumVariant::new(r#enum.name(), variant), *r#enum)
		}
		(
			Value::None {
				..
			},
			Some(inner @ ValueType::Enum(_)),
		) => Value::none_of(inner.clone()),
		(value, _) => value,
	}
}

pub(crate) fn enum_columns(layout: Option<&RowLayout>) -> Vec<(String, ValueType)> {
	let Some(layout) = layout else {
		return Vec::new();
	};
	layout.user_columns()
		.filter_map(|column| match &column.field_type.value_type {
			value_type @ ValueType::Enum(_) => Some((column.name.clone(), value_type.clone())),
			_ => None,
		})
		.collect()
}

pub(crate) fn system_slot(layout: &RowLayout, column: SystemColumn) -> Option<RowSlot> {
	layout.columns().iter().find(|found| found.name == column.name()).map(|found| found.slot)
}

pub(crate) fn none_of(column: &LayoutColumn) -> Value {
	Value::none_of(column.field_type.value_type.clone())
}

pub(crate) fn row_numbers_of(layout: &RowLayout, rows: &[Row]) -> Result<Vec<RowNumber>, ValueError> {
	let Some(slot) = system_slot(layout, SystemColumn::RowNumbers) else {
		return internal_err!("rows carry no {}", SystemColumn::RowNumbers.name());
	};
	rows.iter()
		.map(|row| match row.value(slot) {
			Value::Uint64(number) => Ok(RowNumber(number)),
			other => internal_err!("a row number holds {}", other.get_type()),
		})
		.collect()
}

fn datetime_at(row: &Row, slot: Option<RowSlot>) -> Option<DateTime> {
	match slot.map(|slot| row.value(slot)) {
		Some(Value::DateTime(at)) => Some(at),
		_ => None,
	}
}

pub(crate) struct TakeInput {
	layout: RowLayout,
	rows: Arc<[Row]>,
	columns: Vec<(String, TypeSpec, RowSlot)>,
}

impl TakeInput {
	pub(crate) fn new(layout: RowLayout, rows: Arc<[Row]>) -> Result<Self, ValueError> {
		let columns = layout
			.user_columns()
			.map(|column| Ok((column.name.clone(), stored_type(column, &rows)?, column.slot)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			layout,
			rows,
			columns,
		})
	}

	fn len(&self) -> usize {
		self.rows.len()
	}

	fn row_numbers(&self) -> Result<Vec<RowNumber>, ValueError> {
		row_numbers_of(&self.layout, &self.rows)
	}

	fn created(&self) -> Vec<Option<DateTime>> {
		let slot = system_slot(&self.layout, SystemColumn::CreatedAt);
		self.rows.iter().map(|row| datetime_at(row, slot)).collect()
	}
}

fn row_shape_for(cache: &mut Option<(Vec<(String, TypeSpec)>, RowShape)>, input: &TakeInput) -> RowShape {
	let key: Vec<(String, TypeSpec)> =
		input.columns.iter().map(|(name, typ, _)| (name.clone(), typ.clone())).collect();
	if let Some((known, shape)) = cache.as_ref()
		&& *known == key
	{
		return shape.clone();
	}
	let fields: Vec<RowShapeField> =
		key.iter().map(|(name, typ)| RowShapeField::new(name.clone(), stored_constraint(typ))).collect();
	let shape = RowShape::new(RowFamily::Pod, fields);
	*cache = Some((key, shape.clone()));
	shape
}

fn encode_take_rows(shape: &RowShape, input: &TakeInput) -> Result<Vec<EncodedBytes>, ValueError> {
	let created = system_slot(&input.layout, SystemColumn::CreatedAt);
	let updated = system_slot(&input.layout, SystemColumn::UpdatedAt);
	let time = system_slot(&input.layout, SystemColumn::Time);
	input.rows
		.iter()
		.zip(input.row_numbers()?)
		.map(|(row, row_number)| {
			let values: Vec<Value> =
				input.columns.iter().map(|(_, _, slot)| stored_value(row.value(*slot))).collect();
			let mut body = shape.allocate_pod();
			shape.set_values(&mut body, &values);
			let Some(created_at) = datetime_at(row, created) else {
				return internal_err!(
					"row {:?} reached take without a {}",
					row_number,
					SystemColumn::CreatedAt.name()
				);
			};
			let Some(updated_at) = datetime_at(row, updated) else {
				return internal_err!(
					"row {:?} reached take without a {}",
					row_number,
					SystemColumn::UpdatedAt.name()
				);
			};
			let mut envelope = EnvelopeBuilder::new().created_at(created_at).updated_at(updated_at);
			if let Some(time) = datetime_at(row, time) {
				envelope = envelope.time(time);
			}
			Ok(envelope.build(body.freeze().as_slice()).into_bytes())
		})
		.collect()
}

fn decode_take_row(
	shape: &RowShape,
	output: &RowLayout,
	row_number: RowNumber,
	encoded: &EncodedBytes,
) -> Result<Row, ValueError> {
	let envelope = Envelope::try_view(EncodedPodRow::view(encoded))?;
	let body = envelope.body();
	let values = output
		.columns()
		.iter()
		.map(|column| {
			Ok(match SystemColumn::from_name(&column.name) {
				Some(SystemColumn::RowNumbers) => Value::Uint64(row_number.0),
				Some(SystemColumn::CreatedAt) => match envelope.created_at() {
					Some(at) => Value::DateTime(at),
					None => return internal_err!("a stored take row carries no {}", column.name),
				},
				Some(SystemColumn::UpdatedAt) => match envelope.updated_at() {
					Some(at) => Value::DateTime(at),
					None => return internal_err!("a stored take row carries no {}", column.name),
				},
				Some(SystemColumn::Time) => match envelope.time() {
					Some(time) => Value::DateTime(time),
					None => none_of(column),
				},
				Some(_) => none_of(column),
				None => match shape.fields().iter().position(|field| field.name == column.name) {
					Some(index) => enum_value(
						match shape.get_value(body, index) {
							Value::None {
								..
							} => Value::none_of(shape.fields()[index].constraint.get_type()),
							value => value,
						},
						Some(&column.field_type.value_type),
					),
					None => none_of(column),
				},
			})
		})
		.collect::<Result<_, ValueError>>()?;
	Ok(Row::new(Default::default(), values))
}

fn is_timed(encoded: &EncodedBytes) -> Result<bool, ValueError> {
	Ok(Envelope::try_view(EncodedPodRow::view(encoded))?.time().is_some())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
	Insert,
	Update,
	Remove,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
	Input,
	Stored {
		timed: bool,
	},
}

struct Group {
	kind: Kind,
	source: Source,
	indices: Vec<usize>,
	stored: Vec<(RowNumber, Option<EncodedBytes>)>,
}

pub(crate) struct Output {
	shape: RowShape,
	pre: Arc<[Row]>,
	post: Arc<[Row]>,
	epochs: Vec<Vec<Group>>,
	seen: HashSet<RowNumber>,
}

impl Output {
	fn new(shape: RowShape, pre: Arc<[Row]>, post: Arc<[Row]>) -> Self {
		Self {
			shape,
			pre,
			post,
			epochs: vec![Vec::new()],
			seen: HashSet::new(),
		}
	}

	fn unread(&self) -> impl Iterator<Item = RowNumber> + '_ {
		self.epochs
			.iter()
			.flatten()
			.flat_map(|group| group.stored.iter())
			.filter(|(_, encoded)| encoded.is_none())
			.map(|(row, _)| *row)
	}

	fn input(&mut self, kind: Kind, row_number: RowNumber, row_idx: usize) {
		self.group(kind, Source::Input, row_number).indices.push(row_idx);
	}

	fn stored(&mut self, kind: Kind, row_number: RowNumber, timed: bool, encoded: Option<EncodedBytes>) {
		let source = Source::Stored {
			timed,
		};
		self.group(kind, source, row_number).stored.push((row_number, encoded));
	}

	fn group(&mut self, kind: Kind, source: Source, row_number: RowNumber) -> &mut Group {
		if !self.seen.insert(row_number) {
			self.seen.clear();
			self.seen.insert(row_number);
			self.epochs.push(Vec::new());
		}
		let epoch = self.epochs.last_mut().unwrap();
		match epoch.iter().position(|group| group.kind == kind && group.source == source) {
			Some(index) => &mut epoch[index],
			None => {
				epoch.push(Group {
					kind,
					source,
					indices: Vec::new(),
					stored: Vec::new(),
				});
				epoch.last_mut().unwrap()
			}
		}
	}

	fn finish(
		self,
		loaded: &HashMap<RowNumber, EncodedBytes>,
		output_layout: &RowLayout,
		output_diffs: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let pick = |rows: &[Row], indices: &[usize]| -> Vec<Row> {
			indices.iter().map(|&at| rows[at].clone()).collect()
		};
		for group in self.epochs.into_iter().flatten() {
			match (group.kind, group.source) {
				(Kind::Insert, Source::Input) => {
					let mut indices = group.indices;
					indices.sort_unstable();
					output_diffs.push(Diff::insert(pick(&self.post, &indices)))
				}
				(Kind::Remove, Source::Input) => {
					output_diffs.push(Diff::remove(pick(&self.pre, &group.indices)))
				}
				(Kind::Update, _) => output_diffs.push(Diff::update(
					pick(&self.pre, &group.indices),
					pick(&self.post, &group.indices),
				)),
				(
					kind,
					Source::Stored {
						..
					},
				) => {
					let mut stored = Vec::with_capacity(group.stored.len());
					for (row, encoded) in group.stored {
						let encoded = match encoded {
							Some(encoded) => encoded,
							None => match loaded.get(&row) {
								Some(encoded) => encoded.clone(),
								None => {
									return internal_err!(
										"a stored take row was emitted without its bytes"
									);
								}
							},
						};
						stored.push(decode_take_row(
							&self.shape,
							output_layout,
							row,
							&encoded,
						)?);
					}
					if self.shape.field_count() > 0 {
						output_diffs.push(match kind {
							Kind::Insert => Diff::insert(stored),
							_ => Diff::remove(stored),
						});
					}
				}
			}
		}
		Ok(())
	}
}

impl TakeOperator {
	pub fn new(parent_layout: Option<RowLayout>, operator: OperatorId, limit: usize) -> Self {
		Self {
			plan: TakePlan {
				input_layout: parent_layout.clone(),
				parent_layout,
				operator,
				limit,
			},
			shape: None,
		}
	}

	pub fn with_input_layout(mut self, input_layout: Option<RowLayout>) -> Self {
		self.plan.input_layout = input_layout;
		self
	}

	pub(crate) fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(self.plan.parent_layout.clone())
	}
}

#[cfg(test)]
mod tests;
