// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, mem::take};

use reifydb_codec::{
	key::serializer::KeySerializer,
	row::{
		layout::RowLayout,
		view::{Row, RowSlot},
	},
};
use reifydb_core::{
	error::diagnostic::operation::distinct_key_unkeyable, interface::change::Diff,
	key::operator::state::group::GroupId, value::key::extend_key,
};
use reifydb_rql_evaluate::tree::row::RowExpr;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	util::hash::{Hash128, xxh3_128},
	value::{
		Value,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::operator::{
	distinct::{
		operator::DistinctPlan,
		state::{DistinctLayout, DistinctState, SerializedRow},
	},
	host::HostContext,
	take::{enum_value, none_of, row_numbers_of, stored_type, stored_value, system_slot},
};

mod apply;

const CARRIED_SYSTEM_COLUMNS: [SystemColumn; 3] =
	[SystemColumn::CreatedAt, SystemColumn::UpdatedAt, SystemColumn::Time];

fn ensure_distinct_keyable(name: &str, ty: &ValueType) -> Result<(), ValueError> {
	if !ty.is_scalar() {
		return Err(error!(distinct_key_unkeyable(Fragment::internal(name), ty.clone())));
	}
	Ok(())
}

fn ensure_values_keyable(name: &str, declared: &ValueType, values: &[Value]) -> Result<(), ValueError> {
	if *declared != ValueType::Any {
		return ensure_distinct_keyable(name, declared);
	}
	for value in values {
		if !matches!(value, Value::None { .. }) {
			ensure_distinct_keyable(name, &value.get_type())?;
		}
	}
	Ok(())
}

fn row_hashes(
	keys: &[(String, ValueType, ValueType, Vec<Value>)],
	row_count: usize,
) -> Result<Vec<Hash128>, ValueError> {
	for (name, _, ty, values) in keys {
		ensure_values_keyable(name, ty, values)?;
	}
	let mut rows: Vec<KeySerializer> = (0..row_count).map(|_| KeySerializer::new()).collect();
	for (_, declared, ty, values) in keys {
		for (row, value) in rows.iter_mut().zip(values) {
			let key_type = if value.is_none() && *declared == ValueType::Any {
				&ValueType::Any
			} else {
				ty
			};
			extend_key(row, value, key_type)?;
		}
	}
	Ok(rows.into_iter().map(|row| xxh3_128(row.to_encoded_key().as_bytes())).collect())
}

pub(crate) struct Side<'a> {
	rows: &'a [Row],
	layout: RowLayout,
	stored: Vec<(String, TypeSpec, RowSlot)>,
}

impl<'a> Side<'a> {
	pub(crate) fn new(layout: RowLayout, rows: &'a [Row]) -> Result<Self, ValueError> {
		let stored = layout
			.user_columns()
			.map(|column| Ok((column.name.clone(), stored_type(column, rows)?, column.slot)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(Self {
			rows,
			layout,
			stored,
		})
	}

	pub(crate) fn layout(&self) -> &RowLayout {
		&self.layout
	}

	pub(crate) fn len(&self) -> usize {
		self.rows.len()
	}

	pub(crate) fn columns(&self) -> Vec<(String, TypeSpec)> {
		self.stored.iter().map(|(name, typ, _)| (name.clone(), typ.clone())).collect()
	}

	pub(crate) fn row_numbers(&self) -> Result<Vec<RowNumber>, ValueError> {
		row_numbers_of(&self.layout, self.rows)
	}

	pub(crate) fn encode(
		&self,
		layout: &DistinctLayout,
		numbers: &[RowNumber],
	) -> Result<Vec<SerializedRow>, ValueError> {
		let stamps: Vec<Option<RowSlot>> =
			CARRIED_SYSTEM_COLUMNS.iter().map(|column| system_slot(&self.layout, *column)).collect();
		self.rows
			.iter()
			.zip(numbers)
			.map(|(row, number)| {
				let values: Vec<Value> =
					self.stored.iter().map(|(_, _, slot)| stored_value(row.value(*slot))).collect();
				let times = [0, 1, 2].map(|at| match stamps[at].map(|slot| row.value(slot)) {
					Some(Value::DateTime(at)) => Some(at),
					_ => None,
				});
				layout.encode(*number, &values, times)
			})
			.collect()
	}

	fn emit(&self, output: &RowLayout, index: usize, number: RowNumber) -> Row {
		let row = &self.rows[index];
		Row::new(
			Default::default(),
			output.columns()
				.iter()
				.map(|column| match SystemColumn::from_name(&column.name) {
					Some(SystemColumn::RowNumbers) => Value::Uint64(number.0),
					_ => match self.layout.columns().iter().find(|found| found.name == column.name)
					{
						Some(found) => row.value(found.slot),
						None => none_of(column),
					},
				})
				.collect(),
		)
	}
}

fn emit_stored(layout: &DistinctLayout, output: &RowLayout, row: &SerializedRow, number: RowNumber) -> Row {
	let values = layout.decode(row);
	let [created_at, updated_at, time] = row.stamps();
	Row::new(
		Default::default(),
		output.columns()
			.iter()
			.map(|column| match SystemColumn::from_name(&column.name) {
				Some(SystemColumn::RowNumbers) => Value::Uint64(number.0),
				Some(SystemColumn::CreatedAt) => created_at.clone(),
				Some(SystemColumn::UpdatedAt) => updated_at.clone(),
				Some(SystemColumn::Time) => time.clone(),
				Some(_) => none_of(column),
				None => match layout.position(&column.name) {
					Some(index) => {
						enum_value(values[index].clone(), Some(&column.field_type.value_type))
					}
					None => none_of(column),
				},
			})
			.collect(),
	)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
	Insert,
	Update,
	Remove,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
	Absent,
	Pre,
	Post,
	Stored,
}

enum Cell {
	Pre(usize),
	Post(usize),
	Stored(SerializedRow),
}

impl Cell {
	fn source(&self) -> Source {
		match self {
			Cell::Pre(_) => Source::Pre,
			Cell::Post(_) => Source::Post,
			Cell::Stored(_) => Source::Stored,
		}
	}
}

fn source_of(cell: &Option<Cell>) -> Source {
	cell.as_ref().map_or(Source::Absent, Cell::source)
}

struct Group {
	kind: Kind,
	pre: Vec<Cell>,
	post: Vec<Cell>,
	numbers: Vec<u64>,
}

struct Output<'a> {
	pre: &'a Side<'a>,
	post: &'a Side<'a>,
	output: &'a RowLayout,
	epochs: Vec<Vec<Group>>,
	seen: HashSet<RowNumber>,
}

impl<'a> Output<'a> {
	fn new(pre: &'a Side<'a>, post: &'a Side<'a>, output: &'a RowLayout) -> Self {
		Self {
			pre,
			post,
			output,
			epochs: vec![Vec::new()],
			seen: HashSet::new(),
		}
	}

	fn insert(&mut self, stable_rn: RowNumber, post: Cell) {
		self.push(Kind::Insert, stable_rn, None, Some(post));
	}

	fn update(&mut self, stable_rn: RowNumber, pre: Cell, post: Cell) {
		self.push(Kind::Update, stable_rn, Some(pre), Some(post));
	}

	fn remove(&mut self, stable_rn: RowNumber, pre: Cell) {
		self.push(Kind::Remove, stable_rn, Some(pre), None);
	}

	fn push(&mut self, kind: Kind, stable_rn: RowNumber, pre: Option<Cell>, post: Option<Cell>) {
		if !self.seen.insert(stable_rn) {
			self.seen.clear();
			self.seen.insert(stable_rn);
			self.epochs.push(Vec::new());
		}
		let (pre_source, post_source) = (source_of(&pre), source_of(&post));
		let epoch = self.epochs.last_mut().unwrap();
		let index = epoch.iter().position(|group| {
			group.kind == kind
				&& group.pre.first().map_or(Source::Absent, Cell::source) == pre_source
				&& group.post.first().map_or(Source::Absent, Cell::source) == post_source
		});
		let group = match index {
			Some(index) => &mut epoch[index],
			None => {
				epoch.push(Group {
					kind,
					pre: Vec::new(),
					post: Vec::new(),
					numbers: Vec::new(),
				});
				epoch.last_mut().unwrap()
			}
		};
		group.pre.extend(pre);
		group.post.extend(post);
		group.numbers.push(stable_rn.0);
	}

	fn side(&self, layout: &DistinctLayout, cells: Vec<Cell>, numbers: &[u64]) -> Vec<Row> {
		cells.into_iter()
			.zip(numbers)
			.map(|(cell, number)| match cell {
				Cell::Pre(row) => self.pre.emit(self.output, row, RowNumber(*number)),
				Cell::Post(row) => self.post.emit(self.output, row, RowNumber(*number)),
				Cell::Stored(row) => emit_stored(layout, self.output, &row, RowNumber(*number)),
			})
			.collect()
	}

	fn finish(mut self, layout: &DistinctLayout) -> Vec<Diff> {
		let mut diffs = Vec::new();
		for group in take(&mut self.epochs).into_iter().flatten() {
			let diff = match group.kind {
				Kind::Insert => Diff::insert(self.side(layout, group.post, &group.numbers)),
				Kind::Update => Diff::update(
					self.side(layout, group.pre, &group.numbers),
					self.side(layout, group.post, &group.numbers),
				),
				Kind::Remove => Diff::remove(self.side(layout, group.pre, &group.numbers)),
			};
			diffs.push(diff);
		}
		diffs
	}
}

impl DistinctPlan {
	fn stable_row_numbers(
		host: &mut dyn HostContext,
		state: &mut DistinctState,
		groups: &[GroupId],
	) -> Result<Vec<(RowNumber, bool)>, ValueError> {
		if groups.iter().any(|group| state.withdrawn.contains(group)) {
			let withdrawn: Vec<GroupId> = state.withdrawn.drain(..).collect();
			host.remove_row_number_for_group(&withdrawn)?;
		}
		host.get_or_create_row_numbers_for_groups(groups)
	}

	pub(crate) fn compute_hashes(
		&self,
		side: &Side,
		bound: Option<&[RowExpr]>,
		statement: &StatementContext,
	) -> Result<Vec<Hash128>, ValueError> {
		let row_count = side.len();
		if row_count == 0 {
			return Ok(Vec::new());
		}

		let keys: Vec<(String, ValueType, ValueType, Vec<Value>)> = match bound {
			None => side
				.layout
				.user_columns()
				.zip(side.stored.iter())
				.map(|(column, (name, typ, slot))| {
					(
						name.clone(),
						column.field_type.value_type.clone(),
						typ.value_type.clone(),
						side.rows.iter().map(|row| row.value(*slot)).collect(),
					)
				})
				.collect(),
			Some(exprs) => exprs
				.iter()
				.map(|expr| {
					let values = side
						.rows
						.iter()
						.map(|row| expr.eval(row, statement))
						.collect::<Result<Vec<_>, ValueError>>()?;
					let typ = expr.field_type()?.value_type;
					Ok((expr.name().to_string(), typ.clone(), typ, values))
				})
				.collect::<Result<_, ValueError>>()?,
		};
		row_hashes(&keys, row_count)
	}
}
