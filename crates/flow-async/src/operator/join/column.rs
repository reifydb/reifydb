// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::HashSet, iter::repeat_n, sync::Arc};

use reifydb_codec::row::{
	layout::{RowLayout, names::NameLookup},
	view::{Row, RowSlot},
};
use reifydb_flow::time_domain::JoinTime;
use reifydb_model::common::JoinType;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value, datetime::DateTime, row_number::RowNumber, system_columns::SystemColumn,
		value_type::field::FieldType,
	},
};
use smallvec::SmallVec;

use crate::operator::{
	join::rows::SideRows,
	take::{none_of, system_slot},
};

fn right_names(left: &[&str], right: &[&str], alias: &Option<String>, natural: bool) -> Vec<(usize, String)> {
	let alias = alias.as_deref().unwrap_or("other");
	let left_names = NameLookup::new(left.iter().copied());
	let mut all_names: HashSet<String> = left.iter().map(|name| name.to_string()).collect();
	let mut named = Vec::with_capacity(right.len());
	for (idx, name) in right.iter().enumerate() {
		if natural && left_names.contains(name) {
			continue;
		}
		let prefixed = format!("{}_{}", alias, name);
		let mut final_name = prefixed.clone();
		if all_names.contains(&final_name) {
			let mut counter = 2;
			loop {
				let candidate = format!("{}_{}", prefixed, counter);
				if !all_names.contains(&candidate) {
					final_name = candidate;
					break;
				}
				counter += 1;
			}
		}
		all_names.insert(final_name.clone());
		named.push((idx, final_name));
	}
	named
}

pub(crate) fn joined_layout(
	left: &RowLayout,
	right: &RowLayout,
	alias: &Option<String>,
	natural: bool,
	join_type: JoinType,
	system: impl IntoIterator<Item = SystemColumn>,
) -> Result<RowLayout, ValueError> {
	let left_fields: Vec<_> = left.columns().iter().filter(|column| !column.name.starts_with('#')).collect();
	let right_fields: Vec<_> = right.columns().iter().filter(|column| !column.name.starts_with('#')).collect();
	let left_names: Vec<&str> = left_fields.iter().map(|column| column.name.as_str()).collect();
	let right_names_of: Vec<&str> = right_fields.iter().map(|column| column.name.as_str()).collect();
	let mut columns = Vec::with_capacity(left_fields.len() + right_fields.len());
	for column in &left_fields {
		columns.push((column.name.clone(), column.field_type.clone()));
	}
	for (idx, name) in right_names(&left_names, &right_names_of, alias, natural) {
		let field_type = right_fields[idx].field_type.clone();
		columns.push((
			name,
			match join_type {
				JoinType::Left => optional(field_type),
				JoinType::Inner => field_type,
			},
		));
	}
	RowLayout::overlay(columns)?.with_system_columns(system)
}

fn optional(field_type: FieldType) -> FieldType {
	FieldType {
		optional: true,
		..field_type
	}
}

#[derive(Clone, Copy)]
enum Pick {
	Left(RowSlot),
	Right(RowSlot),
	Number,
	Time(RowSlot),
	None,
}

struct CachedBuilder {
	left: RowLayout,
	right: Option<RowLayout>,
	builder: Arc<JoinedRowsBuilder>,
}

pub(crate) struct JoinedRowsCache {
	alias: Option<String>,
	natural: bool,
	time: JoinTime,
	builders: RefCell<Vec<CachedBuilder>>,
}

impl JoinedRowsCache {
	pub(crate) fn new(alias: Option<String>, natural: bool, time: JoinTime) -> Self {
		Self {
			alias,
			natural,
			time,
			builders: RefCell::new(Vec::new()),
		}
	}

	pub(crate) fn builder(
		&self,
		output: impl FnOnce() -> Result<RowLayout, ValueError>,
		left: &RowLayout,
		right: Option<&RowLayout>,
	) -> Result<Arc<JoinedRowsBuilder>, ValueError> {
		let mut builders = self.builders.borrow_mut();
		if let Some(cached) =
			builders.iter().find(|cached| cached.left == *left && cached.right.as_ref() == right)
		{
			return Ok(cached.builder.clone());
		}
		let builder =
			Arc::new(JoinedRowsBuilder::new(&output()?, left, right, &self.alias, self.natural, self.time));
		builders.push(CachedBuilder {
			left: left.clone(),
			right: right.cloned(),
			builder: builder.clone(),
		});
		Ok(builder)
	}
}

pub(crate) struct JoinedRowsBuilder {
	output: RowLayout,
	picks: Vec<Pick>,
	time: JoinTime,
}

impl JoinedRowsBuilder {
	fn new(
		output: &RowLayout,
		left: &RowLayout,
		right: Option<&RowLayout>,
		alias: &Option<String>,
		natural: bool,
		time: JoinTime,
	) -> Self {
		let left_names: Vec<&str> = left.user_columns().map(|column| column.name.as_str()).collect();
		let right_columns: Vec<_> = right.map(|right| right.user_columns().collect()).unwrap_or_default();
		let right_names_of: Vec<&str> = right_columns.iter().map(|column| column.name.as_str()).collect();
		let named = right_names(&left_names, &right_names_of, alias, natural);
		let named_right = NameLookup::new(named.iter().map(|(_, name)| name.as_str()));
		let picks = output
			.columns()
			.iter()
			.map(|column| match SystemColumn::from_name(&column.name) {
				Some(SystemColumn::RowNumbers) => Pick::Number,
				Some(SystemColumn::Time) => match system_slot(left, SystemColumn::Time) {
					Some(slot) => Pick::Time(slot),
					None => Pick::None,
				},
				Some(other) => match system_slot(left, other) {
					Some(slot) => Pick::Left(slot),
					None => Pick::None,
				},
				None => match left.position(&column.name) {
					Some(index) => Pick::Left(left.columns()[index].slot),
					None => match named_right.first(&column.name) {
						Some(at) => Pick::Right(right_columns[named[at].0].slot),
						None => Pick::None,
					},
				},
			})
			.collect();
		Self {
			output: output.clone(),
			picks,
			time,
		}
	}

	pub(crate) fn join_one_to_many(
		&self,
		row_numbers: &[RowNumber],
		left: &SideRows,
		left_idx: usize,
		right: &SideRows,
	) -> Result<Vec<Row>, ValueError> {
		let right_count = right.num_rows();
		reifydb_assertions! {
			assert_eq!(row_numbers.len(), right_count, "row_numbers must match right row count");
		}
		let left_rows = vec![left_idx; right_count];
		let right_rows: Vec<Option<usize>> = (0..right_count).map(Some).collect();
		Ok(self.assemble(row_numbers, left, &left_rows, Some((right, &right_rows)), &right.times()))
	}

	pub(crate) fn join_many_to_one(
		&self,
		row_numbers: &[RowNumber],
		left: &SideRows,
		right: &SideRows,
		right_idx: usize,
	) -> Result<Vec<Row>, ValueError> {
		let left_count = left.num_rows();
		reifydb_assertions! {
			assert_eq!(row_numbers.len(), left_count, "row_numbers must match left row count");
		}
		let left_rows: Vec<usize> = (0..left_count).collect();
		let right_rows = vec![Some(right_idx); left_count];
		let right_time = right.times().get(right_idx).copied().flatten();
		Ok(self.assemble(
			row_numbers,
			left,
			&left_rows,
			Some((right, &right_rows)),
			&vec![right_time; left_count],
		))
	}

	pub(crate) fn retain_rows(rows: &[Row], keep: &[usize]) -> Vec<Row> {
		keep.iter().map(|&index| rows[index].clone()).collect()
	}

	pub(crate) fn join_cartesian(
		&self,
		row_numbers: &[RowNumber],
		left: &SideRows,
		left_indices: &[usize],
		right: &SideRows,
		right_indices: &[usize],
	) -> Result<Vec<Row>, ValueError> {
		let right_count = right_indices.len();
		reifydb_assertions! {
			assert_eq!(
				row_numbers.len(),
				left_indices.len() * right_count,
				"row_numbers must match cartesian product size"
			);
		}
		let right_times = right.times();
		let left_rows: Vec<usize> =
			left_indices.iter().flat_map(|&left_idx| repeat_n(left_idx, right_count)).collect();
		let right_rows: Vec<Option<usize>> =
			left_indices.iter().flat_map(|_| right_indices.iter().map(|&idx| Some(idx))).collect();
		let times: Vec<Option<DateTime>> = right_rows
			.iter()
			.map(|row| row.and_then(|row| right_times.get(row).copied().flatten()))
			.collect();
		Ok(self.assemble(row_numbers, left, &left_rows, Some((right, &right_rows)), &times))
	}

	pub(crate) fn join_pairs(
		&self,
		row_numbers: &[RowNumber],
		left: &SideRows,
		left_indices: &[usize],
		right: &SideRows,
		right_indices: &[usize],
	) -> Result<Vec<Row>, ValueError> {
		reifydb_assertions! {
			assert_eq!(left_indices.len(), right_indices.len(), "every left row pairs with exactly one right row");
			assert_eq!(row_numbers.len(), left_indices.len(), "row_numbers must match pair count");
		}
		let right_rows: Vec<Option<usize>> = right_indices.iter().map(|&idx| Some(idx)).collect();
		Ok(self.assemble(row_numbers, left, left_indices, Some((right, &right_rows)), &[]))
	}

	pub(crate) fn join_slots(
		&self,
		row_numbers: &[RowNumber],
		left: &SideRows,
		left_indices: &[usize],
		right: &SideRows,
		right_rows: &[Option<usize>],
	) -> Result<Vec<Row>, ValueError> {
		reifydb_assertions! {
			assert_eq!(left_indices.len(), right_rows.len(), "every left row names its slot row or none");
			assert_eq!(row_numbers.len(), left_indices.len(), "row_numbers must match left row count");
		}
		let right_times = right.times();
		let times: Vec<Option<DateTime>> = right_rows
			.iter()
			.map(|row| row.and_then(|row| right_times.get(row).copied().flatten()))
			.collect();
		Ok(self.assemble(row_numbers, left, left_indices, Some((right, right_rows)), &times))
	}

	pub(crate) fn unmatched_left(
		&self,
		row_numbers: &[RowNumber],
		left: &SideRows,
		left_indices: &[usize],
	) -> Result<Vec<Row>, ValueError> {
		reifydb_assertions! {
			assert_eq!(row_numbers.len(), left_indices.len(), "row_numbers must match indices count");
		}
		Ok(self.assemble(row_numbers, left, left_indices, None, &[]))
	}

	fn assemble(
		&self,
		row_numbers: &[RowNumber],
		left: &SideRows,
		left_rows: &[usize],
		right: Option<(&SideRows, &[Option<usize>])>,
		right_times: &[Option<DateTime>],
	) -> Vec<Row> {
		left_rows
			.iter()
			.enumerate()
			.map(|(at, &left_idx)| {
				let left_row = &left.rows()[left_idx];
				let right_row = right
					.and_then(|(right, rows)| rows[at].map(|right_idx| &right.rows()[right_idx]));
				let values = self
					.output
					.columns()
					.iter()
					.zip(&self.picks)
					.map(|(column, pick)| match pick {
						Pick::Left(slot) => left_row.value(*slot),
						Pick::Right(slot) => match right_row {
							Some(row) => row.value(*slot),
							None => none_of(column),
						},
						Pick::Number => Value::Uint64(row_numbers[at].value()),
						Pick::Time(slot) => {
							let own = match left_row.value(*slot) {
								Value::DateTime(own) => Some(own),
								_ => None,
							};
							let right = right_times.get(at).copied().flatten();
							let picked = match self.time {
								JoinTime::Newer => match (own, right) {
									(Some(own), Some(right)) => {
										Some(own.max(right))
									}
									(own, right) => own.or(right),
								},
								JoinTime::Left => own.or(right),
								JoinTime::Right => right.or(own),
							};
							match picked {
								Some(time) => Value::DateTime(time),
								None => none_of(column),
							}
						}
						Pick::None => none_of(column),
					})
					.collect();
				Row::new(SmallVec::new(), values)
			})
			.collect()
	}
}
