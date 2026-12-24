// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{
	interface::change::{Change, Diff},
	internal_err,
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{Value, duration::Duration, row_number::RowNumber},
};

use crate::{
	operator::{
		aggregation::{
			accumulator::WindowSlotKey,
			core::{SlotRow, slots::BoundInput},
			engine::slot_coord,
		},
		state::seal::coord::Coord,
		window::operator::WindowOperator,
	},
	window::{
		coord::ByDateTime,
		driver::rows::{RetractRows, WindowColumns, WindowDiff, WindowRows},
	},
};

pub struct BuiltinRows<'a> {
	operator: &'a WindowOperator,
	layout: &'a RowLayout,
	change: &'a Change,
	numbered: bool,
	sessions: bool,
	pane: Option<Duration>,
	group_values: HashMap<Hash128, Vec<Value>>,
}

impl<'a> BuiltinRows<'a> {
	pub fn new(operator: &'a WindowOperator, layout: &'a RowLayout, change: &'a Change) -> Self {
		Self {
			operator,
			layout,
			change,
			numbered: true,
			sessions: false,
			pane: None,
			group_values: HashMap::new(),
		}
	}

	pub fn rolling(
		operator: &'a WindowOperator,
		layout: &'a RowLayout,
		change: &'a Change,
		pane: Option<Duration>,
	) -> Self {
		Self {
			pane,
			..Self::new(operator, layout, change)
		}
	}

	pub fn sessions(operator: &'a WindowOperator, layout: &'a RowLayout, change: &'a Change) -> Self {
		Self {
			numbered: false,
			sessions: true,
			..Self::new(operator, layout, change)
		}
	}

	fn bind(&self, rows: &[Row]) -> Result<BoundInput, ValueError> {
		self.operator.core.bind_input(&rows_layout(self.layout, rows)?)
	}

	pub fn into_group_values(self) -> HashMap<Hash128, Vec<Value>> {
		self.group_values
	}

	fn columns(
		&mut self,
		rows: &[Row],
	) -> Result<WindowColumns<Hash128, ByDateTime, (WindowSlotKey, SlotRow)>, ValueError> {
		let row_count = rows.len();
		if row_count == 0 {
			return WindowColumns::new(Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
		}
		let input = self.bind(rows)?;
		let times = input.required_times(rows)?;
		let numbers = self.numbers(&input, rows)?;
		let groups = self.operator.core.compute_groups(&input, rows)?;
		let views = self.operator.core.slot_views(&input, rows)?;
		let contributions = times
			.iter()
			.zip(&numbers)
			.enumerate()
			.map(|(row, (time, number))| {
				(
					slot_coord(
						match self.pane {
							Some(pane) => ByDateTime(*time).floor_to(pane),
							None => ByDateTime(*time),
						},
						number.map_or(0, |number| number.0),
					),
					views.contribution(row, *time),
				)
			})
			.collect();
		for (hash, values) in groups.values {
			self.group_values.entry(hash).or_insert(values);
		}
		WindowColumns::new(
			(0..row_count).collect(),
			numbers,
			groups.hashes,
			times.into_iter().map(|time| Some(ByDateTime(time))).collect(),
			contributions,
		)
	}

	fn numbers(&self, input: &BoundInput, rows: &[Row]) -> Result<Vec<Option<RowNumber>>, ValueError> {
		match self.numbered {
			true => Ok(input.row_numbers(rows)?.into_iter().map(Some).collect()),
			false => Ok(input.optional_row_numbers(rows)),
		}
	}

	fn retracts(&mut self, rows: &[Row]) -> Result<RetractRows<Hash128>, ValueError> {
		if rows.is_empty() {
			return RetractRows::new(Vec::new(), Vec::new());
		}
		let input = self.bind(rows)?;
		let numbers = self.numbers(&input, rows)?;
		let groups = self.operator.core.compute_groups(&input, rows)?;
		for (hash, values) in groups.values {
			self.group_values.entry(hash).or_insert(values);
		}
		RetractRows::new(numbers, groups.hashes)
	}
}

impl WindowRows for BuiltinRows<'_> {
	type Group = Hash128;
	type Coord = ByDateTime;
	type Contribution = (WindowSlotKey, SlotRow);

	fn diff_count(&self) -> usize {
		self.change.diffs.len()
	}

	fn diff(
		&mut self,
		index: usize,
	) -> Result<WindowDiff<Hash128, ByDateTime, (WindowSlotKey, SlotRow)>, ValueError> {
		let change = self.change;
		let Some(diff) = change.diffs.get(index) else {
			return internal_err!(
				"window rows asked for diff {index} of a change holding {}",
				change.diffs.len()
			);
		};
		match diff {
			Diff::Insert {
				post,
				..
			} => Ok(WindowDiff::Insert(self.columns(post)?)),
			Diff::Update {
				pre,
				post,
				..
			} => Ok(WindowDiff::Update {
				pre: self.columns(pre)?,
				post: self.columns(post)?,
			}),
			Diff::Remove {
				pre,
				..
			} => match self.sessions {
				true => Ok(WindowDiff::Retract(self.retracts(pre)?)),
				false => Ok(WindowDiff::Remove(self.columns(pre)?)),
			},
		}
	}
}
