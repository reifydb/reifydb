// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_flow_window::state_access::RowNumberReserve;
use reifydb_model::{
	error::diagnostic::operation::changes_on_column_not_found,
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		flow::OperatorCapability,
	},
	internal_err, internal_error,
	operator_with::{ChangesWith, DeleteTo, InsertTo, UpdateTo},
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{Value, datetime::DateTime, system_columns::SystemColumn},
};
use smallvec::SmallVec;

use crate::operator::{HostOperator, OperatorOutput, host::HostContext};

const APART_FROM_SOURCE_NUMBERS: u64 = 1 << 63;

pub struct ChangesOperator {
	operator: OperatorId,
	parent_layout: Option<RowLayout>,
	with: ChangesWith,
}

impl ChangesOperator {
	pub fn new(operator: OperatorId, parent_layout: Option<RowLayout>, with: ChangesWith) -> Self {
		Self {
			operator,
			parent_layout,
			with,
		}
	}

	pub(crate) fn check_names(&self) -> Result<(), ValueError> {
		let Some(layout) = self.parent_layout.as_ref() else {
			return Ok(());
		};
		match self.with.update_on.iter().find(|name| layout.position(name).is_none()) {
			Some(name) => Err(error!(changes_on_column_not_found(Fragment::internal(name)))),
			None => Ok(()),
		}
	}

	fn layout(&self) -> Result<&RowLayout, ValueError> {
		self.parent_layout
			.as_ref()
			.ok_or_else(|| internal_error!("changes {} has no input layout", self.operator.0))
	}

	fn numbered(
		&self,
		host: &mut dyn HostContext,
		reserve: &mut RowNumberReserve,
		rows: &[Row],
	) -> Result<Vec<Row>, ValueError> {
		let apart = match self.with.update {
			UpdateTo::Update => APART_FROM_SOURCE_NUMBERS,
			UpdateTo::Insert | UpdateTo::Drop => 0,
		};
		let mut numbers = Vec::with_capacity(rows.len());
		for _ in 0..rows.len() {
			numbers.push(Value::Uint64(reserve.take(host)?.0 | apart));
		}
		restamped(self.layout()?, rows, SystemColumn::RowNumbers, numbers)
	}

	fn moved(&self, pre: &[Row], post: &[Row]) -> Result<Vec<usize>, ValueError> {
		let layout = self.layout()?;
		let (before_layout, after_layout) = (rows_layout(layout, pre)?, rows_layout(layout, post)?);
		let mut slots = Vec::with_capacity(self.with.update_on.len());
		for name in &self.with.update_on {
			let slot = |layout: &RowLayout| {
				layout.columns().iter().find(|column| &column.name == name).map(|column| column.slot)
			};
			let (Some(before), Some(after)) = (slot(&before_layout), slot(&after_layout)) else {
				return internal_err!("changes has no column {} to compare", name);
			};
			slots.push((before, after));
		}
		Ok((0..post.len())
			.filter(|&row| {
				slots.iter().any(|(before, after)| pre[row].value(*before) != post[row].value(*after))
			})
			.collect())
	}

	fn update_rows(&self, pre: &[Row], post: &[Row]) -> Result<Vec<Row>, ValueError> {
		if self.with.update_on.is_empty() {
			return Ok(post.to_vec());
		}
		let rows = self.moved(pre, post)?;
		Ok(rows.into_iter().map(|row| post[row].clone()).collect())
	}
}

fn restamped(
	layout: &RowLayout,
	rows: &[Row],
	column: SystemColumn,
	stamps: Vec<Value>,
) -> Result<Vec<Row>, ValueError> {
	let layout = rows_layout(layout, rows)?;
	let Some(index) = layout.position(column.name()) else {
		return Ok(rows.to_vec());
	};
	Ok(rows.iter()
		.zip(stamps)
		.map(|(row, stamp)| {
			let mut values = layout.values(row);
			values[index] = stamp;
			Row::new(SmallVec::new(), values)
		})
		.collect())
}

fn timed(layout: &RowLayout, rows: &[Row], at: DateTime) -> Result<Vec<Row>, ValueError> {
	restamped(layout, rows, SystemColumn::Time, vec![Value::DateTime(at); rows.len()])
}

impl HostOperator for ChangesOperator {
	fn id(&self) -> OperatorId {
		self.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let mut reserve = RowNumberReserve::default();
		let mut diffs = Vec::with_capacity(change.diffs.len());
		for diff in change.diffs {
			match diff {
				Diff::Insert {
					post,
					..
				} if self.with.insert == InsertTo::Insert => {
					let rows = match self.with.renumbers_inserts() {
						true => self.numbered(host, &mut reserve, &post)?,
						false => post.to_vec(),
					};
					diffs.push(Diff::insert(rows));
				}
				Diff::Insert {
					..
				} => {}
				update @ Diff::Update {
					..
				} if self.with.update == UpdateTo::Update => diffs.push(update),
				Diff::Update {
					pre,
					post,
					..
				} if self.with.update == UpdateTo::Insert => {
					let rows = self.update_rows(&pre, &post)?;
					if !rows.is_empty() {
						diffs.push(Diff::insert(self.numbered(host, &mut reserve, &rows)?));
					}
				}
				Diff::Update {
					..
				} => {}
				remove @ Diff::Remove {
					..
				} if self.with.delete == DeleteTo::Delete => diffs.push(remove),
				Diff::Remove {
					pre,
					..
				} if self.with.delete == DeleteTo::Insert => {
					let rows = timed(self.layout()?, &pre, change.changed_at)?;
					diffs.push(Diff::insert(self.numbered(host, &mut reserve, &rows)?));
				}
				Diff::Remove {
					..
				} => {}
			}
		}
		reserve.commit(host)?;
		Ok(OperatorOutput::all(diffs, change.changed_at))
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		Ok(self.parent_layout.clone())
	}
}
