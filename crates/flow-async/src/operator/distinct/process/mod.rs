// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, mem::take, sync::Arc};

use arrow_array::{RecordBatch, UInt64Array};
use reifydb_codec::key::serializer::KeySerializer;
use reifydb_core::{
	error::diagnostic::operation::distinct_key_unkeyable,
	interface::change::Diff,
	key::operator::state::group::GroupId,
	value::{
		batch::{empty_batch, select::take_rows},
		column::key::extend_keys,
	},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	util::hash::{Hash128, xxh3_128},
	value::{
		column_view::ColumnView,
		row_number::RowNumber,
		system_columns::{SystemColumn, restamp_row_numbers},
	},
};

use crate::operator::{
	distinct::{
		operator::DistinctPlan,
		state::{DistinctLayout, DistinctState, SerializedRow, user_views},
	},
	host::HostContext,
};

mod apply;

const CARRIED_SYSTEM_COLUMNS: [SystemColumn; 3] =
	[SystemColumn::CreatedAt, SystemColumn::UpdatedAt, SystemColumn::Time];

fn ensure_distinct_keyable(view: &ColumnView) -> Result<(), ValueError> {
	let ty = view.get_type();
	if !ty.is_scalar() {
		return Err(error!(distinct_key_unkeyable(Fragment::internal(view.field.name()), ty)));
	}
	Ok(())
}

fn row_hashes(key_columns: &[ColumnView], row_count: usize) -> Result<Vec<Hash128>, ValueError> {
	for view in key_columns {
		ensure_distinct_keyable(view)?;
	}
	let mut rows: Vec<KeySerializer> = (0..row_count).map(|_| KeySerializer::new()).collect();
	for view in key_columns {
		extend_keys(view, &mut rows)?;
	}
	Ok(rows.into_iter().map(|row| xxh3_128(row.to_encoded_key().as_bytes())).collect())
}

fn restamped(columns: &RecordBatch, row_numbers: Vec<u64>) -> Result<RecordBatch, ValueError> {
	restamp_row_numbers(columns, &CARRIED_SYSTEM_COLUMNS, Arc::new(UInt64Array::from(row_numbers)))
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
	pre: &'a RecordBatch,
	post: &'a RecordBatch,
	epochs: Vec<Vec<Group>>,
	seen: HashSet<RowNumber>,
}

impl<'a> Output<'a> {
	fn new(pre: &'a RecordBatch, post: &'a RecordBatch) -> Self {
		Self {
			pre,
			post,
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

	fn side(&self, layout: &DistinctLayout, cells: Vec<Cell>, numbers: &[u64]) -> Result<RecordBatch, ValueError> {
		let mut indices = Vec::with_capacity(cells.len());
		let mut stored = Vec::new();
		let mut batch = self.post;
		for cell in cells {
			match cell {
				Cell::Pre(row) => {
					batch = self.pre;
					indices.push(row);
				}
				Cell::Post(row) => indices.push(row),
				Cell::Stored(row) => stored.push(row),
			}
		}
		let source = match stored.is_empty() {
			true => take_rows(batch, &indices)?,
			false => layout.decode(&stored)?,
		};
		restamped(&source, numbers.to_vec())
	}

	fn finish(mut self, layout: &DistinctLayout) -> Result<Vec<Diff>, ValueError> {
		let mut diffs = Vec::new();
		for group in take(&mut self.epochs).into_iter().flatten() {
			let diff = match group.kind {
				Kind::Insert => Diff::insert(self.side(layout, group.post, &group.numbers)?),
				Kind::Update => Diff::update(
					self.side(layout, group.pre, &group.numbers)?,
					self.side(layout, group.post, &group.numbers)?,
				),
				Kind::Remove => Diff::remove(self.side(layout, group.pre, &group.numbers)?),
			};
			diffs.push(diff);
		}
		Ok(diffs)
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
		columns: &RecordBatch,
		statement: &StatementContext,
	) -> Result<Vec<Hash128>, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(Vec::new());
		}

		if self.lowered_expressions.is_empty() {
			row_hashes(&user_views(columns)?, row_count)
		} else {
			let session = EvalContext {
				params: &self.ctx.params,
				symbols: &self.ctx.symbols,
				routines: &self.routines,
				runtime_context: &self.runtime_context,
				statement,
				identity: self.ctx.identity,
				batch: empty_batch(),
				row_count: 1,
				target: None,
				take: None,
			};
			let exec_ctx = session.with_eval(columns.clone(), row_count);
			let expr_columns = ResolvedExpr::evaluate_each(
				&exec_ctx,
				&self.lowered_expressions.iter().collect::<Vec<_>>(),
			)?;
			let key_columns: Vec<ColumnView> = expr_columns
				.iter()
				.map(ColumnView::try_from)
				.collect::<Result<Vec<_>, ValueError>>()?;
			row_hashes(&key_columns, row_count)
		}
	}
}
