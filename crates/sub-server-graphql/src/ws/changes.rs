// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::view::RowSlot;
use reifydb_rql_graphql::compiler::compiler::plan::{
	ChangeField, ChangeSource, SubscriptionField, SubscriptionPlan, SubscriptionSource,
};
use reifydb_transaction_api::{
	staged::{StagedBatch, StagedCommit},
	transaction::query::QueryTransaction,
};
use reifydb_value::{
	error::Diagnostic,
	value::{Value, change_op::ChangeOp, system_columns::SystemColumn},
};
use tracing::error;

use crate::{
	read::{
		Answer, Answered, Node, Outcome, ReadError, ReadLimits, ReadStop,
		answer::build_row,
		answered,
		rows::{ReadRows, Reader, Table},
		run_reads,
		size::AnswerSize,
	},
	response::GraphqlError,
};

const ENDINGS: [&str; 2] = ["ESUBS_", "FLOW_094"];

struct Change {
	op: ChangeOp,
	id: Value,
	row: Option<usize>,
}

pub fn read_changes(
	tx: &mut QueryTransaction,
	plan: &SubscriptionPlan,
	commit: &StagedCommit,
	limits: &ReadLimits,
) -> Result<Answered, ReadStop> {
	let (changes, rows) = changes_of(commit);
	let mut reader = Reader {
		tx,
		limits,
		statements: Vec::new(),
		rows: 0,
	};
	let mut results = Vec::with_capacity(plan.reads.len());
	results.push(Outcome::Rows(rows));
	run_reads(&mut reader, &plan.reads, &mut results)?;
	let node = build_level(plan, &results, &changes, &plan.fields, &mut AnswerSize::new(limits.answer_bytes_max))?;
	Ok(answered(reader, node))
}

pub fn end_error(plan: &SubscriptionPlan, reason: Diagnostic) -> GraphqlError {
	let read = &plan.reads[0];
	let field = read.path.join(".");
	let is_known = ENDINGS.iter().any(|code| reason.code.starts_with(code));
	if !is_known {
		error!("the subscription to '{field}' ended: {reason:?}");
	}
	GraphqlError {
		message: match is_known {
			true => reason.message,
			false => ReadError::PolicyFailed {
				field,
				pos: read.pos,
			}
			.to_string(),
		},
		locations: vec![read.pos],
		path: Vec::new(),
		code: is_known.then_some(reason.code),
	}
}

fn row_number_slot(batch: &StagedBatch) -> RowSlot {
	let name = SystemColumn::RowNumbers.name();
	let column = batch.layout.columns().iter().find(|column| column.name == name);
	column.expect("every subscription of GraphQL maps the row number").slot
}

fn changes_of(commit: &StagedCommit) -> (Vec<Change>, ReadRows) {
	let mut changes = Vec::new();
	let mut columns = HashMap::new();
	let mut rows = Vec::new();
	for batch in commit {
		let has_rows = !matches!(batch.op, ChangeOp::Remove | ChangeOp::Leave);
		if has_rows && columns.is_empty() {
			let names = batch.layout.columns().iter().map(|column| column.name.clone());
			columns = names.enumerate().map(|(index, name)| (name, index)).collect();
		}
		let id = row_number_slot(batch);
		for row in &batch.rows {
			changes.push(Change {
				op: batch.op,
				id: row.value(id),
				row: has_rows.then_some(rows.len()),
			});
			if has_rows {
				rows.push(batch.layout.values(row).into_iter().collect());
			}
		}
	}
	let used = (0..rows.len()).collect();
	let rows = ReadRows {
		table: Table::new(columns, rows),
		used,
		by_parent: HashMap::new(),
	};
	(changes, rows)
}

fn build_level(
	plan: &SubscriptionPlan,
	results: &[Outcome],
	changes: &[Change],
	fields: &[SubscriptionField],
	size: &mut AnswerSize,
) -> Result<Node, ReadStop> {
	let mut build = |field: &SubscriptionField| {
		let answer = match &field.source {
			SubscriptionSource::Namespace(fields) => {
				Answer::Namespace(build_level(plan, results, changes, fields, size)?)
			}
			SubscriptionSource::Changes(fields) => {
				let build = |change| build_change(plan, results, change, fields, size);
				Answer::Many(changes.iter().map(build).collect::<Result<_, _>>()?)
			}
			SubscriptionSource::TypeName(name) => Answer::Value(Value::Utf8(name.clone())),
		};
		size.field(&field.key, answer)
	};
	let mut built = Vec::with_capacity(fields.len());
	for field in fields {
		built.push(build(field)?);
	}
	Ok(Node {
		fields: built,
	})
}

fn build_change(
	plan: &SubscriptionPlan,
	results: &[Outcome],
	change: &Change,
	fields: &[ChangeField],
	size: &mut AnswerSize,
) -> Result<Node, ReadStop> {
	let mut build = |field: &ChangeField| {
		let answer = match (&field.source, change.row) {
			(ChangeSource::Op, _) => Answer::Value(Value::Utf8(op_name(change.op).to_string())),
			(ChangeSource::Id, _) => Answer::Value(Value::Utf8(change.id.to_string())),
			(ChangeSource::Row(fields), Some(row)) => {
				Answer::One(build_row(&plan.reads, results, 0, row, fields, size)?)
			}
			(ChangeSource::Row(_), None) => Answer::None,
			(ChangeSource::TypeName(name), _) => Answer::Value(Value::Utf8(name.clone())),
		};
		size.field(&field.key, answer)
	};
	let mut built = Vec::with_capacity(fields.len());
	for field in fields {
		built.push(build(field)?);
	}
	Ok(Node {
		fields: built,
	})
}

fn op_name(op: ChangeOp) -> &'static str {
	match op {
		ChangeOp::Insert => "INSERT",
		ChangeOp::Update => "UPDATE",
		ChangeOp::Remove => "REMOVE",
		ChangeOp::Enter => "ENTER",
		ChangeOp::Leave => "LEAVE",
	}
}
