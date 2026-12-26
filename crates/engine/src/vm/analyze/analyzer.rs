// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::view::Row;
use reifydb_model::interface::catalog::config::{ConfigKey, GetConfig};
use reifydb_policy::inject_from_policies;
use reifydb_routine_abi::{
	analyze::{QueryAnalyzer, explain_analyze_columns},
	error::RoutineError,
	output::ProcedureOutput,
};
use reifydb_rql_compiler::compiler::{CompilationResult, Compiled};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_rql_plan::{instruction::Instruction, query::QueryPlan};
use reifydb_transaction::{counting::Counters, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, duration::Duration, value_type::ValueType},
};

use super::{
	Recorder,
	report::{ReportRow, report},
};
use crate::vm::{
	executor::symbols::{populate_identity, populate_symbols},
	services::Services,
	volcano::{
		compile::compile_analyzed,
		query::{Next, QueryContext, QueryNode, charge_query_memory_bytes, held_memory, query_budget},
	},
};

const PROCEDURE: &str = "rql::explain_analyze";

pub(crate) struct Analyzer<'s> {
	services: &'s Arc<Services>,
}

impl<'s> Analyzer<'s> {
	pub(crate) fn new(services: &'s Arc<Services>) -> Self {
		Self {
			services,
		}
	}

	fn run(
		&self,
		tx: &mut Transaction<'_>,
		plan: QueryPlan,
		params: Params,
		recorder: &Recorder,
	) -> Result<Vec<ReportRow>, ValueError> {
		let mut symbols = SymbolTable::limited(held_memory(self.services));
		populate_symbols(&mut symbols, &params)?;
		populate_identity(&mut symbols, &self.services.catalog, tx)?;
		let context = Arc::new(QueryContext {
			services: self.services.clone(),
			source: None,
			batch_size: self.services.catalog.get_config_uint16(ConfigKey::QueryRowBatchSize) as u64,
			params,
			symbols,
			identity: tx.identity(),
			memory: query_budget(self.services),
			statement: tx.context().statement,
			io: None,
			returning: None,
		});
		let mut node = compile_analyzed(plan, tx, context.clone(), recorder)?;
		recorder.finish()?;
		let mut ctx = (*context).clone();
		drain(&mut node, tx, &mut ctx)?;
		report(node.as_ref())
	}
}

impl QueryAnalyzer for Analyzer<'_> {
	fn analyze(
		&self,
		tx: &mut Transaction<'_>,
		rql: &str,
		params: Params,
	) -> Result<ProcedureOutput, RoutineError> {
		self.analyze_counted(tx, rql, params, Counters::new())
	}
}

impl Analyzer<'_> {
	pub(crate) fn analyze_counted(
		&self,
		tx: &mut Transaction<'_>,
		rql: &str,
		params: Params,
		counters: Counters,
	) -> Result<ProcedureOutput, RoutineError> {
		let compiled = self.services.compiler.compile_exact(tx, rql, inject_from_policies)?;
		let plan = plan_of(compiled)?;
		tx.attach_counters(counters.clone());
		let analyzed = self.run(tx, plan, params, &Recorder::new(counters));
		tx.detach_counters();
		Ok(ProcedureOutput {
			columns: explain_analyze_columns(),
			rows: analyzed?.into_iter().map(report_row).collect(),
		})
	}
}

fn refused(reason: String) -> RoutineError {
	RoutineError::ProcedureExecutionFailed {
		procedure: Fragment::internal(PROCEDURE),
		reason,
	}
}

fn plan_of(compiled: CompilationResult) -> Result<QueryPlan, RoutineError> {
	let CompilationResult::Ready(units) = compiled else {
		return Err(refused(
			"only a single query can be analyzed, not a script with catalog changes".to_string()
		));
	};
	let [unit] = units.as_slice() else {
		return Err(refused(format!("only a single query can be analyzed, got {} statements", units.len())));
	};
	query_of(unit)
}

fn query_of(unit: &Compiled) -> Result<QueryPlan, RoutineError> {
	let mut plan = None;
	for instruction in unit.instructions.iter() {
		match instruction {
			Instruction::Query(query) if plan.is_none() => plan = Some(query.clone()),
			Instruction::Emit {
				..
			}
			| Instruction::Halt => {}
			_ => {
				return Err(refused(
					"only queries can be analyzed; the statement writes or does more than read"
						.to_string(),
				));
			}
		}
	}
	plan.ok_or_else(|| refused("the statement has no query to analyze".to_string()))
}

fn drain(node: &mut Box<dyn QueryNode>, tx: &mut Transaction<'_>, ctx: &mut QueryContext) -> Result<(), ValueError> {
	let mut held = 0usize;
	let mut charged = 0usize;
	loop {
		match node.next(tx, ctx)? {
			Next::Row(row) => {
				held += row.charge_size();
				charge_query_memory_bytes(&ctx.memory, &mut charged, held)?;
			}
			Next::Done => return Ok(()),
			Next::Pending(wait) => panic!("volcano returned pending {wait:?} without an async shell"),
		}
	}
}

fn uint(value: u64) -> Value {
	Value::Uint64(value)
}

fn optional(value: Option<u64>) -> Value {
	value.map_or(Value::none_of(ValueType::Uint64), Value::Uint64)
}

fn report_row(row: ReportRow) -> Row {
	let values = vec![
		Value::Int32(row.idx as i32),
		Value::Int32(row.depth as i32),
		row.parent.map_or(Value::none_of(ValueType::Int32), |parent| Value::Int32(parent as i32)),
		Value::Utf8(row.kind.to_string()),
		Value::Utf8(row.detail),
		uint(row.rows_out),
		uint(row.calls),
		uint(row.ranges),
		uint(row.gets),
		Value::Duration(Duration::from_std(row.time)),
		uint(row.total_ranges),
		uint(row.total_gets),
		Value::Duration(Duration::from_std(row.total_time)),
		uint(row.compile_ranges),
		uint(row.compile_gets),
		optional(row.partitions),
		optional(row.spans),
	];
	Row::new(Default::default(), values.into_iter().collect())
}
