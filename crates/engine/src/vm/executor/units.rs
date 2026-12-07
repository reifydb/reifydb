// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter, sync::Arc};

use arrow_array::Array;
use reifydb_core::{
	execution::ExecutionResult,
	metrics::execution::{ExecutionMetrics, StatementMetrics},
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::{compiler::Compiled, fingerprint::request::fingerprint_request};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value, column_view::ColumnView, duration::Duration, frame::frame::Frame, system_columns::SystemColumn,
	},
};
use tracing::instrument;

use crate::vm::{services::Services, vm::Vm};

type CompiledUnitsResult = (Emitted, Emitted, bool, SymbolTable, Vec<StatementMetrics>);

#[derive(Default)]
pub(crate) struct Emitted {
	frames: Vec<Frame>,
	named_system_columns: Vec<Vec<SystemColumn>>,
}

impl Emitted {
	#[cfg(not(reifydb_single_threaded))]
	pub(crate) fn forwarded(frames: Vec<Frame>) -> Self {
		Self {
			named_system_columns: vec![SystemColumn::ALL.to_vec(); frames.len()],
			frames,
		}
	}

	pub(crate) fn append(&mut self, frames: &mut Vec<Frame>, named: &[SystemColumn]) {
		self.named_system_columns.extend(iter::repeat_n(named.to_vec(), frames.len()));
		self.frames.append(frames);
	}

	pub(crate) fn into_result(self, metrics: ExecutionMetrics) -> ExecutionResult {
		ExecutionResult {
			frames: self.frames,
			named_system_columns: self.named_system_columns,
			error: None,
			metrics,
		}
	}
}

pub(crate) struct ExecutionFailure {
	pub(crate) error: ValueError,
	pub(crate) partial_metrics: Vec<StatementMetrics>,
}

pub(crate) fn build_metrics(statements: Vec<StatementMetrics>) -> ExecutionMetrics {
	let fps: Vec<_> = statements.iter().map(|m| m.fingerprint).collect();
	ExecutionMetrics {
		fingerprint: fingerprint_request(&fps),
		statements,
		..Default::default()
	}
}

struct RunUnitOutcome {
	symbols: SymbolTable,
	run_result: Result<(), ValueError>,
	execute_duration: Duration,
}

#[instrument(
	name = "vm::run",
	level = "debug",
	skip_all,
	fields(fingerprint = ?compiled.fingerprint, instr_count = compiled.instructions.len()),
)]
fn run_compiled_unit(
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	compiled: &Compiled,
	params: &Params,
	symbols: SymbolTable,
	result: &mut Vec<Frame>,
) -> RunUnitOutcome {
	let statement = StatementContext {
		time: services.runtime_context.clock.now(),
	};
	tx.set_context(tx.context().with_statement(statement));
	let mut vm = Vm::from_services(symbols, services, params, tx.identity());
	let start = services.runtime_context.clock.instant();
	let run_result = vm.run(services, tx, &compiled.instructions, result);
	let execute_duration = Duration::from_std(start.elapsed());
	RunUnitOutcome {
		symbols: vm.symbols,
		run_result,
		execute_duration,
	}
}

#[instrument(
	name = "executor::execute_units",
	level = "debug",
	skip_all,
	fields(unit_count = compiled_list.len()),
)]
pub(crate) fn execute_compiled_units(
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	compiled_list: &[Compiled],
	params: &Params,
	mut symbols: SymbolTable,
	compile_duration: Duration,
) -> Result<CompiledUnitsResult, ExecutionFailure> {
	let compile_duration_per_unit = Duration::from_micros_infallible(
		compile_duration.to_std().as_micros() as u64 / compiled_list.len().max(1) as u64,
	);
	let mut result = vec![];
	let mut output_results = Emitted::default();
	let mut saw_output = false;
	let mut metrics = Vec::new();

	for compiled in compiled_list.iter() {
		result.clear();
		let outcome = run_compiled_unit(services, tx, compiled, params, symbols, &mut result);
		symbols = outcome.symbols;

		let rows_affected = match &outcome.run_result {
			Ok(()) => match extract_rows_affected(&result) {
				Ok(n) => n,
				Err(error) => {
					return Err(ExecutionFailure {
						error,
						partial_metrics: metrics,
					});
				}
			},
			Err(_) => 0,
		};
		metrics.push(StatementMetrics {
			fingerprint: compiled.fingerprint,
			normalized_rql: compiled.normalized_rql.clone(),
			compile_duration: compile_duration_per_unit,
			execute_duration: outcome.execute_duration,
			rows_affected,
		});

		if let Err(error) = outcome.run_result {
			return Err(ExecutionFailure {
				error,
				partial_metrics: metrics,
			});
		}

		if compiled.is_output {
			saw_output = true;
			output_results.append(&mut result, &compiled.named_system_columns);
		}
	}

	let mut last = Emitted::default();
	if let Some(compiled) = compiled_list.last() {
		last.append(&mut result, &compiled.named_system_columns);
	}
	Ok((output_results, last, saw_output, symbols, metrics))
}

pub(crate) fn select_frames(saw_output: bool, output: Emitted, last: Emitted) -> Emitted {
	if saw_output {
		output
	} else {
		last
	}
}

#[inline]
pub(crate) fn error_result(error: ValueError, metrics: ExecutionMetrics) -> ExecutionResult {
	ExecutionResult {
		frames: vec![],
		named_system_columns: vec![],
		error: Some(error),
		metrics,
	}
}

pub(crate) fn extract_rows_affected(result: &[Frame]) -> Result<u64, ValueError> {
	if result.len() == 1 {
		let batch = &result[0].batch;
		for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
			match field.name().as_str() {
				"inserted" | "updated" | "deleted" => {
					if array.len() == 1
						&& let Value::Uint64(n) =
							ColumnView::try_from((array, field.as_ref()))?.get_value(0)
					{
						return Ok(n);
					}
				}
				_ => {}
			}
		}
	}
	Ok(result.len() as u64)
}
