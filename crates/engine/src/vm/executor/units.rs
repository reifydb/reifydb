// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter, mem, sync::Arc};

use reifydb_codec::frame::Frame;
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
	value::{Value, duration::Duration, system_columns::SystemColumn},
};
use tracing::instrument;

use crate::vm::{
	services::Services,
	vm::{Vm, suspend::Outcome},
};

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
	symbols: SymbolTable,
	compile_duration: Duration,
) -> Result<CompiledUnitsResult, ExecutionFailure> {
	let mut units = CompiledUnits::new(compiled_list, compile_duration);
	let runner = UnitRunner {
		services,
		tx,
		params: Arc::new(params.clone()),
	};
	let symbols = run_units(&mut units, runner, symbols)?;
	let finished = units.finish(symbols);
	Ok(finished)
}

struct UnitRunner<'a, 'b> {
	services: &'a Arc<Services>,
	tx: &'a mut Transaction<'b>,
	params: Arc<Params>,
}

impl UnitRunner<'_, '_> {
	#[instrument(
		name = "vm::run",
		level = "debug",
		skip_all,
		fields(fingerprint = ?compiled.fingerprint, instr_count = compiled.instructions.len()),
	)]
	fn run(&mut self, compiled: &Compiled, symbols: SymbolTable, result: &mut Vec<Frame>) -> RunUnitOutcome {
		let clock = &self.services.runtime_context.clock;
		let statement = StatementContext {
			time: clock.now(),
		};
		self.tx.set_context(self.tx.context().with_statement(statement));
		let mut vm = Vm::from_services(symbols, self.services, Arc::clone(&self.params), self.tx.identity());
		let start = clock.instant();
		let run_result =
			vm.run(self.services, self.tx, &compiled.instructions, result).map(Outcome::expect_done);
		let execute_duration = Duration::from_std(start.elapsed());
		RunUnitOutcome {
			symbols: vm.symbols,
			run_result,
			execute_duration,
		}
	}
}

struct CompiledUnits<'a> {
	compiled_list: &'a [Compiled],
	compile_duration_per_unit: Duration,
	result: Vec<Frame>,
	output: Emitted,
	saw_output: bool,
	metrics: Vec<StatementMetrics>,
}

impl<'a> CompiledUnits<'a> {
	fn new(compiled_list: &'a [Compiled], compile_duration: Duration) -> Self {
		Self {
			compiled_list,
			compile_duration_per_unit: Duration::from_micros_infallible(
				compile_duration.to_std().as_micros() as u64 / compiled_list.len().max(1) as u64,
			),
			result: vec![],
			output: Emitted::default(),
			saw_output: false,
			metrics: Vec::new(),
		}
	}

	fn record(
		&mut self,
		compiled: &Compiled,
		run_result: Result<(), ValueError>,
		execute_duration: Duration,
	) -> Result<(), ValueError> {
		let rows_affected = self.rows_affected(&run_result)?;
		self.push_metrics(compiled, execute_duration, rows_affected);
		run_result?;
		self.collect_output(compiled);
		Ok(())
	}

	fn rows_affected(&self, run_result: &Result<(), ValueError>) -> Result<u64, ValueError> {
		match run_result {
			Ok(()) => extract_rows_affected(&self.result),
			Err(_) => Ok(0),
		}
	}

	fn push_metrics(&mut self, compiled: &Compiled, execute_duration: Duration, rows_affected: u64) {
		self.metrics.push(StatementMetrics {
			fingerprint: compiled.fingerprint,
			normalized_rql: compiled.normalized_rql.clone(),
			compile_duration: self.compile_duration_per_unit,
			execute_duration,
			rows_affected,
		});
	}

	fn collect_output(&mut self, compiled: &Compiled) {
		if compiled.is_output {
			self.saw_output = true;
			self.output.append(&mut self.result, &compiled.named_system_columns);
		}
	}

	fn take_failure(&mut self, error: ValueError) -> ExecutionFailure {
		ExecutionFailure {
			error,
			partial_metrics: mem::take(&mut self.metrics),
		}
	}

	fn finish(mut self, symbols: SymbolTable) -> CompiledUnitsResult {
		let mut last = Emitted::default();
		if let Some(compiled) = self.compiled_list.last() {
			last.append(&mut self.result, &compiled.named_system_columns);
		}
		(self.output, last, self.saw_output, symbols, self.metrics)
	}
}

fn run_units(
	units: &mut CompiledUnits<'_>,
	mut runner: UnitRunner<'_, '_>,
	mut symbols: SymbolTable,
) -> Result<SymbolTable, ExecutionFailure> {
	for compiled in units.compiled_list {
		units.result.clear();
		let outcome = runner.run(compiled, symbols, &mut units.result);
		symbols = outcome.symbols;
		units.record(compiled, outcome.run_result, outcome.execute_duration)
			.map_err(|error| units.take_failure(error))?;
	}
	Ok(symbols)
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

pub(crate) fn unexecuted_result(error: ValueError) -> ExecutionResult {
	let metrics = ExecutionMetrics::default();
	error_result(error, metrics)
}

pub(crate) fn extract_rows_affected(result: &[Frame]) -> Result<u64, ValueError> {
	if result.len() == 1 {
		let frame = &result[0];
		for column in frame.layout.columns() {
			match column.name.as_str() {
				"inserted" | "updated" | "deleted" => {
					if let [row] = frame.rows.as_slice()
						&& let Value::Uint64(n) = row.value(column.slot)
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
