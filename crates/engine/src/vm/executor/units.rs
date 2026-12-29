// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter, sync::Arc, time::Duration as StdDuration};

use reifydb_codec::result_set::ResultSet;
use reifydb_model::{
	execution::{ErrorOrigin, ExecutionResult},
	internal_error,
	metrics::execution::{ExecutionMetrics, StatementMetrics},
};
use reifydb_policy::inject_from_policies;
use reifydb_rql_compiler::{
	compiler::{Compiled, IncrementalCompilation, constrain_policy},
	fingerprint::request::fingerprint_request,
};
use reifydb_rql_evaluate::{memory::Held, stack::SymbolTable};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, duration::Duration, identity::IdentityId, system_columns::SystemColumn},
};
use tracing::instrument;

use crate::vm::{
	services::Services,
	vm::{Vm, suspend::Outcome},
	volcano::query::io::IoSlot,
};

#[derive(Default)]
pub(crate) struct Emitted {
	result_sets: Vec<ResultSet>,
	named_system_columns: Vec<Vec<SystemColumn>>,
	held: Vec<Held>,
}

impl Emitted {
	#[cfg(not(reifydb_single_threaded))]
	pub(crate) fn forwarded(result_sets: Vec<ResultSet>) -> Self {
		Self {
			named_system_columns: vec![SystemColumn::ALL.to_vec(); result_sets.len()],
			result_sets,
			held: Vec::new(),
		}
	}

	pub(crate) fn append(&mut self, result_sets: &mut Vec<ResultSet>, named: &[SystemColumn]) {
		self.named_system_columns.extend(iter::repeat_n(named.to_vec(), result_sets.len()));
		self.result_sets.append(result_sets);
	}

	pub(crate) fn into_result(self, metrics: ExecutionMetrics) -> ExecutionResult {
		ExecutionResult {
			result_sets: self.result_sets,
			named_system_columns: self.named_system_columns,
			error: None,
			origin: None,
			metrics,
		}
	}
}

pub(crate) fn build_metrics(statements: Vec<StatementMetrics>) -> ExecutionMetrics {
	let fps: Vec<_> = statements.iter().map(|m| m.fingerprint).collect();
	ExecutionMetrics {
		fingerprint: fingerprint_request(&fps),
		statements,
		..Default::default()
	}
}

pub(crate) struct UnitCursor {
	source: Source,
	params: Arc<Params>,
	symbols: Option<SymbolTable>,
	active: Option<ActiveUnit>,
	last: Option<Unit>,
	result: Vec<ResultSet>,
	output: Emitted,
	saw_output: bool,
	failed_in_scan: bool,
	metrics: Vec<StatementMetrics>,
	io: Option<IoSlot>,
}

enum Source {
	Ready {
		units: Arc<Vec<Compiled>>,
		next: usize,
		compile_duration: Duration,
	},
	Incremental(IncrementalCompilation),
}

enum Unit {
	Shared(Arc<Vec<Compiled>>, usize),
	Owned(Compiled),
}

impl Unit {
	fn compiled(&self) -> &Compiled {
		match self {
			Unit::Shared(units, index) => &units[*index],
			Unit::Owned(compiled) => compiled,
		}
	}
}

struct ActiveUnit {
	unit: Unit,
	compile_duration: Duration,
	vm: Vm,
	started: bool,
	busy: StdDuration,
}

impl UnitCursor {
	pub(crate) fn ready(
		units: Arc<Vec<Compiled>>,
		compile_duration: Duration,
		params: Arc<Params>,
		symbols: SymbolTable,
	) -> Self {
		let compile_duration = Duration::from_micros_infallible(
			compile_duration.to_std().as_micros() as u64 / units.len().max(1) as u64,
		);
		let source = Source::Ready {
			units,
			next: 0,
			compile_duration,
		};
		Self::new(source, params, symbols)
	}

	pub(crate) fn incremental(state: IncrementalCompilation, params: Arc<Params>, symbols: SymbolTable) -> Self {
		Self::new(Source::Incremental(state), params, symbols)
	}

	fn new(source: Source, params: Arc<Params>, symbols: SymbolTable) -> Self {
		Self {
			source,
			params,
			symbols: Some(symbols),
			active: None,
			last: None,
			result: vec![],
			output: Emitted::default(),
			saw_output: false,
			failed_in_scan: false,
			metrics: Vec::new(),
			io: None,
		}
	}

	pub(crate) fn with_io(mut self, io: IoSlot) -> Self {
		self.io = Some(io);
		self
	}

	pub(crate) fn run_to_end(mut self, services: &Arc<Services>, tx: &mut Transaction<'_>) -> ExecutionResult {
		match self.step(services, tx) {
			Ok(outcome) => {
				outcome.expect_done();
				self.finish()
			}
			Err(error) => self.fail(error, tx.identity()),
		}
	}

	pub(crate) fn step(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
	) -> Result<Outcome, ValueError> {
		loop {
			let mut active = match self.active.take() {
				Some(active) => active,
				None => match self.next_unit(services, tx)? {
					Some(active) => active,
					None => return Ok(Outcome::Done),
				},
			};
			let returned = match active.drive(services, tx, &mut self.result) {
				Ok(Outcome::Paused(wait)) => {
					self.active = Some(active);
					return Ok(Outcome::Paused(wait));
				}
				Ok(Outcome::Done) => active.vm.emit_returned(services, tx),
				Err(error) => Err(error),
			};
			if let Some(answer) = self.record(active, returned)? {
				self.saw_output = !self.output.result_sets.is_empty();
				self.result = answer;
				return Ok(Outcome::Done);
			}
		}
	}

	fn next_unit(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
	) -> Result<Option<ActiveUnit>, ValueError> {
		let (unit, compile_duration) = match &mut self.source {
			Source::Ready {
				units,
				next,
				compile_duration,
			} => {
				if *next == units.len() {
					return Ok(None);
				}
				*next += 1;
				(Unit::Shared(Arc::clone(units), *next - 1), *compile_duration)
			}
			Source::Incremental(state) => {
				let start = services.runtime_context.clock.instant();
				let policy = constrain_policy(inject_from_policies);
				let Some(compiled) = services.compiler.compile_next(tx, state, &policy)? else {
					return Ok(None);
				};
				(Unit::Owned(compiled), Duration::from_std(start.elapsed()))
			}
		};
		self.result.clear();
		let statement = StatementContext {
			time: services.runtime_context.clock.now(),
		};
		tx.set_context(tx.context().with_statement(statement));
		let symbols =
			self.symbols.take().ok_or_else(|| internal_error!("unit cursor lost its symbol table"))?;
		let mut vm = Vm::from_services(symbols, services, Arc::clone(&self.params), tx.identity());
		vm.io = self.io.clone();
		Ok(Some(ActiveUnit {
			unit,
			compile_duration,
			vm,
			started: false,
			busy: StdDuration::ZERO,
		}))
	}

	fn record(
		&mut self,
		mut active: ActiveUnit,
		run_result: Result<Option<Vec<ResultSet>>, ValueError>,
	) -> Result<Option<Vec<ResultSet>>, ValueError> {
		self.failed_in_scan = active.vm.failed_in_scan;
		self.symbols = Some(active.vm.symbols);
		let compiled = active.unit.compiled();
		let run_result = run_result.map_err(|mut error| {
			if let Some(rebase) = &compiled.rebase {
				rebase.apply(&mut error);
			}
			error
		});
		let rows_affected = match &run_result {
			Ok(_) => extract_rows_affected(&self.result)?,
			Err(_) => 0,
		};
		self.metrics.push(StatementMetrics {
			fingerprint: compiled.fingerprint,
			normalized_rql: compiled.normalized_rql.clone(),
			compile_duration: active.compile_duration,
			execute_duration: Duration::from_std(active.busy),
			rows_affected,
		});
		let returned = run_result?;
		if compiled.is_output {
			self.saw_output = true;
			self.output.append(&mut self.result, &compiled.named_system_columns);
			self.output.held.append(&mut active.vm.emitted);
		}
		self.last = Some(active.unit);
		Ok(returned)
	}

	pub(crate) fn finish(mut self) -> ExecutionResult {
		let mut last = Emitted::default();
		if let Some(unit) = &self.last {
			last.append(&mut self.result, &unit.compiled().named_system_columns);
		}
		select_result_sets(self.saw_output, self.output, last).into_result(build_metrics(self.metrics))
	}

	pub(crate) fn fail(self, error: ValueError, identity: IdentityId) -> ExecutionResult {
		let origin = match self.failed_in_scan {
			true => ErrorOrigin::Scan,
			false => ErrorOrigin::above_scan(identity),
		};
		error_result(error, origin, build_metrics(self.metrics))
	}
}

impl ActiveUnit {
	#[instrument(
		name = "vm::run",
		level = "debug",
		skip_all,
		fields(fingerprint = ?self.unit.compiled().fingerprint, instr_count = self.unit.compiled().instructions.len()),
	)]
	fn drive(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		result: &mut Vec<ResultSet>,
	) -> Result<Outcome, ValueError> {
		let start = services.runtime_context.clock.instant();
		let outcome = if self.started {
			self.vm.resume(services, tx, result)
		} else {
			self.started = true;
			self.vm.run(services, tx, &self.unit.compiled().instructions, result)
		};
		self.busy += start.elapsed();
		outcome
	}
}

pub(crate) fn select_result_sets(saw_output: bool, output: Emitted, last: Emitted) -> Emitted {
	if saw_output {
		output
	} else {
		last
	}
}

#[inline]
pub(crate) fn error_result(error: ValueError, origin: ErrorOrigin, metrics: ExecutionMetrics) -> ExecutionResult {
	ExecutionResult {
		result_sets: vec![],
		named_system_columns: vec![],
		error: Some(error),
		origin: Some(origin),
		metrics,
	}
}

pub(crate) fn unexecuted_result(error: ValueError, origin: ErrorOrigin) -> ExecutionResult {
	let metrics = ExecutionMetrics::default();
	error_result(error, origin, metrics)
}

pub(crate) fn extract_rows_affected(result: &[ResultSet]) -> Result<u64, ValueError> {
	if result.len() == 1 {
		let result_set = &result[0];
		for column in result_set.layout.columns() {
			match column.name.as_str() {
				"inserted" | "updated" | "deleted" => {
					if let [row] = result_set.rows.as_slice()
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
