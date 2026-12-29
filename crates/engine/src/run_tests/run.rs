// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::{
	result_set::ResultSet,
	row::{layout::LayoutColumn, view::Row},
};
use reifydb_model::{
	error::diagnostic::engine::admin_session_required,
	interface::catalog::{policy::SessionOp, test::Test},
	internal_error,
	testing::{CapturedEvent, CapturedInvocation},
};
use reifydb_policy::inject_from_policies;
use reifydb_rql_compiler::compiler::CompilationResult;
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::{RunTestsNode, RunTestsScope};
use reifydb_runtime::context::clock::Instant;
use reifydb_transaction::transaction::{
	TestTransaction, Transaction, admin::AdminTransaction, deny_default::DenyDefault,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, duration::Duration},
};

use crate::{
	run_tests::result::{TestOutcome, classify_outcome},
	vm::{
		instruction::result::result_rows,
		services::Services,
		vm::{Vm, suspend::Outcome},
	},
};

const RESULT_COLUMNS: [&str; 5] = ["name", "namespace", "outcome", "duration", "message"];

#[derive(Default)]
struct Captured {
	events: Vec<CapturedEvent>,
	invocations: Vec<CapturedInvocation>,
	event_seq: u64,
	handler_seq: u64,
}

impl Captured {
	fn clear(&mut self) {
		self.events.clear();
		self.invocations.clear();
		self.event_seq = 0;
		self.handler_seq = 0;
	}
}

struct Verdict {
	outcome: String,
	message: String,
	duration: Duration,
}

struct TestCases<'a> {
	test: &'a Test,
	namespace: &'a str,
	columns: Vec<&'a LayoutColumn>,
}

impl TestCases<'_> {
	fn values(&self, row: &Row) -> Vec<Value> {
		self.columns.iter().map(|column| row.value(column.slot)).collect()
	}

	fn variables(&self, values: Vec<Value>) -> HashMap<String, Value> {
		let mut variables = HashMap::new();
		for (column, value) in self.columns.iter().zip(values) {
			variables.insert(column.name.clone(), value);
		}
		variables
	}
}

struct TestRun<'a> {
	vm: &'a mut Vm,
	services: &'a Arc<Services>,
	admin: &'a mut AdminTransaction,
	captured: Captured,
	rows: Vec<Vec<Value>>,
}

impl TestRun<'_> {
	fn run_test(&mut self, test: &Test) -> Result<(), ValueError> {
		let namespace = self.namespace_name(test);
		match &test.cases {
			None => self.run_plain(test, &namespace),
			Some(source) => self.run_cases(test, &namespace, source),
		}
	}

	fn namespace_name(&mut self, test: &Test) -> String {
		self.services
			.catalog
			.find_namespace(&mut Transaction::Admin(&mut *self.admin), test.namespace)
			.ok()
			.flatten()
			.map(|namespace| namespace.name().to_string())
			.unwrap_or_else(|| format!("{}", test.namespace.0))
	}

	fn run_plain(&mut self, test: &Test, namespace: &str) -> Result<(), ValueError> {
		let verdict = self.run_body(&test.body, None)?;
		let name = test.name.clone();
		self.push_row(name, namespace, verdict);
		Ok(())
	}

	fn run_cases(&mut self, test: &Test, namespace: &str, source: &str) -> Result<(), ValueError> {
		let result_set = self.load_cases(source)?;
		let columns = case_columns(&result_set);
		if columns.is_empty() {
			return Ok(());
		}
		let cases = TestCases {
			test,
			namespace,
			columns,
		};
		for row in &result_set.rows {
			self.run_case(&cases, row)?;
		}
		Ok(())
	}

	fn load_cases(&mut self, source: &str) -> Result<ResultSet, ValueError> {
		let mut transaction = Transaction::Admin(&mut *self.admin);
		resolve_params(self.vm, self.services, &mut transaction, source)
	}

	fn run_case(&mut self, cases: &TestCases<'_>, row: &Row) -> Result<(), ValueError> {
		let values = cases.values(row);
		let label = format_row_label(&cases.columns, &values);
		let variables = cases.variables(values);
		let named = Some(&variables);
		let verdict = self.run_body(&cases.test.body, named)?;
		let name = format!("{} {}", cases.test.name, label);
		self.push_row(name, cases.namespace, verdict);
		Ok(())
	}

	fn run_body(&mut self, body: &str, named: Option<&HashMap<String, Value>>) -> Result<Verdict, ValueError> {
		self.captured.clear();
		let start = self.services.runtime_context.clock.instant();
		let mut isolated = isolate(self.admin, &mut self.captured);
		let (outcome, message) = run_single(self.vm, self.services, &mut isolated, body, named);
		isolated.restore();
		let duration = duration_since(&start)?;
		let verdict = Verdict {
			outcome,
			message,
			duration,
		};
		Ok(verdict)
	}

	fn push_row(&mut self, name: String, namespace: &str, verdict: Verdict) {
		self.rows.push(vec![
			Value::Utf8(name),
			Value::Utf8(namespace.to_string()),
			Value::Utf8(verdict.outcome),
			Value::Duration(verdict.duration),
			Value::Utf8(verdict.message),
		]);
	}
}

fn case_columns(result_set: &ResultSet) -> Vec<&LayoutColumn> {
	result_set.layout.user_columns().collect()
}

fn isolate<'a>(admin: &'a mut AdminTransaction, captured: &'a mut Captured) -> TestTransaction<'a> {
	TestTransaction::new(
		admin,
		&mut captured.events,
		&mut captured.invocations,
		&mut captured.event_seq,
		&mut captured.handler_seq,
		SessionOp::Admin,
		DenyDefault::new(true),
	)
}

fn duration_since(start: &Instant) -> Result<Duration, ValueError> {
	let elapsed = start.elapsed();
	Ok(Duration::from_nanoseconds(elapsed.as_nanos() as i64)?)
}

fn run_single(
	vm: &mut Vm,
	services: &Arc<Services>,
	isolated: &mut TestTransaction<'_>,
	body: &str,
	named_vars: Option<&HashMap<String, Value>>,
) -> (String, String) {
	let txn = &mut Transaction::Test(Box::new(isolated.reborrow()));
	match services.compiler.compile_exact(txn, body, inject_from_policies) {
		Ok(compiled) => match compiled {
			CompilationResult::Ready(compiled_list) => {
				let saved_ip = vm.ip;
				let mut exec_error = None;

				if let Some(vars) = named_vars {
					for (name, value) in vars {
						if let Err(e) = vm.symbols.set(
							name.clone(),
							Variable::scalar(value.clone()),
							false,
						) {
							return ("error".to_string(), format!("{}", e));
						}
					}
				}

				for compiled_unit in compiled_list.iter() {
					vm.ip = 0;
					let mut test_result = Vec::new();
					if let Err(e) = vm
						.run(services, txn, &compiled_unit.instructions, &mut test_result)
						.map(Outcome::expect_done)
					{
						exec_error = Some(e);
						break;
					}
					if vm.take_returned().is_some() {
						break;
					}
				}

				vm.ip = saved_ip;

				if let Some(ref mut e) = exec_error {
					e.with_rql(body.to_string());
				}

				match classify_outcome(match exec_error {
					None => Ok(()),
					Some(ref e) => Err(e),
				}) {
					TestOutcome::Pass => ("pass".to_string(), String::new()),
					TestOutcome::Fail(msg) => ("fail".to_string(), msg),
					TestOutcome::Error(msg) => ("error".to_string(), msg),
				}
			}
			CompilationResult::Incremental(_) => {
				("error".to_string(), "test body requires incremental compilation".to_string())
			}
		},
		Err(mut e) => {
			e.with_rql(body.to_string());
			("error".to_string(), format!("{}", e))
		}
	}
}

fn resolve_params(
	vm: &mut Vm,
	services: &Arc<Services>,
	txn: &mut Transaction<'_>,
	source: &str,
) -> Result<ResultSet, ValueError> {
	let query = format!("FROM {}", source);
	let compiled = services.compiler.compile_exact(txn, &query, inject_from_policies)?;
	match compiled {
		CompilationResult::Ready(compiled_list) => {
			let saved_ip = vm.ip;
			let mut result_sets = Vec::new();

			for compiled_unit in compiled_list.iter() {
				vm.ip = 0;
				vm.run(services, txn, &compiled_unit.instructions, &mut result_sets)?.expect_done();
			}

			vm.ip = saved_ip;

			match result_sets.into_iter().last() {
				Some(result_set) => Ok(result_set),
				None => Err(internal_error!("params source produced no output")),
			}
		}
		CompilationResult::Incremental(_) => {
			Err(internal_error!("params source requires incremental compilation"))
		}
	}
}

fn format_row_label(columns: &[&LayoutColumn], row_values: &[Value]) -> String {
	let pairs: Vec<String> = columns
		.iter()
		.zip(row_values.iter())
		.map(|(column, value)| format!("{}={}", column.name, value))
		.collect();
	format!("[{}]", pairs.join(", "))
}

pub(crate) fn run_tests(
	vm: &mut Vm,
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	plan: RunTestsNode,
) -> Result<Variable, ValueError> {
	let admin = admin_transaction(tx)?;
	let tests = load_tests(services, admin, &plan.scope)?;
	if tests.is_empty() {
		return report_no_tests();
	}

	let captured = Captured::default();
	let rows = Vec::new();
	let mut run = TestRun {
		vm,
		services,
		admin,
		captured,
		rows,
	};
	for test in &tests {
		run.run_test(test)?;
	}
	report(run.rows)
}

fn admin_transaction<'a>(tx: &'a mut Transaction<'_>) -> Result<&'a mut AdminTransaction, ValueError> {
	match tx {
		Transaction::Admin(admin) => Ok(admin),
		Transaction::Test(test) => Ok(&mut *test.inner),
		_ => Err(ValueError(Box::new(admin_session_required("RUN TESTS requires an admin transaction")))),
	}
}

fn load_tests(
	services: &Services,
	admin: &mut AdminTransaction,
	scope: &RunTestsScope,
) -> Result<Vec<Test>, ValueError> {
	let mut transaction = Transaction::Admin(admin);
	let mut tests = match scope {
		RunTestsScope::All => services.catalog.list_all_tests(&mut transaction)?,
		RunTestsScope::Namespace(namespace) => {
			services.catalog.list_tests_in_namespace(&mut transaction, namespace.def().id())?
		}
		RunTestsScope::Single(namespace, name) => {
			match services.catalog.find_test_by_name(&mut transaction, namespace.def().id(), name)? {
				Some(test) => vec![test],
				None => vec![],
			}
		}
	};
	tests.sort_by(|left, right| left.name.cmp(&right.name));
	Ok(tests)
}

fn report_no_tests() -> Result<Variable, ValueError> {
	result_rows(
		&RESULT_COLUMNS,
		vec![vec![
			Value::Utf8("(no tests found)".to_string()),
			Value::Utf8("".to_string()),
			Value::Utf8("skip".to_string()),
			Value::Duration(Duration::zero()),
			Value::Utf8("".to_string()),
		]],
	)
}

fn report(rows: Vec<Vec<Value>>) -> Result<Variable, ValueError> {
	match rows.is_empty() {
		true => result_rows(&[], rows),
		false => result_rows(&RESULT_COLUMNS, rows),
	}
}
