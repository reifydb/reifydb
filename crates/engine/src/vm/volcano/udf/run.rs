// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_rql_evaluate::{
	expression::udf_extract::ExtractedUdf,
	stack::{SymbolTable, Variable, strip_dollar_prefix},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::field::FieldType},
};
use tracing::instrument;

use crate::vm::{
	exec::call::collect_call_result,
	vm::{EMPTY_PARAMS, Vm, suspend::Outcome},
	volcano::{query::QueryContext, udf::enter_query_call},
};

pub(crate) struct UdfRun {
	vm: Vm,
	emitted: Vec<ResultSet>,
}

impl UdfRun {
	pub(crate) fn new(
		context: &QueryContext,
		udf: &ExtractedUdf,
		arguments: Vec<Value>,
		parameter_types: &[FieldType],
	) -> Result<Self, ValueError> {
		let symbols = bind_symbols(context, udf, arguments, parameter_types)?;
		let vm = Vm::from_services(symbols, &context.services, EMPTY_PARAMS.clone(), context.identity);
		Ok(Self {
			vm,
			emitted: Vec::new(),
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::vm")]
	pub(crate) fn start(
		&mut self,
		rx: &mut Transaction<'_>,
		context: &QueryContext,
		udf: &ExtractedUdf,
	) -> Result<Outcome, ValueError> {
		self.vm.run(&context.services, rx, &udf.callable.body, &mut self.emitted)
	}

	#[instrument(level = "trace", skip_all, name = "volcano::udf_eval::vm_resume")]
	pub(crate) fn resume(
		&mut self,
		rx: &mut Transaction<'_>,
		context: &QueryContext,
	) -> Result<Outcome, ValueError> {
		self.vm.resume(&context.services, rx, &mut self.emitted)
	}

	pub(crate) fn finish(mut self) -> Value {
		let result = collect_call_result(&mut self.vm, &mut self.emitted, 0);
		returned_value(result)
	}
}

pub(crate) fn run_on_vm(
	rx: &mut Transaction<'_>,
	context: &QueryContext,
	udf: &ExtractedUdf,
	arguments: Vec<Value>,
	parameter_types: &[FieldType],
) -> Result<Value, ValueError> {
	let mut run = UdfRun::new(context, udf, arguments, parameter_types)?;
	run.start(rx, context, udf)?.expect_done();
	Ok(run.finish())
}

fn bind_symbols(
	context: &QueryContext,
	udf: &ExtractedUdf,
	arguments: Vec<Value>,
	parameter_types: &[FieldType],
) -> Result<SymbolTable, ValueError> {
	let mut symbols = context.symbols.clone();
	enter_query_call(&mut symbols, context.symbols.callee(&udf.fragment), &udf.fragment)?;
	for (name, shared) in &udf.callable.captured {
		symbols.set(name.clone(), shared.variable().clone(), true)?;
	}
	for ((parameter, value), field_type) in udf.callable.parameters.iter().zip(arguments).zip(parameter_types) {
		let name = strip_dollar_prefix(parameter.name.text()).to_string();
		symbols.set(name, Variable::typed_scalar(value, field_type.clone()), true)?;
	}
	Ok(symbols)
}

fn returned_value(result: Variable) -> Value {
	match result {
		Variable::Scalar {
			value,
			..
		} => value,
		Variable::Rows {
			layout,
			rows,
		} => {
			let mut users = layout.user_columns();
			match (users.next(), users.next(), rows.as_slice()) {
				(Some(column), None, [row]) => row.value(column.slot),
				_ => Value::none(),
			}
		}
		_ => Value::none(),
	}
}
