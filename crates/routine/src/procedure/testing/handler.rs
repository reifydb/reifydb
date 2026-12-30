// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_model::{internal_error, testing::CapturedInvocation};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::{named_columns, overlay_row};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("testing::handlers::invoked"));

pub struct TestingHandlersInvoked;

impl Default for TestingHandlersInvoked {
	fn default() -> Self {
		Self::new()
	}
}

impl TestingHandlersInvoked {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for TestingHandlersInvoked {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for TestingHandlersInvoked {
	fn info(&self) -> &RoutineInfo {
		&INFO
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(
		&self,
		ctx: &mut ProcedureContext<'a, 'tx>,
		_args: &[Value],
	) -> Result<ProcedureOutput, RoutineError> {
		let invocations = match ctx.tx {
			Transaction::Test(t) => &**t.invocations,
			_ => {
				return Err(internal_error!(
					"testing::handlers::invoked() requires a test transaction"
				)
				.into());
			}
		};
		let filter_arg = extract_optional_string_param(ctx.params);
		Ok(build_invocations(invocations, filter_arg.as_deref()))
	}
}

fn extract_optional_string_param(params: &Params) -> Option<String> {
	match params {
		Params::Ordinal(args) if !args.is_empty() => match &args[0] {
			Value::Utf8(s) => Some(s.clone()),
			_ => None,
		},
		_ => None,
	}
}

fn build_invocations(invocations: &[CapturedInvocation], filter_name: Option<&str>) -> ProcedureOutput {
	let filter: Option<(&str, &str)> = filter_name.and_then(|s| {
		let parts: Vec<&str> = s.splitn(2, "::").collect();
		if parts.len() == 2 {
			Some((parts[0], parts[1]))
		} else {
			None
		}
	});

	let invocations: Vec<_> = invocations
		.iter()
		.filter(|inv| {
			if let Some((ns, name)) = filter {
				inv.namespace == ns && inv.handler == name
			} else {
				true
			}
		})
		.collect();

	if invocations.is_empty() {
		return ProcedureOutput::empty();
	}

	let rows = invocations
		.iter()
		.map(|inv| {
			overlay_row([
				Value::Uint64(inv.sequence),
				Value::Utf8(inv.namespace.clone()),
				Value::Utf8(inv.handler.clone()),
				Value::Utf8(inv.event.clone()),
				Value::Utf8(inv.variant.clone()),
				Value::Duration(inv.duration),
				Value::Utf8(inv.outcome.clone()),
				Value::Utf8(inv.message.clone()),
			])
		})
		.collect();

	ProcedureOutput {
		columns: named_columns(&[
			("sequence", TypeSpec::bare(ValueType::Uint64)),
			("namespace", TypeSpec::bare(ValueType::Utf8)),
			("handler", TypeSpec::bare(ValueType::Utf8)),
			("event", TypeSpec::bare(ValueType::Utf8)),
			("variant", TypeSpec::bare(ValueType::Utf8)),
			("duration", TypeSpec::bare(ValueType::Duration)),
			("outcome", TypeSpec::bare(ValueType::Utf8)),
			("message", TypeSpec::bare(ValueType::Utf8)),
		]),
		rows,
	}
}
