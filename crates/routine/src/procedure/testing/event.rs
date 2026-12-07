// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_core::{internal_error, testing::CapturedEvent};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		system_columns::{column_view, user_columns},
		value_type::ValueType,
	},
};

use crate::procedure::{named_columns, overlay_row, testing::first_defined_type};

static INFO: LazyLock<RoutineInfo> = LazyLock::new(|| RoutineInfo::new("testing::events::dispatched"));

pub struct TestingEventsDispatched;

impl Default for TestingEventsDispatched {
	fn default() -> Self {
		Self::new()
	}
}

impl TestingEventsDispatched {
	pub fn new() -> Self {
		Self
	}
}

impl Procedure for TestingEventsDispatched {
	fn output(&self) -> Option<Vec<(String, ValueType)>> {
		None
	}
}

impl<'a, 'tx> Routine<ProcedureContext<'a, 'tx>> for TestingEventsDispatched {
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
		let events = match ctx.tx {
			Transaction::Test(t) => &**t.events,
			_ => {
				return Err(internal_error!(
					"testing::events::dispatched() requires a test transaction"
				)
				.into());
			}
		};
		let filter_arg = extract_optional_string_param(ctx.params);
		Ok(build_dispatched_events(events, filter_arg.as_deref())?)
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

fn build_dispatched_events(events: &[CapturedEvent], filter_name: Option<&str>) -> Result<ProcedureOutput, ValueError> {
	let filter: Option<(&str, &str)> = filter_name.and_then(|s| {
		let parts: Vec<&str> = s.splitn(2, "::").collect();
		if parts.len() == 2 {
			Some((parts[0], parts[1]))
		} else {
			None
		}
	});

	let events: Vec<_> = events
		.iter()
		.filter(|e| {
			if let Some((ns, name)) = filter {
				e.namespace == ns && e.event == name
			} else {
				true
			}
		})
		.collect();

	if events.is_empty() {
		return Ok(ProcedureOutput::empty());
	}

	let mut field_names: Vec<String> = Vec::new();
	for event in &events {
		for (field, _) in user_columns(&event.columns) {
			let name = field.name().to_string();
			if !field_names.contains(&name) {
				field_names.push(name);
			}
		}
	}

	let mut field_columns: Vec<Vec<Value>> = vec![Vec::with_capacity(events.len()); field_names.len()];

	for event in &events {
		for (i, field_name) in field_names.iter().enumerate() {
			let val = column_view(&event.columns, field_name)?
				.map(|col| col.get_value(0))
				.unwrap_or(Value::none());
			field_columns[i].push(val);
		}
	}

	let mut columns = named_columns(&[
		("sequence", ValueType::Uint64),
		("namespace", ValueType::Utf8),
		("event", ValueType::Utf8),
		("variant", ValueType::Utf8),
		("depth", ValueType::Uint8),
	]);
	for (name, values) in field_names.iter().zip(&field_columns) {
		columns.push((name.clone(), first_defined_type(values)));
	}

	let rows = events
		.iter()
		.enumerate()
		.map(|(index, event)| {
			overlay_row(
				[
					Value::Uint64(event.sequence),
					Value::Utf8(event.namespace.clone()),
					Value::Utf8(event.event.clone()),
					Value::Utf8(event.variant.clone()),
					Value::Uint8(event.depth),
				]
				.into_iter()
				.chain(field_columns.iter().map(|values| values[index].clone())),
			)
		})
		.collect();

	Ok(ProcedureOutput {
		columns,
		rows,
	})
}
