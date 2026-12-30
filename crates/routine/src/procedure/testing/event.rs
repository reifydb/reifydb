// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_model::{internal_error, testing::CapturedEvent};
use reifydb_routine_abi::{
	Procedure, Routine, RoutineInfo, context::ProcedureContext, error::RoutineError, output::ProcedureOutput,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::procedure::{named_columns, overlay_row, testing::declared_type};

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
	fn output(&self) -> Option<Vec<(String, TypeSpec)>> {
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
		for column in event.layout.user_columns() {
			if !field_names.contains(&column.name) {
				field_names.push(column.name.clone());
			}
		}
	}

	let types = field_names
		.iter()
		.map(|name| declared_type(events.iter().map(|event| &event.layout), name))
		.collect::<Result<Vec<_>, ValueError>>()?;

	let mut field_columns: Vec<Vec<Value>> = vec![Vec::with_capacity(events.len()); field_names.len()];

	for event in &events {
		let values = event.layout.values(&event.row);
		for (i, field_name) in field_names.iter().enumerate() {
			let val = event
				.layout
				.position(field_name)
				.map_or(Value::none_of(types[i].clone()), |position| values[position].clone());
			field_columns[i].push(val);
		}
	}

	let mut columns = named_columns(&[
		("sequence", TypeSpec::bare(ValueType::Uint64)),
		("namespace", TypeSpec::bare(ValueType::Utf8)),
		("event", TypeSpec::bare(ValueType::Utf8)),
		("variant", TypeSpec::bare(ValueType::Utf8)),
		("depth", TypeSpec::bare(ValueType::Uint8)),
	]);
	for (name, declared) in field_names.iter().zip(&types) {
		columns.push((name.clone(), TypeSpec::optional(declared.clone())));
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
