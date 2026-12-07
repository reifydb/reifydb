// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod changed;
pub mod event;
pub mod handler;

use std::sync::Arc;

use changed::TestingChanged;
use event::TestingEventsDispatched;
use handler::TestingHandlersInvoked;
use reifydb_routine_abi::registry::RoutinesConfigurator;
use reifydb_value::value::{Value, value_type::ValueType};

pub fn register_testing_native_procedures(builder: RoutinesConfigurator) -> RoutinesConfigurator {
	builder.register_builtin_procedure(Arc::new(TestingEventsDispatched::new()))
		.register_builtin_procedure(Arc::new(TestingHandlersInvoked::new()))
		.register_builtin_procedure(Arc::new(TestingChanged::new("tables")))
		.register_builtin_procedure(Arc::new(TestingChanged::new("views")))
		.register_builtin_procedure(Arc::new(TestingChanged::new("series")))
		.register_builtin_procedure(Arc::new(TestingChanged::new("ringbuffers")))
		.register_builtin_procedure(Arc::new(TestingChanged::new("dictionaries")))
}

fn first_defined_type(values: &[Value]) -> ValueType {
	values.iter()
		.find(|value| !matches!(value, Value::None { .. }))
		.map_or(ValueType::Option(Box::new(ValueType::Any)), Value::get_type)
}
