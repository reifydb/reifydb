// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod changed;
pub mod event;
pub mod handler;

use std::sync::Arc;

use changed::TestingChanged;
use event::TestingEventsDispatched;
use handler::TestingHandlersInvoked;
use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{internal_err, internal_error};
use reifydb_routine_abi::registry::RoutinesConfigurator;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

pub fn register_testing_native_procedures(builder: RoutinesConfigurator) -> RoutinesConfigurator {
	builder.register_builtin_procedure(Arc::new(TestingEventsDispatched::new()))
		.register_builtin_procedure(Arc::new(TestingHandlersInvoked::new()))
		.register_builtin_procedure(Arc::new(TestingChanged::new("tables")))
		.register_builtin_procedure(Arc::new(TestingChanged::new("views")))
		.register_builtin_procedure(Arc::new(TestingChanged::new("series")))
		.register_builtin_procedure(Arc::new(TestingChanged::new("ringbuffers")))
		.register_builtin_procedure(Arc::new(TestingChanged::new("dictionaries")))
}

fn declared_type<'a>(layouts: impl Iterator<Item = &'a RowLayout>, name: &str) -> Result<ValueType, ValueError> {
	let mut found: Option<ValueType> = None;
	for layout in layouts {
		let Some(column) = layout.user_columns().find(|column| column.name == name) else {
			continue;
		};
		let declared = &column.field_type.value_type;
		match &found {
			None => found = Some(declared.clone()),
			Some(seen) if seen != declared => {
				return internal_err!(
					"column {} is declared as both {:?} and {:?}",
					name,
					seen,
					declared
				);
			}
			Some(_) => {}
		}
	}
	found.ok_or_else(|| internal_error!("column {} has no declared type", name))
}
