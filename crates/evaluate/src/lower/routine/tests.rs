// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_routine::function::in_process_functions_default;
use reifydb_routine_abi::{Function, registry::Routines};
use reifydb_runtime::context::{RuntimeContext, clock::Clock, spawner::Spawner};
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

use super::RoutineUdf;
use crate::lower::volatile;

fn abs() -> Arc<dyn Function> {
	in_process_functions_default(Routines::builder()).configure().get_scalar_function("math::abs").unwrap()
}

fn abs_at(function: &Arc<dyn Function>, column: u32) -> RoutineUdf {
	RoutineUdf {
		function: function.clone(),
		fragment: Fragment::statement("math::abs", 1, column),
		identity: IdentityId::system(),
		runtime_context: RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build(),
		signature: volatile(),
		prepared: OnceLock::new(),
	}
}

#[test]
fn two_routine_calls_at_different_spans_are_not_equal() {
	let function = abs();
	assert_ne!(abs_at(&function, 1), abs_at(&function, 9));
	assert_eq!(abs_at(&function, 1), abs_at(&function, 1));
}
