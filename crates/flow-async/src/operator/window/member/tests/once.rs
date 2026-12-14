// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicUsize, Ordering},
};

use reifydb_routine::function::in_process_functions_default;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
	registry::Routines,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::{Value, value_type::ValueType};

use super::{SIZES, apply, call, insert, member_window_of, members_of, single_window_of, tumbling, txn_at, update};

static CALLS: AtomicUsize = AtomicUsize::new(0);

struct Seen {
	info: RoutineInfo,
}

impl<'a> Routine<FunctionContext<'a>> for Seen {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Any)
	}

	fn execute(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		CALLS.fetch_add(1, Ordering::SeqCst);
		Ok(args.first().cloned().unwrap_or_else(Value::none))
	}
}

impl Function for Seen {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}

fn counting_routines() -> Routines {
	in_process_functions_default(Routines::builder())
		.register_function(Arc::new(Seen {
			info: RoutineInfo::new("test::seen"),
		}))
		.configure()
}

fn calls_during(run: impl FnOnce()) -> usize {
	let before = CALLS.load(Ordering::SeqCst);
	run();
	CALLS.load(Ordering::SeqCst) - before
}

#[test]
fn a_node_of_three_members_evaluates_the_group_key_once_per_input_row() {
	// Fails when the batch is evaluated inside the member loop: three members cost three evaluations per row.
	let single_engine = TestEngine::new();
	let mut single_txn = txn_at(&single_engine, 1);
	let mut single = single_window_of(1, SIZES[0], call("test::seen", "k"), counting_routines());
	let group_engine = TestEngine::new();
	let mut group_txn = txn_at(&group_engine, 1);
	let mut group = member_window_of(
		members_of(SIZES.into_iter().map(tumbling).collect()),
		call("test::seen", "k"),
		counting_routines(),
	)
	.expect("the member window must build");
	let batch = || vec![insert(1, 1, 500, 10), insert(2, 2, 1_500, 5), update(3, 1, 600, 1, 2)];

	let alone = calls_during(|| {
		apply(&mut single_txn, &mut single, 0, batch());
	});
	let grouped = calls_during(|| {
		let emitted = apply(&mut group_txn, &mut group, 0, batch());
		assert_eq!(emitted.targets.len(), 3, "precondition: all three members ran");
	});

	assert!(alone > 0, "precondition: the group key is evaluated through the counted function");
	assert_eq!(grouped, alone, "three members must cost the evaluations of one single window");
}
