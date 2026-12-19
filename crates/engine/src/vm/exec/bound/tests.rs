// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::registry::Routines;
use reifydb_rql_evaluate::{expression::context::EvalContext, stack::SymbolTable};
use reifydb_runtime::context::{RuntimeContext, clock::Clock, spawner::Spawner, statement::StatementContext};
use reifydb_value::{
	params::Params,
	value::{Value, identity::IdentityId, value_type::ValueType},
};

use super::*;

fn with_ctx(check: impl FnOnce(&EvalContext, &StatementContext)) {
	let runtime_context = RuntimeContext::builder(Spawner::inline()).clock(Clock::Real).build();
	let statement = StatementContext {
		time: runtime_context.clock.now(),
	};
	let (params, symbols, routines) = (Params::None, SymbolTable::new(), Routines::empty());
	let ctx = EvalContext {
		target: None,
		take: None,
		params: &params,
		symbols: &symbols,
		routines: &routines,
		runtime_context: &runtime_context,
		statement: &statement,
		identity: IdentityId::system(),
	};
	check(&ctx, &statement);
}

fn typed(value_type: ValueType) -> FieldType {
	FieldType::from(value_type)
}

#[test]
fn cmp_eq_answers_equal_and_unequal_operands_of_one_type() {
	// A CmpEq bound to another comparison, or answering a constant, fails one of the two answers.
	with_ctx(|ctx, statement| {
		let mut ops = BoundOps::new();
		let int4 = typed(ValueType::Int32);
		let op = ops.bound(VmOp::CmpEq, &[int4.clone(), int4.clone()], &[false, false], ctx).unwrap();
		assert_eq!(op.eval(&[Value::Int32(7), Value::Int32(7)], statement).unwrap(), Value::Bool(true));
		assert_eq!(op.eval(&[Value::Int32(7), Value::Int32(8)], statement).unwrap(), Value::Bool(false));
	});
}

#[test]
fn cmp_eq_promotes_mixed_numeric_operands_as_the_tree_does() {
	// Operands bound in the wrong slots or without the tree's promotion would not find 2 equal to 2.0.
	with_ctx(|ctx, statement| {
		let mut ops = BoundOps::new();
		let op = ops
			.bound(VmOp::CmpEq, &[typed(ValueType::Int32), typed(ValueType::Float64)], &[false, false], ctx)
			.unwrap();
		assert_eq!(op.eval(&[Value::Int32(2), Value::float64(2.0)], statement).unwrap(), Value::Bool(true));
		assert_eq!(op.eval(&[Value::Int32(3), Value::float64(2.0)], statement).unwrap(), Value::Bool(false));
	});
}

#[test]
fn cmp_eq_with_a_none_operand_answers_none() {
	// A none operand compared as a value instead of propagating none would answer false.
	with_ctx(|ctx, statement| {
		let mut ops = BoundOps::new();
		let optional = FieldType {
			optional: true,
			..typed(ValueType::Int32)
		};
		let op = ops
			.bound(VmOp::CmpEq, &[optional.clone(), typed(ValueType::Int32)], &[false, false], ctx)
			.unwrap();
		let answer = op.eval(&[Value::none_of(ValueType::Int32), Value::Int32(1)], statement).unwrap();
		assert!(matches!(answer, Value::None { .. }), "none = 1 answered {answer:?}");
	});
}

#[test]
fn one_tree_is_bound_per_operation_and_operand_types() {
	// A cache that ignores its key would bind again on every lookup, or hand one type pair's tree to another.
	with_ctx(|ctx, _| {
		let mut ops = BoundOps::new();
		let (int4, int8) = (typed(ValueType::Int32), typed(ValueType::Int64));
		ops.bound(VmOp::CmpEq, &[int4.clone(), int4.clone()], &[false, false], ctx).unwrap();
		ops.bound(VmOp::CmpEq, &[int4.clone(), int4.clone()], &[false, false], ctx).unwrap();
		assert_eq!(ops.bound.len(), 1);
		ops.bound(VmOp::CmpEq, &[int4.clone(), int8.clone()], &[false, false], ctx).unwrap();
		ops.bound(VmOp::CmpEq, &[int8.clone(), int4.clone()], &[false, false], ctx).unwrap();
		assert_eq!(ops.bound.len(), 3);
		let found = ops.bound(VmOp::CmpEq, &[int4.clone(), int8.clone()], &[false, false], ctx).unwrap();
		assert_eq!(found.operands, [int4.clone(), int8.clone()]);
		assert_eq!(ops.bound.len(), 3);
	});
}
