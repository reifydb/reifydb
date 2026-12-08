// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_evaluate::tree::{Layout, ResolvedExpr};
use reifydb_runtime::context::RuntimeContext;

use crate::common::{Env, arith, call, compare, number, registry, rows, text};

#[test]
fn a_nested_row_changing_call_is_typed_at_compile_as_it_evaluates() {
	// A compile type that differs from what the nested series builds would mistype the column before any row runs.
	let env = Env::with_routines(registry(), RuntimeContext::testing(0, 0));
	let expression = call("math::abs", vec![call("gen::series", vec![number("1"), number("3")])]);
	let resolved = ResolvedExpr::new(expression, "test");

	let bound = resolved.bind_field(&Layout::of(rows(3).schema()), &env.ctx(rows(3))).unwrap();
	let (evaluated, _) = resolved.evaluate(&env.ctx(rows(3))).unwrap();

	assert_eq!(bound.data_type(), evaluated.data_type());
	assert_eq!(bound.extension_type_name(), evaluated.extension_type_name());
}

#[test]
fn a_whole_row_changing_call_is_typed_at_compile_without_running_it() {
	// The direct plan has no tree, so without its own typing a lone series would have no compile type at all.
	let env = Env::with_routines(registry(), RuntimeContext::testing(0, 0));
	let expression = call("gen::series", vec![number("1"), number("3")]);
	let resolved = ResolvedExpr::new(expression, "test");

	let bound = resolved.bind_field(&Layout::of(rows(1).schema()), &env.ctx(rows(1))).unwrap();
	let (evaluated, _) = resolved.evaluate(&env.ctx(rows(1))).unwrap();

	assert_eq!(bound.data_type(), evaluated.data_type());
}

#[test]
fn a_compile_type_error_inside_a_spliced_expression_still_surfaces() {
	// Typing the splice must still bind the outer expression, otherwise a bad operand would pass compile silently.
	let env = Env::with_routines(registry(), RuntimeContext::testing(0, 0));
	let expression =
		compare("==", arith("+", call("gen::series", vec![number("1"), number("3")]), number("1")), text("a"));
	let resolved = ResolvedExpr::new(expression, "test");

	let error = resolved.bind_field(&Layout::of(rows(3).schema()), &env.ctx(rows(3))).unwrap_err();
	let evaluated = resolved.evaluate(&env.ctx(rows(3))).unwrap_err();

	assert_eq!(error.code, evaluated.code, "{error:?}");
}
