// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::internal_error;
use reifydb_rql_plan::{
	instruction::{CompiledFunction, Instruction},
	nodes::{EnvironmentNode, FunctionParameter},
	query::QueryPlan,
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::{
	expression::context::EvalContext,
	stack::{BodyTyper, Callable, SymbolTable, Variable, infer_return_type},
};

struct NoTyper;

impl BodyTyper for NoTyper {
	fn query(
		&mut self,
		_: &QueryPlan,
		_: &[(String, Variable)],
		_: &[CompiledFunction],
	) -> Result<RowLayout, ValueError> {
		Err(internal_error!("no query expected"))
	}

	fn procedure(&mut self, _: &Fragment) -> Result<Option<RowLayout>, ValueError> {
		Ok(None)
	}

	fn statement(&mut self, _: &Instruction) -> ValueError {
		internal_error!("no statement expected")
	}
}

struct Catalog {
	query: Result<RowLayout, String>,
	procedure: Result<Option<RowLayout>, String>,
	seen: Vec<String>,
}

impl BodyTyper for Catalog {
	fn query(
		&mut self,
		_: &QueryPlan,
		variables: &[(String, Variable)],
		_: &[CompiledFunction],
	) -> Result<RowLayout, ValueError> {
		self.seen.extend(variables.iter().map(|(name, _)| name.clone()));
		self.query.clone().map_err(|message| internal_error!("{}", message))
	}

	fn procedure(&mut self, name: &Fragment) -> Result<Option<RowLayout>, ValueError> {
		self.seen.push(name.text().to_string());
		self.procedure.clone().map_err(|message| internal_error!("{}", message))
	}

	fn statement(&mut self, _: &Instruction) -> ValueError {
		internal_error!("declare a return type")
	}
}

fn result_set(columns: &[(&str, ValueType)]) -> RowLayout {
	RowLayout::overlay(
		columns.iter().map(|(name, value_type)| (name.to_string(), FieldType::from(value_type.clone()))),
	)
	.unwrap()
}

fn call(name: &str, arity: u8) -> Instruction {
	Instruction::Call {
		name: Fragment::internal(name),
		arity,
		is_procedure_call: false,
		type_arguments: Vec::new(),
	}
}

fn parameter(name: &str) -> FunctionParameter {
	FunctionParameter {
		name: Fragment::internal(name),
		type_constraint: None,
	}
}

fn callable(parameters: &[&str], body: Vec<Instruction>) -> Callable {
	Callable {
		parameters: parameters.iter().map(|name| parameter(name)).collect(),
		body: body.into(),
		captured: HashMap::new(),
		return_type: None,
	}
}

fn load(name: &str) -> Instruction {
	Instruction::LoadVar(Fragment::internal(name))
}

#[test]
fn the_body_type_follows_the_argument_type_not_a_fixed_any() {
	// An untyped body must take its type from the arguments, otherwise the column would fall back to Any.
	let body = vec![
		load("$x"),
		Instruction::PushConst(Value::float64(1.0)),
		Instruction::Add,
		Instruction::ReturnValue,
	];
	let ctx = EvalContext::testing();

	let float = infer_return_type(
		&callable(&["$x"], body.clone()),
		&[TypeSpec::bare(ValueType::Float64)],
		&ctx,
		&mut NoTyper,
	)
	.unwrap();
	let boolean =
		infer_return_type(&callable(&["$x"], body), &[TypeSpec::bare(ValueType::Bool)], &ctx, &mut NoTyper);

	assert_eq!(float, TypeSpec::bare(ValueType::Float64));
	assert!(boolean.is_err(), "a bool plus a float must not type: {boolean:?}");
}

#[test]
fn a_branch_returning_none_takes_the_type_of_the_other_branch() {
	// A none branch fits any type, so without that rule an optional result would be refused or typed from none.
	let body = vec![
		load("$x"),
		Instruction::PushConst(Value::int32(0)),
		Instruction::CmpGt,
		Instruction::JumpIfFalsePop(6),
		load("$x"),
		Instruction::ReturnValue,
		Instruction::PushNone,
		Instruction::ReturnValue,
	];

	let result = infer_return_type(
		&callable(&["$x"], body),
		&[TypeSpec::bare(ValueType::Int32)],
		&EvalContext::testing(),
		&mut NoTyper,
	)
	.unwrap();

	assert_eq!(result, TypeSpec::optional(ValueType::Int32));
}

#[test]
fn branches_of_unrelated_types_are_refused_at_compile() {
	// Two branches with no common type would build a column of mixed values, so compile must fail instead.
	let body = vec![
		load("$x"),
		Instruction::JumpIfFalsePop(4),
		Instruction::PushConst(Value::utf8("yes")),
		Instruction::ReturnValue,
		Instruction::PushConst(Value::bool(false)),
		Instruction::ReturnValue,
	];

	let result = infer_return_type(
		&callable(&["$x"], body),
		&[TypeSpec::bare(ValueType::Bool)],
		&EvalContext::testing(),
		&mut NoTyper,
	);

	assert!(result.is_err(), "utf8 and bool branches must not join: {result:?}");
}

#[test]
fn a_body_that_only_returns_none_has_no_type() {
	// Typing an always-none body from its missing values would bring back the Any column the rule forbids.
	let body = vec![Instruction::PushNone, Instruction::ReturnValue];

	let result = infer_return_type(&callable(&[], body), &[], &EvalContext::testing(), &mut NoTyper);

	assert!(result.is_err(), "an always-none body must not type: {result:?}");
}

#[test]
fn a_call_takes_its_type_from_the_function_it_calls() {
	// Without typing the called function the call would have no type to join with the other branch.
	let body = vec![
		load("$n"),
		Instruction::PushConst(Value::int32(2)),
		Instruction::CmpLt,
		Instruction::JumpIfFalsePop(6),
		load("$n"),
		Instruction::ReturnValue,
		load("$n"),
		Instruction::Call {
			name: Fragment::internal("below"),
			arity: 1,
			is_procedure_call: false,
			type_arguments: Vec::new(),
		},
		Instruction::ReturnValue,
	];
	let mut symbols = SymbolTable::new();
	symbols.define_function(
		"below".to_string(),
		CompiledFunction {
			name: Fragment::internal("below"),
			parameters: vec![parameter("$n")],
			return_type: None,
			body: vec![load("$n"), Instruction::ReturnValue].into(),
			calls: Vec::new().into(),
		},
	)
	.unwrap();
	let ctx = EvalContext {
		symbols: &symbols,
		..EvalContext::testing()
	};

	let result =
		infer_return_type(&callable(&["$n"], body), &[TypeSpec::bare(ValueType::Int64)], &ctx, &mut NoTyper)
			.unwrap();

	assert_eq!(result, TypeSpec::bare(ValueType::Int64));
}

#[test]
fn a_loop_settles_on_the_type_its_variable_keeps() {
	// The back edge revisits the loop head, so without the visit check typing would never end.
	let body = vec![
		load("$x"),
		Instruction::DeclareVar(Fragment::internal("$acc")),
		load("$acc"),
		Instruction::PushConst(Value::float64(1.0)),
		Instruction::Add,
		Instruction::StoreVar(Fragment::internal("$acc")),
		load("$acc"),
		Instruction::PushConst(Value::float64(10.0)),
		Instruction::CmpLt,
		Instruction::JumpIfTruePop(2),
		load("$acc"),
		Instruction::ReturnValue,
	];

	let result = infer_return_type(
		&callable(&["$x"], body),
		&[TypeSpec::bare(ValueType::Float64)],
		&EvalContext::testing(),
		&mut NoTyper,
	)
	.unwrap();

	assert_eq!(result, TypeSpec::bare(ValueType::Float64));
}

#[test]
fn a_procedure_call_takes_the_first_column_of_its_declared_output() {
	// A procedure result typed from anything but its declared output would need the call to run at compile.
	let body = vec![load("$x"), call("ns::lookup", 1), Instruction::ReturnValue];
	let mut typer = Catalog {
		query: Err("no query expected".to_string()),
		procedure: Ok(Some(result_set(&[("name", ValueType::Utf8), ("age", ValueType::Int32)]))),
		seen: Vec::new(),
	};

	let result = infer_return_type(
		&callable(&["$x"], body),
		&[TypeSpec::bare(ValueType::Int32)],
		&EvalContext::testing(),
		&mut typer,
	)
	.unwrap();

	assert_eq!(result, TypeSpec::bare(ValueType::Utf8));
	assert_eq!(typer.seen, vec!["ns::lookup".to_string()]);
}

#[test]
fn a_procedure_without_output_is_refused_not_typed_as_any() {
	// Swallowing the refusal would type the call from nothing and bring back an Any column.
	let body = vec![call("ns::opaque", 0), Instruction::ReturnValue];
	let mut typer = Catalog {
		query: Err("no query expected".to_string()),
		procedure: Err("ns::opaque declares no output, declare a return type".to_string()),
		seen: Vec::new(),
	};

	let result = infer_return_type(&callable(&[], body), &[], &EvalContext::testing(), &mut typer);

	let error = result.unwrap_err();
	assert!(format!("{error:?}").contains("declare a return type"), "{error:?}");
}

#[test]
fn a_query_body_is_typed_from_its_plan_with_the_parameters_in_scope() {
	// A query typed without the parameters in scope would fail to bind a filter on them, or be typed from its rows.
	let body = vec![Instruction::Query(QueryPlan::Environment(EnvironmentNode {})), Instruction::ReturnValue];
	let mut typer = Catalog {
		query: Ok(result_set(&[("total", ValueType::Float64), ("label", ValueType::Utf8)])),
		procedure: Ok(None),
		seen: Vec::new(),
	};

	let result = infer_return_type(
		&callable(&["$x"], body),
		&[TypeSpec::bare(ValueType::Int32)],
		&EvalContext::testing(),
		&mut typer,
	)
	.unwrap();

	assert_eq!(result, TypeSpec::bare(ValueType::Float64));
	assert_eq!(typer.seen, vec!["x".to_string()]);
}

#[test]
fn a_query_with_a_remote_source_is_refused_not_typed_as_any() {
	// A remote source can only be typed by fetching, so the refusal must reach the caller instead of an Any type.
	let body = vec![Instruction::Query(QueryPlan::Environment(EnvironmentNode {})), Instruction::ReturnValue];
	let mut typer = Catalog {
		query: Err("a remote source, declare a return type".to_string()),
		procedure: Ok(None),
		seen: Vec::new(),
	};

	let result = infer_return_type(&callable(&[], body), &[], &EvalContext::testing(), &mut typer);

	let error = result.unwrap_err();
	assert!(format!("{error:?}").contains("declare a return type"), "{error:?}");
}
