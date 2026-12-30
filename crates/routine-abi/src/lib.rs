// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod analyze;
pub mod context;
pub mod error;
pub mod literal_arguments;
pub mod output;
pub mod registry;
pub mod value_call;

use std::{any::Any, sync::Arc};

use error::RoutineError;
use literal_arguments::LiteralArguments;
use reifydb_codec::row::view::Row;
use reifydb_model::value::group::GroupId;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use serde::{Deserialize, Serialize};

mod internal {
	pub trait Internal {}
}

pub trait Context: Send + Sync + internal::Internal {
	type Args: ?Sized;
	type Output;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FunctionKind {
	Scalar,

	Aggregate,
}

#[derive(Debug, Clone)]
pub struct RoutineInfo {
	pub name: String,
	pub description: Option<String>,
}

impl RoutineInfo {
	pub fn new(name: &str) -> Self {
		Self {
			name: name.to_string(),
			description: None,
		}
	}
}

pub trait Routine<C: Context>: Send + Sync {
	fn info(&self) -> &RoutineInfo;

	fn return_type(&self, input_types: &[ValueType]) -> ValueType;

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		let bare: Vec<ValueType> = args.iter().map(|arg| arg.value_type.clone()).collect();
		TypeSpec {
			value_type: self.return_type(&bare),
			optional: self.propagates_options() && args.iter().any(|arg| arg.optional),
		}
	}

	fn propagates_options(&self) -> bool {
		true
	}

	fn attaches_row_metadata(&self) -> bool {
		true
	}

	fn execute(&self, ctx: &mut C, args: &C::Args) -> Result<C::Output, RoutineError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LiteralKind {
	None,
	Bool,
	Number,
	Text,
	Temporal,
	Duration,
}

#[derive(Debug, Clone, PartialEq)]
pub struct LiteralArgument {
	pub kind: LiteralKind,
	pub fragment: Fragment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arity {
	Exact(usize),
	Range(usize, usize),
	AtLeast(usize),
	Any,
}

impl Arity {
	pub fn check(self, function: &Fragment, actual: usize) -> Result<(), RoutineError> {
		let (accepted, expected) = match self {
			Arity::Exact(count) => (actual == count, count),
			Arity::Range(min, max) => ((min..=max).contains(&actual), min),
			Arity::AtLeast(min) => (actual >= min, min),
			Arity::Any => (true, 0),
		};
		if accepted {
			return Ok(());
		}
		Err(RoutineError::FunctionArityMismatch {
			function: function.clone(),
			expected,
			actual,
		})
	}
}

pub type Prepared = Arc<dyn Any + Send + Sync>;

pub trait Function: for<'a> Routine<context::FunctionContext<'a>> {
	fn kinds(&self) -> &[FunctionKind];

	fn prepare(
		&self,
		_ctx: &mut context::FunctionContext<'_>,
		_constants: &[Option<&Value>],
	) -> Result<Option<Prepared>, RoutineError> {
		Ok(None)
	}

	fn execute_prepared(
		&self,
		ctx: &mut context::FunctionContext<'_>,
		args: &[Value],
		_prepared: Option<&Prepared>,
	) -> Result<Value, RoutineError> {
		self.execute(ctx, args)
	}

	fn arity(&self) -> Arity;

	fn check_types(&self, _call: &Fragment, _input_types: &[ValueType]) -> Result<(), RoutineError> {
		Ok(())
	}

	fn accumulator(
		&self,
		_ctx: &mut context::FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(None)
	}

	fn accumulator_output(
		&self,
		_call: &Fragment,
		input: &FieldType,
		_literals: &[LiteralArgument],
	) -> Result<FieldType, RoutineError> {
		let output = self.return_type_of(&[TypeSpec {
			value_type: input.value_type.clone(),
			optional: input.optional,
		}]);
		Ok(FieldType {
			optional: output.optional,
			..FieldType::from(output.value_type)
		})
	}

	fn answers_alike_when_repeated(&self) -> bool {
		true
	}

	fn literal_arguments_max(&self) -> LiteralArguments {
		LiteralArguments::new(0)
	}

	fn type_argument_indexes(&self) -> &[usize] {
		&[]
	}
}

pub trait Procedure: for<'a, 'tx> Routine<context::ProcedureContext<'a, 'tx>> {
	fn output(&self) -> Option<Vec<(String, TypeSpec)>>;
}

pub type GeneratedRows = Box<dyn Iterator<Item = Row> + Send + Sync>;

pub trait Generator: for<'a> Routine<context::GeneratorContext<'a>> {
	fn arity(&self) -> Arity;

	fn stream(
		&self,
		ctx: &mut context::GeneratorContext<'_>,
		args: &[Value],
	) -> Result<GeneratedRows, RoutineError> {
		let rows = self.execute(ctx, args)?;
		Ok(Box::new(rows.into_iter()))
	}

	fn output(&self, call: &Fragment, input_types: &[TypeSpec]) -> Vec<(String, TypeSpec)>;
}

pub trait Accumulator: Send + Sync {
	fn update(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError>;
	fn finalize(&mut self) -> Result<(TypeSpec, Vec<(GroupId, Value)>), RoutineError>;
	fn heap_size(&self) -> usize;
}
