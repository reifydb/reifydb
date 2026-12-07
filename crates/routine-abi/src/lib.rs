// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

pub mod bridge;
pub mod broadcast;
pub mod context;
pub mod error;
pub mod literal_arguments;
pub mod parity;
pub mod registry;
pub mod value_call;

use std::{any::Any, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use bridge::ValueBridge;
use error::RoutineError;
use literal_arguments::LiteralArguments;
use reifydb_codec::row::view::Row;
use reifydb_core::value::column::view::group_by::{GroupId, GroupRows};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, value_type::ValueType},
};
use serde::{Deserialize, Serialize};

mod internal {
	pub trait Internal {}
}

pub trait Context: Send + Sync + internal::Internal {
	type Output;

	fn call<R: Routine<Self> + ?Sized>(
		routine: &R,
		ctx: &mut Self,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<Self::Output, RoutineError>
	where
		Self: Sized;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FunctionKind {
	Scalar,

	Aggregate,

	Generator,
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

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		let bare: Vec<ValueType> = args.iter().map(|(value_type, _)| value_type.clone()).collect();
		let value_type = self.return_type(&bare);
		if self.propagates_options() && args.iter().any(|(_, nullable)| *nullable) && !value_type.is_option() {
			ValueType::Option(Box::new(value_type))
		} else {
			value_type
		}
	}

	fn propagates_options(&self) -> bool {
		true
	}

	fn attaches_row_metadata(&self) -> bool {
		true
	}

	fn execute(&self, ctx: &mut C, args: &[(FieldRef, ArrayRef)]) -> Result<C::Output, RoutineError>;

	fn execute_value(&self, ctx: &mut C, args: &[Value]) -> Result<Value, RoutineError>
	where
		C: ValueBridge,
	{
		C::execute_value(self, ctx, args)
	}

	fn call(&self, ctx: &mut C, args: &[(FieldRef, ArrayRef)]) -> Result<C::Output, RoutineError> {
		C::call(self, ctx, args)
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AggregateFunctionCapability {
	Retractable,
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
		_constants: &[Option<&(FieldRef, ArrayRef)>],
	) -> Result<Option<Prepared>, RoutineError> {
		Ok(None)
	}

	fn execute_prepared(
		&self,
		ctx: &mut context::FunctionContext<'_>,
		args: &[(FieldRef, ArrayRef)],
		_prepared: Option<&Prepared>,
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		self.call(ctx, args)
	}

	fn prepare_value(
		&self,
		ctx: &mut context::FunctionContext<'_>,
		constants: &[Option<&Value>],
	) -> Result<Option<Prepared>, RoutineError> {
		bridge::prepare(self, ctx, constants)
	}

	fn execute_prepared_value(
		&self,
		ctx: &mut context::FunctionContext<'_>,
		args: &[Value],
		prepared: Option<&Prepared>,
	) -> Result<Value, RoutineError> {
		match prepared {
			Some(_) => bridge::execute_prepared(self, ctx, args, prepared),
			None => self.execute_value(ctx, args),
		}
	}

	fn generate(&self, ctx: &mut context::FunctionContext<'_>, args: &[Value]) -> Result<Vec<Row>, RoutineError> {
		bridge::generate(self, ctx, args)
	}

	fn generate_output(&self, call: &Fragment, input_types: &[(ValueType, bool)]) -> Vec<(String, ValueType)> {
		vec![(call.text().to_string(), self.return_type_of(input_types))]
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

	fn literal_arguments_max(&self) -> LiteralArguments {
		LiteralArguments::new(0)
	}

	fn aggregate_capabilities(&self) -> &[AggregateFunctionCapability] {
		&[]
	}

	fn type_argument_indexes(&self) -> &[usize] {
		&[]
	}

	fn changes_row_count(&self) -> bool {
		false
	}
}

pub trait Procedure: for<'a, 'tx> Routine<context::ProcedureContext<'a, 'tx>> {}

impl<T> Procedure for T where T: for<'a, 'tx> Routine<context::ProcedureContext<'a, 'tx>> {}

pub trait Accumulator: Send + Sync {
	fn update(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError>;
	fn finalize(&mut self) -> Result<(Vec<GroupId>, (FieldRef, ArrayRef)), RoutineError>;
	fn heap_size(&self) -> usize;

	fn update_value(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		self.update(&bridge::columns(args), &vec![(gid, vec![0])])
	}

	fn finalize_value(&mut self) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
		let (groups, column) = self.finalize()?;
		bridge::group_values(self.kind_name(), groups, &column)
	}

	fn kind_name(&self) -> &'static str {
		"accumulator"
	}

	fn retract(&mut self, _args: &[(FieldRef, ArrayRef)], _groups: &GroupRows) -> Result<(), RoutineError> {
		Err(RoutineError::Unsupported {
			op: "retract",
			accumulator: self.kind_name(),
		})
	}
}
