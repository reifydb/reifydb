// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod run;

use std::sync::{Arc, LazyLock};

use reifydb_codec::frame::Frame;
use reifydb_core::{internal_error, value::batch::empty_batch};
use reifydb_evaluate::{
	expression::context::EvalContext,
	stack::{SymbolTable, Variable},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql::instruction::Instruction;
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, identity::IdentityId},
};

use super::{
	exec::bound::BoundOps,
	services::Services,
	stack::{ControlFlow, Stack},
};

pub static EMPTY_PARAMS: LazyLock<Params> = LazyLock::new(|| Params::None);

pub struct Vm<'a> {
	pub(crate) ip: usize,
	pub(crate) iteration_count: usize,
	pub(crate) stack: Stack,
	pub symbols: SymbolTable,
	pub control_flow: ControlFlow,
	pub(crate) dispatch_depth: u8,
	pub(crate) emitted_scalar: Option<(Variable, String)>,
	pub(crate) call_result_column: Option<String>,

	pub(crate) ops: BoundOps,

	pub(crate) params: &'a Params,
	pub(crate) routines: &'a Routines,
	pub(crate) runtime_context: &'a RuntimeContext,
	pub(crate) identity: IdentityId,
}

impl<'a> Vm<'a> {
	pub fn from_services(
		symbols: SymbolTable,
		services: &'a Services,
		params: &'a Params,
		identity: IdentityId,
	) -> Self {
		Self {
			ip: 0,
			iteration_count: 0,
			stack: Stack::new(),
			symbols,
			control_flow: ControlFlow::Normal,
			dispatch_depth: 0,
			emitted_scalar: None,
			call_result_column: None,
			ops: BoundOps::new(),
			params,
			routines: &services.routines,
			runtime_context: &services.runtime_context,
			identity,
		}
	}

	pub(crate) fn eval_ctx<'s>(&'s self, statement: &'s StatementContext) -> EvalContext<'s> {
		EvalContext {
			params: self.params,
			symbols: &self.symbols,
			routines: self.routines,
			runtime_context: self.runtime_context,
			statement,
			identity: self.identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		}
	}

	pub(crate) fn run_isolated_body(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		instructions: &[Instruction],
		result: &mut Vec<Frame>,
	) -> Result<(), ValueError> {
		let saved = self.params;
		self.params = &EMPTY_PARAMS;
		let run_result = self.run(services, tx, instructions, result);
		self.params = saved;
		run_result
	}

	pub(crate) fn pop_value(&mut self) -> Result<Value, ValueError> {
		match self.stack.pop()? {
			Variable::Scalar {
				value,
				..
			} => Ok(value),
			_ => Err(internal_error!("Expected scalar value on stack")),
		}
	}
}
