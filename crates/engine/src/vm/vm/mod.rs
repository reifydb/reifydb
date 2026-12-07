// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod run;

use std::sync::{Arc, LazyLock};

use arrow_array::RecordBatch;
use arrow_buffer::BooleanBuffer;
use reifydb_core::{
	internal_error,
	value::batch::{
		empty_batch,
		scalar::{is_scalar, scalar_value},
		single_row,
	},
};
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
	fragment::Fragment,
	params::Params,
	value::{Value, constraint::TypeConstraint, frame::frame::Frame, identity::IdentityId},
};

use super::{
	exec::{
		comparison::{CompareExprs, LogicExprs},
		logic::MembershipExprs,
		mask::{LoopMaskState, MaskFrame},
	},
	services::Services,
	stack::{ControlFlow, Stack},
};

pub static EMPTY_PARAMS: LazyLock<Params> = LazyLock::new(|| Params::None);

#[derive(Clone, Default)]
pub(crate) struct UdfCall {
	pub fragment: Fragment,
	pub return_type: Option<TypeConstraint>,
}

pub struct Vm<'a> {
	pub(crate) ip: usize,
	pub(crate) iteration_count: usize,
	pub(crate) stack: Stack,
	pub symbols: SymbolTable,
	pub control_flow: ControlFlow,
	pub(crate) dispatch_depth: u8,

	pub(crate) batch_size: usize,

	pub(crate) active_mask: Option<BooleanBuffer>,

	pub(crate) mask_stack: Vec<MaskFrame>,

	pub(crate) loop_mask_stack: Vec<LoopMaskState>,

	pub(crate) returned_mask: Option<BooleanBuffer>,

	pub(crate) pending_return: Option<Variable>,

	pub(crate) udf_call: UdfCall,

	pub(crate) compare: CompareExprs,
	pub(crate) logic: LogicExprs,
	pub(crate) membership: MembershipExprs,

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
		Self::build(
			symbols,
			1,
			UdfCall::default(),
			params,
			&services.routines,
			&services.runtime_context,
			identity,
		)
	}

	pub(crate) fn with_batch_size_from_services(
		symbols: SymbolTable,
		batch_size: usize,
		udf_call: UdfCall,
		services: &'a Services,
		params: &'a Params,
		identity: IdentityId,
	) -> Self {
		Self::build(
			symbols,
			batch_size,
			udf_call,
			params,
			&services.routines,
			&services.runtime_context,
			identity,
		)
	}

	fn build(
		symbols: SymbolTable,
		batch_size: usize,
		udf_call: UdfCall,
		params: &'a Params,
		routines: &'a Routines,
		runtime_context: &'a RuntimeContext,
		identity: IdentityId,
	) -> Self {
		Self {
			ip: 0,
			iteration_count: 0,
			stack: Stack::new(),
			symbols,
			control_flow: ControlFlow::Normal,
			dispatch_depth: 0,
			batch_size,
			active_mask: None,
			mask_stack: Vec::new(),
			loop_mask_stack: Vec::new(),
			returned_mask: None,
			pending_return: None,
			udf_call,
			compare: CompareExprs::new(),
			logic: LogicExprs::new(),
			membership: MembershipExprs::new(),
			params,
			routines,
			runtime_context,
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
			row_count: self.batch_size,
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
			Variable::Columns {
				batch: c,
			} if is_scalar(&c) => scalar_value(&c),
			_ => Err(internal_error!("Expected scalar value on stack")),
		}
	}

	pub(crate) fn pop_as_columns(&mut self) -> Result<RecordBatch, ValueError> {
		match self.stack.pop()? {
			Variable::Columns {
				batch: c,
				..
			}
			| Variable::ForIterator {
				batch: c,
				..
			} => Ok(c),
			Variable::Closure(_) => single_row([("value", Value::none())]),
		}
	}
}
