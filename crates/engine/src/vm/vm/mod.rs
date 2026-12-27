// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod frame;
pub(crate) mod run;
pub(crate) mod suspend;

use std::sync::{Arc, LazyLock};

use reifydb_model::internal_error;
use reifydb_rql_evaluate::{
	expression::context::EvalContext,
	memory::Held,
	stack::{SymbolTable, Variable},
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	params::Params,
	value::{Value, identity::IdentityId},
};

use self::{frame::CallFrame, suspend::Suspended};
use super::{
	exec::bound::BoundOps,
	services::Services,
	stack::{ControlFlow, Stack},
	volcano::query::io::IoSlot,
};

pub static EMPTY_PARAMS: LazyLock<Arc<Params>> = LazyLock::new(|| Arc::new(Params::None));

pub struct Vm {
	pub(crate) ip: usize,
	pub(crate) frames: Vec<CallFrame>,
	pub(crate) iteration_count: usize,
	pub(crate) stack: Stack,
	pub(crate) emitted: Vec<Held>,
	pub symbols: SymbolTable,
	pub control_flow: ControlFlow,
	pub(crate) dispatch_depth: u8,
	pub(crate) emitted_scalar: Option<(Variable, String)>,
	pub(crate) call_result_column: Option<String>,
	pub(crate) suspended: Option<Suspended>,
	pub(crate) failed_in_scan: bool,

	pub(crate) ops: BoundOps,

	pub(crate) params: Arc<Params>,
	pub(crate) params_hidden: bool,
	pub(crate) services: Arc<Services>,
	pub(crate) identity: IdentityId,
	pub(crate) io: Option<IoSlot>,
}

impl Vm {
	pub fn from_services(
		symbols: SymbolTable,
		services: &Arc<Services>,
		params: Arc<Params>,
		identity: IdentityId,
	) -> Self {
		Self {
			ip: 0,
			frames: Vec::new(),
			iteration_count: 0,
			stack: Stack::new(symbols.memory().clone()),
			emitted: Vec::new(),
			symbols,
			control_flow: ControlFlow::Normal,
			dispatch_depth: 0,
			emitted_scalar: None,
			call_result_column: None,
			suspended: None,
			failed_in_scan: false,
			ops: BoundOps::new(),
			params,
			params_hidden: false,
			services: Arc::clone(services),
			identity,
			io: None,
		}
	}

	pub(crate) fn visible_params(params: &Arc<Params>, hidden: bool) -> &Arc<Params> {
		if hidden {
			&EMPTY_PARAMS
		} else {
			params
		}
	}

	pub(crate) fn params(&self) -> &Arc<Params> {
		Self::visible_params(&self.params, self.params_hidden)
	}

	pub(crate) fn eval_ctx<'s>(&'s self, statement: &'s StatementContext) -> EvalContext<'s> {
		EvalContext {
			params: self.params(),
			symbols: &self.symbols,
			routines: &self.services.routines,
			runtime_context: &self.services.runtime_context,
			statement,
			identity: self.identity,
			target: None,
			take: None,
		}
	}

	pub(crate) fn pop_value(&mut self) -> Result<Value, ValueError> {
		match self.stack.pop()? {
			Variable::Scalar {
				value,
				..
			} => Ok(value),
			Variable::Closure(_) => Err(TypeError::Runtime {
				kind: RuntimeErrorKind::VariableIsClosure {
					fragment: Fragment::None,
				},
				message: "a closure cannot be used as a value".to_string(),
			}
			.into()),
			_ => Err(internal_error!("Expected scalar value on stack")),
		}
	}
}

#[cfg(test)]
mod tests;
