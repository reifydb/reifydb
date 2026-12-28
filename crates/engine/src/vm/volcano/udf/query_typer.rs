// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog::catalog::procedure::ResolvedProcedure;
use reifydb_codec::row::layout::RowLayout;
use reifydb_model::{interface::catalog::procedure::Procedure, internal_error};
use reifydb_policy::inject_from_policies;
use reifydb_rql_compiler::compiler::{CompilationResult, Compiled};
use reifydb_rql_evaluate::stack::{BodyTyper, Callable, SymbolTable, Variable, callee::Callee, infer_return_type};
use reifydb_rql_plan::{
	instruction::{CompiledFunction, Instruction},
	nodes::FunctionParameter,
	query::QueryPlan,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		constraint::TypeConstraint,
		value_type::{field::FieldType, type_spec::TypeSpec},
	},
};

use crate::{
	error::EngineError,
	vm::volcano::{
		compile::{Typing, plan_layout},
		query::{QueryContext, eval_context_from_query},
		udf::{bind::constraint_field_type, enter_query_call},
	},
};

pub(crate) struct QueryTyper<'t, 'r, 'tx> {
	context: &'t QueryContext,
	rx: &'r mut Transaction<'tx>,
	typing: Typing<'t>,
	symbols: SymbolTable,
}

impl<'t, 'r, 'tx> QueryTyper<'t, 'r, 'tx> {
	pub(crate) fn new(
		context: &'t QueryContext,
		rx: &'r mut Transaction<'tx>,
		name: &'t str,
		fragment: &'t Fragment,
	) -> Self {
		Self {
			context,
			rx,
			typing: Typing {
				name,
				fragment,
			},
			symbols: context.symbols.clone(),
		}
	}

	fn catalog_procedure(&mut self, procedure: &Procedure, name: &Fragment) -> Result<RowLayout, ValueError> {
		if let Some(declared) = procedure.return_type() {
			return declared_layout(name, declared);
		}
		if let Some(handler) = procedure.handler_name() {
			return self.routine_output(handler);
		}
		let Some(body) = procedure.body() else {
			return refuse_bodiless(name);
		};
		let callee = Callee::Procedure {
			id: procedure.id(),
			name: name.clone(),
		};
		self.enter(callee, name)?;
		let callable = self.compile_callable(procedure, body, name)?;
		let arguments = list_argument_types(procedure);
		let result = self.infer_result(&callable, &arguments)?;
		self.exit()?;
		inferred_layout(name, result)
	}

	fn compile_callable(
		&mut self,
		procedure: &Procedure,
		body: &str,
		name: &Fragment,
	) -> Result<Callable, ValueError> {
		let compiled = self.compile_body(body, name)?;
		let body = joined(&compiled);
		let parameters = list_parameters(procedure);
		let captured = HashMap::new();
		let callable = Callable {
			parameters,
			body: body.into(),
			captured,
			return_type: None,
		};
		Ok(callable)
	}

	fn compile_body(&mut self, body: &str, name: &Fragment) -> Result<Arc<Vec<Compiled>>, ValueError> {
		let compiler = &self.context.services.compiler;
		let CompilationResult::Ready(compiled) = compiler.compile_exact(self.rx, body, inject_from_policies)?
		else {
			return Err(internal_error!("procedure {} needs incremental compilation", name.text()));
		};
		Ok(compiled)
	}

	fn infer_result(&mut self, callable: &Callable, arguments: &[TypeSpec]) -> Result<TypeSpec, ValueError> {
		let session = eval_context_from_query(self.context);
		infer_return_type(callable, arguments, &session.with_eval_empty(), self)
	}

	fn routine_output(&mut self, name: &str) -> Result<RowLayout, ValueError> {
		match self.context.services.routines.get_procedure(name) {
			Some(procedure) => match procedure.output() {
				Some(output) => RowLayout::overlay(output.into_iter().map(|(name, spec)| {
					(
						name,
						FieldType {
							optional: spec.optional,
							..FieldType::from(spec.value_type)
						},
					)
				})),
				None => Err(self
					.typing
					.refuse(&format!("the procedure {name}, which declares no output"))),
			},
			None => Err(internal_error!("procedure handler {} has no registered implementation", name)),
		}
	}
}

impl QueryTyper<'_, '_, '_> {
	fn read_procedure(&mut self, name: &Fragment) -> Result<Option<ResolvedProcedure>, ValueError> {
		let mut tx = self.rx.reborrow();
		self.context.services.catalog.find_procedure_by_qualified_name(&mut tx, name.text())
	}

	fn known_procedure(&mut self, procedure: &Procedure, name: &Fragment) -> Result<Option<RowLayout>, ValueError> {
		let layout = self.catalog_procedure(procedure, name)?;
		let layout = Some(layout);
		Ok(layout)
	}

	#[cfg(not(reifydb_single_threaded))]
	fn refuse_remote(&self, name: &Fragment) -> Result<Option<RowLayout>, ValueError> {
		Err(self.typing.refuse(&format!("the remote procedure {}", name.text())))
	}

	fn routine(&mut self, name: &Fragment) -> Result<Option<RowLayout>, ValueError> {
		if self.has_routine_procedure(name) {
			return self.known_routine(name);
		}
		if self.has_function(name) {
			return Ok(None);
		}
		refuse_unknown(name)
	}

	fn has_routine_procedure(&self, name: &Fragment) -> bool {
		self.context.services.routines.get_procedure(name.text()).is_some()
	}

	fn has_function(&self, name: &Fragment) -> bool {
		self.context.services.routines.get_function(name.text()).is_some()
	}

	fn known_routine(&mut self, name: &Fragment) -> Result<Option<RowLayout>, ValueError> {
		let text = name.text();
		let layout = self.routine_output(text)?;
		let layout = Some(layout);
		Ok(layout)
	}
}

impl BodyTyper for QueryTyper<'_, '_, '_> {
	fn query(
		&mut self,
		plan: &QueryPlan,
		variables: &[(String, Variable)],
		functions: &[CompiledFunction],
	) -> Result<RowLayout, ValueError> {
		let mut context = self.context.clone();
		context.symbols = self.symbols.clone();
		context.symbols.enter_call_scope();
		for (name, variable) in variables {
			context.symbols.set(name.clone(), variable.clone(), true)?;
		}
		for function in functions {
			context.symbols.define_function(function.name.text().to_string(), function.clone())?;
		}
		plan_layout(plan.clone(), self.rx, Arc::new(context), &self.typing)
	}

	fn procedure(&mut self, name: &Fragment) -> Result<Option<RowLayout>, ValueError> {
		let found = self.read_procedure(name)?;
		match found {
			Some(ResolvedProcedure::Local(procedure)) | Some(ResolvedProcedure::Test(procedure)) => {
				self.known_procedure(&procedure, name)
			}
			#[cfg(not(reifydb_single_threaded))]
			Some(ResolvedProcedure::Remote {
				..
			}) => self.refuse_remote(name),
			#[cfg(reifydb_single_threaded)]
			Some(ResolvedProcedure::Remote {
				..
			}) => Ok(None),
			None => self.routine(name),
		}
	}

	fn statement(&mut self, instruction: &Instruction) -> ValueError {
		let text = format!("{instruction:?}");
		let kind = text.split(|c: char| !c.is_alphanumeric()).next().unwrap_or_default();
		self.typing.refuse(&format!("the statement {kind}"))
	}

	fn untyped_result(&self) -> ValueError {
		self.typing.refuse("none as its only result")
	}

	fn subject(&self) -> Fragment {
		self.typing.fragment.clone()
	}

	fn enter(&mut self, callee: Callee, call: &Fragment) -> Result<(), ValueError> {
		enter_query_call(&mut self.symbols, callee, call)
	}

	fn exit(&mut self) -> Result<(), ValueError> {
		self.symbols.exit_scope()
	}
}

fn declared_layout(name: &Fragment, declared: &TypeConstraint) -> Result<RowLayout, ValueError> {
	RowLayout::overlay([(name.text().to_string(), constraint_field_type(declared))])
}

fn inferred_layout(name: &Fragment, result: TypeSpec) -> Result<RowLayout, ValueError> {
	RowLayout::overlay([(
		name.text().to_string(),
		FieldType {
			optional: result.optional,
			..FieldType::from(result.value_type)
		},
	)])
}

fn refuse_bodiless(name: &Fragment) -> Result<RowLayout, ValueError> {
	Err(internal_error!("procedure {} has neither a handler nor a body", name.text()))
}

fn refuse_unknown(name: &Fragment) -> Result<Option<RowLayout>, ValueError> {
	Err(EngineError::UnknownCallable {
		name: name.text().to_string(),
		fragment: name.clone(),
	}
	.into())
}

fn list_parameters(procedure: &Procedure) -> Vec<FunctionParameter> {
	procedure
		.params()
		.iter()
		.map(|param| FunctionParameter {
			name: Fragment::internal(&param.name),
			type_constraint: Some(param.param_type.clone()),
		})
		.collect()
}

fn list_argument_types(procedure: &Procedure) -> Vec<TypeSpec> {
	procedure
		.params()
		.iter()
		.map(|param| TypeSpec {
			value_type: param.param_type.get_type(),
			optional: param.param_type.is_optional(),
		})
		.collect()
}

fn joined(compiled: &[Compiled]) -> Vec<Instruction> {
	let mut body = Vec::new();
	for (index, statement) in compiled.iter().enumerate() {
		let offset = body.len();
		let last = index + 1 == compiled.len();
		for instruction in statement.instructions.iter() {
			body.push(match instruction.clone() {
				Instruction::Halt if !last => Instruction::Nop,
				Instruction::Jump(addr) => Instruction::Jump(addr + offset),
				Instruction::JumpIfFalsePop(addr) => Instruction::JumpIfFalsePop(addr + offset),
				Instruction::JumpIfTruePop(addr) => Instruction::JumpIfTruePop(addr + offset),
				Instruction::SkipRight {
					on,
					addr,
				} => Instruction::SkipRight {
					on,
					addr: addr + offset,
				},
				Instruction::Break {
					exit_scopes,
					addr,
				} => Instruction::Break {
					exit_scopes,
					addr: addr + offset,
				},
				Instruction::Continue {
					exit_scopes,
					addr,
				} => Instruction::Continue {
					exit_scopes,
					addr: addr + offset,
				},
				Instruction::ForNext {
					variable_name,
					addr,
				} => Instruction::ForNext {
					variable_name,
					addr: addr + offset,
				},
				other => other,
			});
		}
	}
	body
}
