// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog::catalog::procedure::ResolvedProcedure;
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{interface::catalog::procedure::Procedure, internal_error};
use reifydb_evaluate::stack::{BodyTyper, Callable, Variable, infer_return_type};
use reifydb_policy::inject_from_policies;
use reifydb_rql::{
	compiler::{CompilationResult, Compiled},
	instruction::Instruction,
	nodes::FunctionParameter,
	query::QueryPlan,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::value_type::{field::FieldType, type_spec::TypeSpec},
};

use crate::{
	error::EngineError,
	vm::volcano::{
		compile::{Typing, plan_layout},
		query::{QueryContext, eval_context_from_query},
		udf::{constraint_field_type, fixpoint::in_fixpoint},
	},
};

pub(crate) struct QueryTyper<'t, 'r, 'tx> {
	context: &'t QueryContext,
	rx: &'r mut Transaction<'tx>,
	typing: Typing<'t>,
	active: Vec<String>,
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
			active: Vec::new(),
		}
	}

	fn catalog_procedure(&mut self, procedure: &Procedure, name: &Fragment) -> Result<RowLayout, ValueError> {
		if let Some(declared) = procedure.return_type() {
			return RowLayout::overlay([(name.text().to_string(), constraint_field_type(declared))]);
		}
		if let Some(handler) = procedure.handler_name() {
			return self.routine_output(handler);
		}
		let Some(body) = procedure.body() else {
			return Err(internal_error!("procedure {} has neither a handler nor a body", name.text()));
		};
		if self.active.iter().any(|active| active == name.text()) {
			return RowLayout::overlay([(name.text().to_string(), FieldType::optional_any())]);
		}
		let context = self.context;
		let compiled = context.services.compiler.compile_with_policy(self.rx, body, inject_from_policies)?;
		let CompilationResult::Ready(compiled) = compiled else {
			return Err(internal_error!("procedure {} needs incremental compilation", name.text()));
		};
		let callable = Callable {
			parameters: procedure
				.params()
				.iter()
				.map(|param| FunctionParameter {
					name: Fragment::internal(&param.name),
					type_constraint: Some(param.param_type.clone()),
				})
				.collect(),
			body: joined(&compiled),
			captured: HashMap::new(),
			return_type: None,
		};
		let arguments: Vec<TypeSpec> = procedure
			.params()
			.iter()
			.map(|param| TypeSpec {
				value_type: param.param_type.get_type(),
				optional: param.param_type.is_optional(),
			})
			.collect();
		let session = eval_context_from_query(context);
		self.active.push(name.text().to_string());
		let result = infer_return_type(&callable, &arguments, &session.with_eval_empty(), self);
		self.active.pop();
		let result = result?;
		RowLayout::overlay([(
			name.text().to_string(),
			FieldType {
				optional: result.optional,
				..FieldType::from(result.value_type)
			},
		)])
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

impl BodyTyper for QueryTyper<'_, '_, '_> {
	fn query(&mut self, plan: &QueryPlan, variables: &[(String, Variable)]) -> Result<RowLayout, ValueError> {
		let mut context = self.context.clone();
		context.symbols.enter_scope();
		for (name, variable) in variables {
			context.symbols.set(name.clone(), variable.clone(), true)?;
		}
		plan_layout(plan.clone(), self.rx, Arc::new(context), &self.typing)
	}

	fn procedure(&mut self, name: &Fragment) -> Result<Option<RowLayout>, ValueError> {
		let found = {
			let mut tx = self.rx.reborrow();
			self.context.services.catalog.find_procedure_by_qualified_name(&mut tx, name.text())?
		};
		match found {
			Some(ResolvedProcedure::Local(procedure)) | Some(ResolvedProcedure::Test(procedure)) => {
				self.catalog_procedure(&procedure, name).map(Some)
			}
			#[cfg(not(reifydb_single_threaded))]
			Some(ResolvedProcedure::Remote {
				..
			}) => Err(self.typing.refuse(&format!("the remote procedure {}", name.text()))),
			#[cfg(reifydb_single_threaded)]
			Some(ResolvedProcedure::Remote {
				..
			}) => Ok(None),
			None if self.context.services.routines.get_procedure(name.text()).is_some() => {
				self.routine_output(name.text()).map(Some)
			}
			None if self.context.services.routines.get_function(name.text()).is_none() => {
				Err(EngineError::UnknownCallable {
					name: name.text().to_string(),
					fragment: name.clone(),
				}
				.into())
			}
			None => Ok(None),
		}
	}

	fn statement(&mut self, instruction: &Instruction) -> ValueError {
		let text = format!("{instruction:?}");
		let kind = text.split(|c: char| !c.is_alphanumeric()).next().unwrap_or_default();
		self.typing.refuse(&format!("the statement {kind}"))
	}

	fn subject(&self) -> Fragment {
		self.typing.fragment.clone()
	}

	fn widens_integers(&self) -> bool {
		self.active.is_empty() && in_fixpoint(self.typing.name)
	}
}

fn joined(compiled: &[Compiled]) -> Vec<Instruction> {
	let mut body = Vec::new();
	for (index, statement) in compiled.iter().enumerate() {
		let offset = body.len();
		let last = index + 1 == compiled.len();
		for instruction in &statement.instructions {
			body.push(match instruction.clone() {
				Instruction::Halt if !last => Instruction::Nop,
				Instruction::Jump(addr) => Instruction::Jump(addr + offset),
				Instruction::JumpIfFalsePop(addr) => Instruction::JumpIfFalsePop(addr + offset),
				Instruction::JumpIfTruePop(addr) => Instruction::JumpIfTruePop(addr + offset),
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
