// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::{
	instruction::{CompiledClosure, CompiledFunction, Instruction},
	nodes,
	query::QueryPlan,
};
use reifydb_value::error::ValueError;

use crate::{
	compiler::{
		InstructionCompiler,
		expression::call_arity,
		instruction::{scan_calls, scan_free_variables},
		materialize::materialize_query_plan,
	},
	plan::{physical, physical::PhysicalPlan},
};

impl InstructionCompiler {
	#[inline(never)]
	pub(crate) fn compile_declare(&mut self, node: physical::scripting::DeclareNode) -> Result<(), ValueError> {
		match node.value {
			physical::scripting::LetValue::Expression(expr) => {
				self.compile_expression(&expr)?;
			}
			physical::scripting::LetValue::Statement(plan) => {
				let inner = *plan;
				if matches!(&inner, PhysicalPlan::DefineClosure(_)) {
					self.compile_plan(inner)?;
				} else if let PhysicalPlan::AssertBlock(block) = inner {
					self.emit(Instruction::AssertBlock(nodes::AssertBlockNode {
						rql: block.rql,
						expect_error: block.expect_error,
						message: block.message,
					}));
				} else {
					self.compile_bound_plan(inner)?;
				}
			}
			physical::scripting::LetValue::EmptyFrame => {
				self.emit(Instruction::PushNone);
			}
		}
		self.emit(Instruction::DeclareVar(node.name));
		Ok(())
	}

	#[inline(never)]
	pub(crate) fn compile_assign(&mut self, node: physical::scripting::AssignNode) -> Result<(), ValueError> {
		match node.value {
			physical::scripting::AssignValue::Expression(expr) => {
				self.compile_expression(&expr)?;
			}
			physical::scripting::AssignValue::Statement(plan) => {
				self.compile_bound_plan(*plan)?;
			}
		}
		self.emit(Instruction::StoreVar(node.name));
		Ok(())
	}

	#[inline(never)]
	pub(crate) fn compile_append_plan(&mut self, node: physical::AppendPhysicalNode) -> Result<(), ValueError> {
		match node {
			physical::AppendPhysicalNode::IntoVariable {
				..
			} => {
				self.compile_append(node)?;
			}
			physical::AppendPhysicalNode::Query {
				fragment,
				left,
				right,
			} => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Append(
					physical::AppendPhysicalNode::Query {
						fragment,
						left,
						right,
					},
				))?));
				self.emit_output();
			}
		}
		Ok(())
	}

	#[inline(never)]
	pub(crate) fn compile_define_function(
		&mut self,
		node: physical::scripting::DefineFunctionNode,
	) -> Result<(), ValueError> {
		let mut body_compiler = InstructionCompiler::new(self.routines.clone());
		for plan in node.body {
			body_compiler.compile_plan(plan)?;
		}
		body_compiler.emit(Instruction::Halt);
		let calls = scan_calls(&mut body_compiler.instructions)?.into();
		let compiled_func = CompiledFunction {
			name: node.name,
			parameters: node.parameters,
			return_type: node.return_type,
			body: body_compiler.instructions.into(),
			calls,
		};
		self.emit(Instruction::DefineFunction(compiled_func));
		Ok(())
	}

	#[inline(never)]
	pub(crate) fn compile_call_function(
		&mut self,
		node: physical::scripting::CallFunctionNode,
	) -> Result<(), ValueError> {
		let arity = call_arity(&node.arguments, &node.name)?;
		for arg in &node.arguments {
			self.compile_expression(arg)?;
		}
		self.emit(Instruction::Call {
			name: node.name,
			arity,
			is_procedure_call: node.is_procedure_call,
			type_arguments: Vec::new(),
		});
		self.emit_output();
		Ok(())
	}

	#[inline(never)]
	pub(crate) fn compile_return(&mut self, node: physical::scripting::ReturnNode) -> Result<(), ValueError> {
		match node.value {
			Some(physical::scripting::ReturnValue::Expression(expr)) => {
				self.compile_expression(&expr)?;
				self.emit(Instruction::ReturnValue);
			}
			Some(physical::scripting::ReturnValue::Statement(plan)) => {
				self.compile_value_plan(*plan)?;
				self.emit(Instruction::ReturnValue);
			}
			None => {
				self.emit(Instruction::ReturnVoid);
			}
		}
		Ok(())
	}

	#[inline(never)]
	pub(crate) fn compile_define_closure(
		&mut self,
		node: physical::scripting::DefineClosureNode,
	) -> Result<(), ValueError> {
		let mut body_compiler = InstructionCompiler::new(self.routines.clone());
		for plan in node.body {
			body_compiler.compile_plan(plan)?;
		}
		body_compiler.emit(Instruction::Halt);
		let captures = scan_free_variables(&mut body_compiler.instructions, &node.parameters)?;
		let compiled_closure = CompiledClosure {
			parameters: node.parameters,
			body: body_compiler.instructions.into(),
			captures,
		};
		self.emit(Instruction::DefineClosure(compiled_closure));
		Ok(())
	}

	fn compile_append(&mut self, node: physical::AppendPhysicalNode) -> Result<(), ValueError> {
		match node {
			physical::AppendPhysicalNode::IntoVariable {
				target,
				source,
			} => {
				match source {
					physical::AppendPhysicalSource::Statement(plans) => {
						for plan in plans {
							match plan {
								PhysicalPlan::Scalar(_) => {
									self.emit(Instruction::Query(
										materialize_query_plan(plan)?,
									));
								}
								plan => self.compile_plan_for_iterable(plan)?,
							}
						}
					}
					physical::AppendPhysicalSource::Inline(inline) => {
						self.emit(Instruction::Query(QueryPlan::InlineData(inline)));
					}
				}
				self.emit(Instruction::Append {
					target,
				});
				Ok(())
			}
			physical::AppendPhysicalNode::Query {
				fragment,
				left,
				right,
			} => {
				self.emit(Instruction::Query(materialize_query_plan(PhysicalPlan::Append(
					physical::AppendPhysicalNode::Query {
						fragment,
						left,
						right,
					},
				))?));
				self.emit_output();
				Ok(())
			}
		}
	}
}
