// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use reifydb_core::{
	expression::{AliasExpression, Expression, reference::IdentExpression},
	interface::catalog::series::{SeriesKey, TimestampPrecision},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_frontend::ast::ast::{
	AstStatement,
	create_view::{AstTimestampPrecision, AstViewStorageKind},
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::Value};

use crate::{
	compiler::InstructionCompiler,
	instruction::{Addr, Instruction},
	nodes,
	nodes::create::CompiledViewStorageKind,
	plan::{logical::create::catalog_partition_by, physical::PhysicalPlan},
};

const OUTPUT_COLUMN: &str = "value";

pub(crate) fn compile_view_storage_kind(ast: AstViewStorageKind) -> CompiledViewStorageKind {
	match ast {
		AstViewStorageKind::Table {
			partition_by,
		} => CompiledViewStorageKind::Table {
			partition_by: catalog_partition_by(&partition_by),
		},
		AstViewStorageKind::RingBuffer {
			capacity,
			partition_by,
		} => CompiledViewStorageKind::RingBuffer {
			capacity,
			partition_by: catalog_partition_by(&partition_by),
		},
		AstViewStorageKind::Series {
			key_column,
			precision,
			partition_by,
		} => {
			let precision = precision
				.map(|p| match p {
					AstTimestampPrecision::Second => TimestampPrecision::Second,
					AstTimestampPrecision::Millisecond => TimestampPrecision::Millisecond,
					AstTimestampPrecision::Microsecond => TimestampPrecision::Microsecond,
					AstTimestampPrecision::Nanosecond => TimestampPrecision::Nanosecond,
				})
				.unwrap_or(TimestampPrecision::Millisecond);
			CompiledViewStorageKind::Series {
				key: SeriesKey::DateTime {
					column: key_column,
					precision,
				},
				partition_by: catalog_partition_by(&partition_by),
			}
		}
		AstViewStorageKind::Queue {
			partition_by,
			dispatch,
			done,
			retry,
		} => CompiledViewStorageKind::Queue {
			partition_by: catalog_partition_by(&partition_by),
			dispatch,
			done,
			retry,
		},
	}
}

pub(crate) fn compile_instructions(
	plan: PhysicalPlan<'_>,
	routines: &Routines,
) -> Result<Arc<[Instruction]>, ValueError> {
	let mut compiler = InstructionCompiler::new(routines.clone());
	compiler.compile_plan(plan)?;
	compiler.emit(Instruction::Halt);
	Ok(compiler.instructions.into())
}

#[inline]
pub(crate) fn needs_incremental_compile(statements: &[AstStatement<'_>], has_ddl: bool) -> bool {
	statements.len() > 1 && has_ddl
}

pub(crate) fn scan_free_variables(body: &[Instruction], params: &[nodes::FunctionParameter]) -> Vec<Fragment> {
	let param_names: HashSet<&str> = params
		.iter()
		.map(|p| {
			let name = p.name.text();
			name.strip_prefix('$').unwrap_or(name)
		})
		.collect();

	let mut local_vars = HashSet::new();
	for instr in body {
		if let Instruction::DeclareVar(name) = instr {
			let stripped = if name.text().starts_with('$') {
				&name.text()[1..]
			} else {
				name.text()
			};
			local_vars.insert(stripped.to_string());
		}
	}

	let mut free_vars = Vec::new();
	let mut seen = HashSet::new();

	for instr in body {
		match instr {
			Instruction::LoadVar(name) => {
				let stripped = if name.text().starts_with('$') {
					&name.text()[1..]
				} else {
					name.text()
				};
				if !param_names.contains(stripped)
					&& !local_vars.contains(stripped) && seen.insert(stripped.to_string())
				{
					free_vars.push(name.clone());
				}
			}
			Instruction::FieldAccess {
				object,
				..
			} => {
				let stripped = if object.text().starts_with('$') {
					&object.text()[1..]
				} else {
					object.text()
				};
				if !param_names.contains(stripped)
					&& !local_vars.contains(stripped) && seen.insert(stripped.to_string())
				{
					free_vars.push(object.clone());
				}
			}
			Instruction::DefineClosure(closure_def) => {
				for cap in &closure_def.captures {
					let stripped = if cap.text().starts_with('$') {
						&cap.text()[1..]
					} else {
						cap.text()
					};
					if !param_names.contains(stripped)
						&& !local_vars.contains(stripped) && seen.insert(stripped.to_string())
					{
						free_vars.push(cap.clone());
					}
				}
			}
			_ => {}
		}
	}
	free_vars
}

pub(crate) fn hidden_queue_column(name: &str, expression: Expression) -> Expression {
	Expression::Alias(AliasExpression {
		alias: IdentExpression(Fragment::internal(name)),
		expression: Box::new(expression),
		fragment: Fragment::internal(name),
	})
}

pub(crate) fn constant_value(expr: &Expression) -> Result<Option<Value>, ValueError> {
	match expr {
		Expression::Constant(c) => Ok(Some(c.to_value()?)),
		Expression::List(l) => {
			let mut values = Vec::with_capacity(l.expressions.len());
			for expression in &l.expressions {
				match constant_value(expression)? {
					Some(value) => values.push(value),
					None => return Ok(None),
				}
			}
			Ok(Some(Value::list_literal(values)))
		}
		Expression::Record(r) => {
			let mut fields = Vec::with_capacity(r.fields.len());
			for (name, expression) in &r.fields {
				match constant_value(expression)? {
					Some(value) => fields.push((name.text().to_string(), value)),
					None => return Ok(None),
				}
			}
			Ok(Some(Value::record_literal(fields)))
		}
		_ => Ok(None),
	}
}

impl InstructionCompiler {
	pub(crate) fn new(routines: Routines) -> Self {
		Self {
			routines,
			instructions: Vec::new(),
			loop_stack: Vec::new(),
			scope_depth: 0,
		}
	}

	pub(crate) fn emit(&mut self, instr: Instruction) -> usize {
		let addr = self.instructions.len();
		self.instructions.push(instr);
		addr
	}

	pub(crate) fn emit_output(&mut self) -> usize {
		self.emit(Instruction::Emit {
			column: OUTPUT_COLUMN.to_string(),
		})
	}

	pub(crate) fn current_addr(&self) -> Addr {
		self.instructions.len()
	}

	pub(crate) fn emit_conditional_jump(&mut self, condition: Expression) -> Result<usize, ValueError> {
		self.compile_expression(&condition)?;
		Ok(self.emit(Instruction::JumpIfFalsePop(0)))
	}

	pub(crate) fn compile_plan(&mut self, plan: PhysicalPlan<'_>) -> Result<(), ValueError> {
		match plan {
			PhysicalPlan::Declare(node) => self.compile_declare(node)?,
			PhysicalPlan::Assign(node) => self.compile_assign(node)?,
			PhysicalPlan::Append(node) => self.compile_append_plan(node)?,
			PhysicalPlan::Conditional(node) => {
				self.compile_conditional(node)?;
			}
			PhysicalPlan::Loop(node) => {
				self.compile_loop(node)?;
			}
			PhysicalPlan::While(node) => {
				self.compile_while(node)?;
			}
			PhysicalPlan::For(node) => {
				self.compile_for(node)?;
			}
			PhysicalPlan::DefineFunction(node) => self.compile_define_function(node)?,
			PhysicalPlan::CallFunction(node) => self.compile_call_function(node)?,
			PhysicalPlan::Return(node) => self.compile_return(node)?,
			PhysicalPlan::DefineClosure(node) => self.compile_define_closure(node)?,
			plan => self.compile_leaf(plan)?,
		}
		Ok(())
	}

	pub(crate) fn patch_jump(&mut self, idx: usize, addr: Addr) {
		if let Instruction::Jump(ref mut target) = self.instructions[idx] {
			*target = addr;
		}
	}

	pub(crate) fn patch_jump_if_false_pop(&mut self, idx: usize, addr: Addr) {
		if let Instruction::JumpIfFalsePop(ref mut target) = self.instructions[idx] {
			*target = addr;
		}
	}

	pub(crate) fn patch_break_or_continue(&mut self, idx: usize, addr: Addr) {
		match &mut self.instructions[idx] {
			Instruction::Break {
				addr: target,
				..
			} => {
				*target = addr;
			}
			Instruction::Continue {
				addr: target,
				..
			} => {
				*target = addr;
			}
			_ => {}
		}
	}

	pub(crate) fn patch_for_next(&mut self, idx: usize, addr: Addr) {
		if let Instruction::ForNext {
			addr: ref mut target,
			..
		} = self.instructions[idx]
		{
			*target = addr;
		}
	}
}
