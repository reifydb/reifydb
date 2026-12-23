// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_rql_expression::{
	AliasExpression, Expression,
	compound::ListItems,
	constant::{ConstantExpression, LiftedLiteralExpression},
};
use reifydb_rql_plan::{
	instruction::Instruction,
	nodes::{RemoteScanNode, inline::InlineRows},
	query::QueryPlan,
};
use reifydb_rql_syntax::{
	print::printer::print_mapped_lifted,
	token::{
		masked::{ChunkLex, Run, RunKind, entry_tokens},
		tokenize,
	},
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::compiler::visit::{Folding, PlanVisitor};

pub(crate) struct Collapse<'a> {
	pub chunk: &'a ChunkLex,
	pub used: Vec<bool>,
	pub has_lifted: bool,
	pub misplaced: bool,
}

impl Collapse<'_> {
	fn run_holding(&self, index: u32) -> Option<usize> {
		self.chunk
			.runs
			.iter()
			.position(|run| (run.first_lifted..run.first_lifted + run.lifted_per_entry).contains(&index))
	}

	fn list_run(&self, items: &[Expression]) -> Option<usize> {
		let Some(Expression::LiftedLiteral(first)) = items.first() else {
			return None;
		};
		let run = self.run_holding(first.index)?;
		let Run {
			kind,
			entries,
			..
		} = self.chunk.runs[run];
		let is_run = kind == RunKind::Items
			&& entries as usize == items.len()
			&& items.iter().all(
				|item| matches!(item, Expression::LiftedLiteral(literal) if literal.index == first.index),
			);
		is_run.then_some(run)
	}

	fn row_run(&self, rows: &[Vec<AliasExpression>]) -> Option<usize> {
		let first = rows.first()?;
		let run = match literals_of(first).first() {
			Some(index) => self.run_holding(*index)?,
			None => self.run_at(&first.first()?.fragment)?,
		};
		let found = &self.chunk.runs[run];
		(found.kind == RunKind::Rows && found.entries as usize == rows.len()).then_some(run)
	}

	fn run_at(&self, field: &Fragment) -> Option<usize> {
		let Fragment::Statement {
			source,
			range,
			..
		} = field
		else {
			return None;
		};
		let tokens = tokenize(Arc::clone(source)).expect("a text that was compiled must still tokenize");
		let part = tokens.as_slice().get(self.chunk.tokens.clone())?;
		self.chunk.runs.iter().position(|run| {
			let first = run.first_token as usize;
			run.kind == RunKind::Rows
				&& part[first].span.start <= range.start
				&& range.end <= part[first + entry_tokens(part, run) - 1].span.end
		})
	}
}

impl PlanVisitor for Collapse<'_> {
	fn expression(&mut self, expression: &mut Expression, _folding: Folding) {
		expression.visit_mut(&mut |node| match node {
			Expression::LiftedLiteral(literal) => {
				self.has_lifted = true;
				self.misplaced |= self.run_holding(literal.index).is_some();
			}
			Expression::List(list) => {
				if let Some(run) = self.list_run(list.expressions.items()) {
					self.has_lifted = true;
					self.used[run] = true;
					list.expressions = ListItems::Run {
						run: run as u32,
					};
				}
			}
			_ => {}
		});
	}

	fn source(&mut self, plan: &mut QueryPlan) -> Result<(), ValueError> {
		match plan {
			QueryPlan::PendingAccess(node) => {
				for condition in &mut node.conditions {
					self.expression(condition, Folding::Never);
				}
			}
			QueryPlan::InlineData(node) => {
				let rows = node.rows.rows_mut();
				let Some(run) = self.row_run(rows) else {
					for field in rows.iter_mut().flatten() {
						self.expression(&mut field.expression, Folding::Never);
					}
					return Ok(());
				};
				let mut rows = mem::take(rows).into_iter();
				let row = rows.next().expect("a run of rows holds at least one row");
				let shape = without_values(row.clone());
				self.has_lifted = true;
				self.used[run] = true;
				self.misplaced |= rows.any(|other| without_values(other) != shape)
					|| literals_of(&row)
						.into_iter()
						.any(|index| self.run_holding(index) != Some(run));
				node.rows = InlineRows::Template {
					row,
					run: run as u32,
				};
			}
			QueryPlan::RemoteScan(node) => {
				self.has_lifted |= !node.lifted.is_empty();
				node.lifted = Arc::from([]);
			}
			other => unreachable!("{} is not a source with literals", other.name()),
		}
		Ok(())
	}

	fn literal_push(&mut self, instruction: &mut Instruction) -> Result<(), ValueError> {
		if let Instruction::PushLifted {
			index,
			..
		} = instruction
		{
			self.has_lifted = true;
			self.misplaced |= self.run_holding(*index).is_some();
		}
		Ok(())
	}
}

fn literals_of(row: &[AliasExpression]) -> Vec<u32> {
	let mut found = Vec::new();
	for field in row {
		field.expression.visit(|node| {
			if let Expression::LiftedLiteral(literal) = node {
				found.push(literal.index);
			}
		});
	}
	found
}

fn without_values(mut row: Vec<AliasExpression>) -> Vec<AliasExpression> {
	for field in &mut row {
		field.expression.visit_fragments_mut(&mut |fragment| *fragment = Fragment::None);
		field.expression.visit_mut(&mut |node| {
			if let Expression::LiftedLiteral(LiftedLiteralExpression {
				constant,
				..
			}) = node
			{
				*constant = ConstantExpression::None {
					fragment: Fragment::None,
				};
			}
		});
	}
	row
}

pub(crate) struct Lifted<'a> {
	pub chunk: &'a ChunkLex,
	pub found: Vec<bool>,
}

impl Lifted<'_> {
	fn remote(&mut self, node: &RemoteScanNode) -> Result<(), ValueError> {
		let (_, printed) = print_mapped_lifted(&node.query, &node.lifted)?;
		let places: Vec<u32> = printed.fragments().filter_map(value_start).collect();
		for index in 0..self.chunk.template_literals() {
			if value_start(self.chunk.value(index, 0)).is_some_and(|start| places.contains(&start)) {
				self.found[index as usize] = true;
			}
		}
		Ok(())
	}
}

fn value_start(fragment: &Fragment) -> Option<u32> {
	match fragment {
		Fragment::Statement {
			range,
			..
		} => Some(range.start),
		Fragment::Derived {
			origin,
			..
		} => {
			let after = &origin.source[origin.range.end as usize..];
			Some(origin.range.end + (after.len() - after.trim_start().len()) as u32)
		}
		Fragment::Internal {
			..
		}
		| Fragment::None => None,
	}
}

impl PlanVisitor for Lifted<'_> {
	fn expression(&mut self, expression: &mut Expression, _folding: Folding) {
		expression.visit(|node| {
			if let Expression::LiftedLiteral(literal) = node {
				self.found[literal.index as usize] = true;
			}
		});
	}

	fn source(&mut self, plan: &mut QueryPlan) -> Result<(), ValueError> {
		match plan {
			QueryPlan::PendingAccess(node) => {
				for condition in &mut node.conditions {
					self.expression(condition, Folding::Never);
				}
			}
			QueryPlan::InlineData(node) => {
				for field in node.rows.rows_mut().iter_mut().flatten() {
					self.expression(&mut field.expression, Folding::Never);
				}
			}
			QueryPlan::RemoteScan(node) => self.remote(node)?,
			other => unreachable!("{} is not a source with literals", other.name()),
		}
		Ok(())
	}

	fn literal_push(&mut self, instruction: &mut Instruction) -> Result<(), ValueError> {
		if let Instruction::PushLifted {
			index,
			..
		} = instruction
		{
			self.found[*index as usize] = true;
		}
		Ok(())
	}
}
