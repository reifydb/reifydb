// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem, sync::Arc};

use reifydb_rql_expression::{AliasExpression, Expression, compound::ListItems, constant::ConstantExpression};
use reifydb_rql_plan::{
	compile::{
		Compiled,
		position::{PositionMap, move_fragments},
	},
	instruction::Instruction,
	nodes::{InlineDataNode, access::PendingAccessNode, inline::InlineRows},
	query::QueryPlan,
};
use reifydb_rql_syntax::token::{
	masked::ChunkLex,
	token::{Literal, TokenKind, Tokens},
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::Value};

use crate::{
	compiler::{
		cache::{CachedCompiled, CachedPlan},
		collapse::{Collapse, Lifted},
		materialize::materialize_query_plan,
		visit::{Folding, PlanVisitor, is_shareable, visit_instructions},
	},
	optimize::{
		fold::{fold, fold_projection},
		optimize_physical,
	},
	plan::access::{access_plan, choose_access},
};

pub(crate) enum Copy {
	Units(Vec<Compiled>),
	OtherPath,
}

pub(crate) fn instantiate(
	cached: &CachedPlan,
	tokens: &Tokens<TokenKind>,
	chunk: &ChunkLex,
) -> Result<Copy, ValueError> {
	let mut restore = Restore {
		map: PositionMap {
			cached: &cached.spans,
			source: &cached.source,
			tokens,
			chunk,
		},
		literals: chunk
			.tokens
			.clone()
			.filter(|index| matches!(tokens.as_slice()[*index].kind, TokenKind::Literal(_)))
			.collect(),
		other_path: false,
	};
	let mut units = Vec::with_capacity(cached.units.len());
	for unit in &cached.units {
		let mut compiled = unit.compiled.clone();
		if unit.has_lifted {
			visit_instructions(&mut compiled.instructions, &mut restore)?;
			if restore.other_path {
				return Ok(Copy::OtherPath);
			}
		}
		units.push(compiled);
	}
	Ok(Copy::Units(units))
}

struct Restore<'a> {
	map: PositionMap<'a>,
	literals: Vec<usize>,
	other_path: bool,
}

impl Restore<'_> {
	fn constant(&self, index: u32, entry: u32, negated: bool) -> ConstantExpression {
		let tokens = self.map.tokens;
		let at = self.literals[self.map.chunk.position(index, entry)];
		let token = &tokens.as_slice()[at];
		let fragment = tokens.fragment(token);
		let fragment = if negated {
			let minus = tokens.fragment(&tokens.as_slice()[at - 1]);
			Fragment::derived(format!("-{}", fragment.text()), &minus)
		} else {
			fragment
		};
		match token.kind {
			TokenKind::Literal(Literal::Number) => ConstantExpression::Number {
				fragment,
			},
			TokenKind::Literal(Literal::Text) => ConstantExpression::Text {
				fragment,
			},
			TokenKind::Literal(Literal::Temporal) => ConstantExpression::Temporal {
				fragment,
			},
			TokenKind::Literal(Literal::Duration) => ConstantExpression::Duration {
				fragment,
			},
			TokenKind::Literal(Literal::True | Literal::False) => ConstantExpression::Bool {
				fragment,
			},
			TokenKind::Literal(Literal::None) => ConstantExpression::None {
				fragment,
			},
			kind => panic!("lifted literal {index} points at a {kind:?} token"),
		}
	}

	fn values(&self, expression: &mut Expression, entry: u32) {
		expression.visit_mut(&mut |node| match node {
			Expression::LiftedLiteral(literal) => {
				*node = Expression::Constant(self.constant(literal.index, entry, literal.negated));
			}
			Expression::List(list) => {
				if let ListItems::Run {
					run,
				} = list.expressions
				{
					let run = &self.map.chunk.runs[run as usize];
					list.expressions = ListItems::Items(
						(0..run.entries)
							.map(|entry| {
								Expression::Constant(self.constant(
									run.first_lifted,
									entry,
									false,
								))
							})
							.collect(),
					);
				}
			}
			_ => {}
		});
	}

	fn whole(&self, expression: &mut Expression) {
		if expression.has_lifted() {
			move_fragments(expression, &self.map);
			self.values(expression, 0);
		}
	}

	fn row(&self, template: &[AliasExpression], entry: u32) -> Vec<AliasExpression> {
		let mut row = template.to_vec();
		for field in &mut row {
			self.map.place(&mut field.alias.0, entry);
			self.map.place(&mut field.fragment, entry);
			field.expression.visit_fragments_mut(&mut |fragment| self.map.place(fragment, entry));
			self.values(&mut field.expression, entry);
		}
		row
	}

	fn rows(&self, node: &mut InlineDataNode) {
		match &mut node.rows {
			InlineRows::Rows(rows) => {
				rows.iter_mut().flatten().for_each(|field| self.whole(&mut field.expression))
			}
			InlineRows::Template {
				row,
				run,
			} => {
				let entries = self.map.chunk.runs[*run as usize].entries;
				node.rows = InlineRows::Rows((0..entries).map(|entry| self.row(row, entry)).collect());
			}
		}
	}

	fn access(&mut self, node: &mut PendingAccessNode) -> Result<QueryPlan, ValueError> {
		let mut conditions = mem::take(&mut node.conditions);
		conditions.iter_mut().for_each(|condition| self.whole(condition));
		let path = choose_access(&conditions, &node.scan)?;
		self.other_path |= path.kind() != node.kind;
		let mut physical = access_plan(node.scan.clone(), path, conditions);
		optimize_physical(&mut physical);
		materialize_query_plan(physical)
	}
}

impl PlanVisitor for Restore<'_> {
	fn expression(&mut self, expression: &mut Expression, folding: Folding) {
		if !expression.has_lifted() {
			return;
		}
		self.whole(expression);
		match folding {
			Folding::Never => {}
			Folding::Whole => fold(expression),
			Folding::Projection => fold_projection(expression),
		}
	}

	fn source(&mut self, plan: &mut QueryPlan) -> Result<(), ValueError> {
		match plan {
			QueryPlan::PendingAccess(node) => *plan = self.access(node)?,
			QueryPlan::InlineData(node) => self.rows(node),
			QueryPlan::RemoteScan(node) => node.lifted = template_values(self.map.chunk),
			other => unreachable!("{} is not a source with literals", other.name()),
		}
		Ok(())
	}

	fn literal_push(&mut self, instruction: &mut Instruction) -> Result<(), ValueError> {
		if let Instruction::PushLifted {
			index,
			negated,
		} = *instruction
		{
			*instruction = match self.constant(index, 0, negated).to_value()? {
				Value::None {
					..
				} => Instruction::PushNone,
				value => Instruction::PushConst(value),
			};
		}
		Ok(())
	}
}

pub(crate) fn template_values(chunk: &ChunkLex) -> Arc<[Fragment]> {
	(0..chunk.template_literals()).map(|index| chunk.value(index, 0).clone()).collect()
}

pub(crate) fn collapse(
	units: Vec<Compiled>,
	tokens: &Tokens<TokenKind>,
	chunk: &ChunkLex,
) -> Option<Vec<CachedCompiled>> {
	let mut collapse = Collapse {
		tokens,
		chunk,
		used: vec![false; chunk.runs.len()],
		has_lifted: false,
		misplaced: false,
	};
	let mut cached = Vec::with_capacity(units.len());
	for mut compiled in units {
		if !is_shareable(&compiled.instructions) {
			return None;
		}
		collapse.has_lifted = false;
		visit_instructions(&mut compiled.instructions, &mut collapse).expect("collapsing a plan cannot fail");
		cached.push(CachedCompiled {
			compiled,
			has_lifted: collapse.has_lifted,
		});
	}
	(!collapse.misplaced && collapse.used.iter().all(|used| *used)).then_some(cached)
}

pub(crate) fn structural_literals(units: &mut [Compiled], chunk: &ChunkLex) -> Result<Vec<u32>, ValueError> {
	let mut lifted = Lifted {
		chunk,
		found: vec![false; chunk.template_literals() as usize],
	};
	for unit in units {
		visit_instructions(&mut unit.instructions, &mut lifted)?;
	}
	Ok((0..chunk.template_literals()).filter(|index| !lifted.found[*index as usize]).collect())
}
