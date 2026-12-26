// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter::once;

use reifydb_model::{
	common::JoinType,
	error::diagnostic::{operation::lookup_block_not_bare_from, query::empty_extend},
	operator_with::{JoinWith, LookupWith},
};
use reifydb_rql_expression::Expression;
use reifydb_rql_syntax::ast::identifier::{
	MaybeQualifiedRingBufferIdentifier, MaybeQualifiedSeriesIdentifier, MaybeQualifiedTableIdentifier,
};
use reifydb_value::{error, error::ValueError, fragment::Fragment};

use crate::{
	error::RqlError,
	plan::logical::{
		AggregateNode, AppendNode, ApplyNode, AssertNode, ChangesNode, DistinctNode, EnvironmentNode,
		ExtendNode, FilterNode, GateNode, GeneratorNode, InlineDataNode, LogicalPlan, MapNode, ObjectScanNode,
		OrderNode, PatchNode, RemoteScanNode, TakeNode, VariableSourceNode, query::window::WindowNode,
		returning::ReturningScanNode,
	},
};

type Input = Box<QueryTree>;

#[derive(Debug)]
pub enum QueryTree {
	SourceScan {
		node: ObjectScanNode,
	},
	ReturningScan {
		node: ReturningScanNode,
	},
	Returning {
		post: Input,
		pre: Option<Input>,
	},
	RemoteScan {
		node: RemoteScanNode,
	},
	InlineData {
		node: InlineDataNode,
	},
	Generator {
		node: GeneratorNode,
	},
	VariableSource {
		node: VariableSourceNode,
	},
	Environment {
		node: EnvironmentNode,
	},
	Aggregate {
		node: AggregateNode,
		input: Input,
	},
	Filter {
		node: FilterNode,
		input: Input,
	},
	Gate {
		node: GateNode,
		input: Input,
	},
	Order {
		node: OrderNode,
		input: Input,
	},
	Distinct {
		node: DistinctNode,
		input: Input,
	},
	Changes {
		node: ChangesNode,
		input: Input,
	},
	Take {
		node: TakeNode,
		input: Input,
	},
	Assert {
		node: AssertNode,
		input: Option<Input>,
	},
	Map {
		node: MapNode,
		input: Option<Input>,
	},
	Extend {
		node: ExtendNode,
		input: Option<Input>,
	},
	Patch {
		node: PatchNode,
		input: Option<Input>,
	},
	Apply {
		node: ApplyNode,
		input: Option<Input>,
	},
	Window {
		node: WindowNode,
		input: Option<Input>,
	},
	JoinInner {
		on: Vec<Expression>,
		alias: Option<Fragment>,
		with: JoinWith,
		input: Input,
		right: Input,
	},
	JoinLeft {
		on: Vec<Expression>,
		alias: Option<Fragment>,
		with: JoinWith,
		input: Input,
		right: Input,
	},
	JoinNatural {
		join_type: JoinType,
		fragment: Fragment,
		alias: Option<Fragment>,
		with: JoinWith,
		input: Input,
		right: Input,
	},
	Lookup {
		join_type: JoinType,
		on: Vec<Expression>,
		alias: Fragment,
		with: LookupWith,
		input: Input,
		right: Input,
	},
	AppendQuery {
		fragment: Fragment,
		input: Input,
		right: Input,
	},
	DeleteTable {
		target: MaybeQualifiedTableIdentifier,
		returning: Option<Input>,
		input: Input,
	},
	DeleteRingBuffer {
		target: MaybeQualifiedRingBufferIdentifier,
		returning: Option<Input>,
		input: Input,
	},
	DeleteSeries {
		target: MaybeQualifiedSeriesIdentifier,
		returning: Option<Input>,
		input: Input,
	},
	Update {
		target: MaybeQualifiedTableIdentifier,
		returning: Option<Input>,
		input: Input,
	},
	UpdateRingBuffer {
		target: MaybeQualifiedRingBufferIdentifier,
		returning: Option<Input>,
		input: Input,
	},
	UpdateSeries {
		target: MaybeQualifiedSeriesIdentifier,
		returning: Option<Input>,
		input: Input,
	},
	Statement(LogicalPlan),
}

pub fn fold(plans: impl IntoIterator<Item = LogicalPlan>) -> Result<Option<QueryTree>, ValueError> {
	let mut roots: Vec<QueryTree> = Vec::new();
	for plan in plans {
		if let LogicalPlan::Pipeline(pipeline) = plan {
			roots.extend(fold(pipeline.steps)?);
			continue;
		}
		let tree = build(plan, &mut roots)?;
		roots.push(tree);
	}
	if roots.len() > 1 {
		return Err(RqlError::MissingSemicolon {
			fragment: Fragment::internal("compile_physical"),
			count: roots.len(),
		}
		.into());
	}
	Ok(roots.pop())
}

fn build(plan: LogicalPlan, roots: &mut Vec<QueryTree>) -> Result<QueryTree, ValueError> {
	let mut optional = || roots.pop().map(|tree| Box::new(tree));
	Ok(match plan {
		LogicalPlan::SourceScan(node) => QueryTree::SourceScan {
			node,
		},
		LogicalPlan::ReturningScan(node) => QueryTree::ReturningScan {
			node,
		},
		LogicalPlan::Returning(node) => QueryTree::Returning {
			post: subtree(node.post, "returning")?,
			pre: node.pre.map(|plans| subtree(plans, "returning")).transpose()?,
		},
		LogicalPlan::RemoteScan(node) => QueryTree::RemoteScan {
			node,
		},
		LogicalPlan::InlineData(node) => QueryTree::InlineData {
			node,
		},
		LogicalPlan::Generator(node) => QueryTree::Generator {
			node,
		},
		LogicalPlan::VariableSource(node) => QueryTree::VariableSource {
			node,
		},
		LogicalPlan::Environment(node) => QueryTree::Environment {
			node,
		},
		LogicalPlan::Aggregate(node) => QueryTree::Aggregate {
			node,
			input: optional().ok_or_else(|| missing_input("aggregate"))?,
		},
		LogicalPlan::Filter(node) => QueryTree::Filter {
			node,
			input: optional().ok_or_else(|| missing_input("filter"))?,
		},
		LogicalPlan::Gate(node) => QueryTree::Gate {
			node,
			input: optional().ok_or_else(|| missing_input("gate"))?,
		},
		LogicalPlan::Order(node) => QueryTree::Order {
			node,
			input: optional().ok_or_else(|| missing_input("sort"))?,
		},
		LogicalPlan::Distinct(node) => QueryTree::Distinct {
			node,
			input: optional().ok_or_else(|| missing_input("distinct"))?,
		},
		LogicalPlan::Changes(node) => QueryTree::Changes {
			node,
			input: optional().ok_or_else(|| missing_input("changes"))?,
		},
		LogicalPlan::Take(node) => QueryTree::Take {
			node,
			input: optional().ok_or_else(|| missing_input("take"))?,
		},
		LogicalPlan::Assert(node) => QueryTree::Assert {
			node,
			input: optional(),
		},
		LogicalPlan::Map(node) => QueryTree::Map {
			node,
			input: optional(),
		},
		LogicalPlan::Extend(node) => {
			let input = optional();
			if input.is_none() && node.extend.is_empty() {
				return Err(error!(empty_extend(Fragment::internal("extend"))));
			}
			QueryTree::Extend {
				node,
				input,
			}
		}
		LogicalPlan::Patch(node) => QueryTree::Patch {
			node,
			input: Some(optional().ok_or_else(|| missing_input("patch"))?),
		},
		LogicalPlan::Apply(node) => QueryTree::Apply {
			node,
			input: optional(),
		},
		LogicalPlan::Window(node) => QueryTree::Window {
			node,
			input: optional(),
		},
		LogicalPlan::JoinInner(node) => QueryTree::JoinInner {
			input: optional().ok_or_else(|| missing_input("join"))?,
			right: subtree(node.subquery, "join")?,
			on: node.on,
			alias: node.alias,
			with: node.with,
		},
		LogicalPlan::JoinLeft(node) => QueryTree::JoinLeft {
			input: optional().ok_or_else(|| missing_input("join"))?,
			right: subtree(node.subquery, "join")?,
			on: node.on,
			alias: node.alias,
			with: node.with,
		},
		LogicalPlan::JoinNatural(node) => QueryTree::JoinNatural {
			input: optional().ok_or_else(|| missing_input("join"))?,
			right: subtree(node.subquery, "join")?,
			join_type: node.join_type,
			fragment: node.fragment,
			alias: node.alias,
			with: node.with,
		},
		LogicalPlan::Lookup(node) => {
			let input = optional().ok_or_else(|| missing_input("lookup"))?;
			let Some(right) = fold(node.subquery)? else {
				return Err(error!(lookup_block_not_bare_from(node.alias.to_owned())));
			};
			QueryTree::Lookup {
				input,
				right: Box::new(right),
				join_type: node.join_type,
				on: node.on,
				alias: node.alias,
				with: node.with,
			}
		}
		LogicalPlan::Append(AppendNode::Query {
			fragment,
			with,
		}) => QueryTree::AppendQuery {
			input: optional().ok_or_else(|| missing_input("append"))?,
			right: subtree(with, "append")?,
			fragment,
		},
		LogicalPlan::DeleteTable(node) => QueryTree::DeleteTable {
			input: subtree(once(*node.input), "delete")?,
			target: node.target,
			returning: node.returning.map(|plans| subtree(plans, "returning")).transpose()?,
		},
		LogicalPlan::DeleteRingBuffer(node) => QueryTree::DeleteRingBuffer {
			input: subtree(once(*node.input), "delete")?,
			target: node.target,
			returning: node.returning.map(|plans| subtree(plans, "returning")).transpose()?,
		},
		LogicalPlan::DeleteSeries(node) => QueryTree::DeleteSeries {
			input: subtree(once(*node.input), "delete")?,
			target: node.target,
			returning: node.returning.map(|plans| subtree(plans, "returning")).transpose()?,
		},
		LogicalPlan::Update(node) => QueryTree::Update {
			input: subtree(once(*node.input), "update")?,
			target: node.target,
			returning: node.returning.map(|plans| subtree(plans, "returning")).transpose()?,
		},
		LogicalPlan::UpdateRingBuffer(node) => QueryTree::UpdateRingBuffer {
			input: subtree(once(*node.input), "update")?,
			target: node.target,
			returning: node.returning.map(|plans| subtree(plans, "returning")).transpose()?,
		},
		LogicalPlan::UpdateSeries(node) => QueryTree::UpdateSeries {
			input: subtree(once(*node.input), "update")?,
			target: node.target,
			returning: node.returning.map(|plans| subtree(plans, "returning")).transpose()?,
		},
		plan => QueryTree::Statement(plan),
	})
}

fn subtree(plans: impl IntoIterator<Item = LogicalPlan>, operator: &'static str) -> Result<Input, ValueError> {
	let tree = fold(plans)?.ok_or_else(|| missing_input(operator))?;
	Ok(Box::new(tree))
}

fn missing_input(operator: &'static str) -> ValueError {
	RqlError::MissingInput {
		operator,
		fragment: Fragment::internal(operator),
	}
	.into()
}
