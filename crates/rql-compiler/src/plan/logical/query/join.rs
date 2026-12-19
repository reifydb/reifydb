// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::collections::Vec as BumpVec;
use reifydb_catalog::catalog::Catalog;
use reifydb_core::common::JoinType;
use reifydb_rql_expression::{
	Expression,
	binary::{AndExpression, EqExpression, OrExpression},
};
use reifydb_rql_syntax::{
	ast::{
		ast::{
			Ast,
			create_view::AstSubQuery,
			expression::{AstInfix, InfixOperator},
			query::{AstFrom, AstJoin, AstUsingClause, JoinConnector},
		},
		identifier::UnresolvedObjectIdentifier,
	},
	bump::{BumpBox, BumpFragment},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	error::RqlError,
	expression::join::JoinConditionCompiler,
	plan::logical::{
		Compiler, JoinInnerNode, JoinLeftNode, JoinNaturalNode, LogicalPlan, ObjectScanNode, PipelineNode,
		RemoteScanNode, ScanPolicy, resolver, resolver::ResolvedSource, syntax,
	},
};

pub(crate) fn build_join_expressions(
	using: AstUsingClause<'_>,
	alias: &BumpFragment<'_>,
) -> Result<Vec<Expression>, ValueError> {
	let compiler = JoinConditionCompiler::new(Some(alias.to_owned()));
	let fragment = using.token.fragment.to_owned();

	let use_or = using.pairs.iter().any(|p| matches!(p.connector, Some(JoinConnector::Or)));

	let mut eq_exprs: Vec<Expression> = Vec::new();
	for pair in using.pairs {
		let pair_fragment = pair.fragment.to_owned();
		let left_expr = compiler.compile(BumpBox::into_inner(pair.first))?;
		let right_expr = compiler.compile(BumpBox::into_inner(pair.second))?;
		eq_exprs.push(Expression::Equal(EqExpression {
			left: Box::new(left_expr),
			right: Box::new(right_expr),
			fragment: pair_fragment,
		}));
	}

	if eq_exprs.len() == 1 {
		return Ok(eq_exprs);
	}

	let combined = if use_or {
		eq_exprs.into_iter()
			.reduce(|acc, expr| {
				Expression::Or(OrExpression {
					left: Box::new(acc),
					right: Box::new(expr),
					fragment: fragment.clone(),
				})
			})
			.unwrap()
	} else {
		eq_exprs.into_iter()
			.reduce(|acc, expr| {
				Expression::And(AndExpression {
					left: Box::new(acc),
					right: Box::new(expr),
					fragment: fragment.clone(),
				})
			})
			.unwrap()
	};

	Ok(vec![combined])
}

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_join(
		&self,
		ast: AstJoin<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		match ast {
			AstJoin::InnerJoin {
				subquery,
				using_clause,
				alias,
				with,
				rql,
				..
			} => {
				let subquery = self.compile_join_subquery(subquery, &alias, tx)?;
				let on = build_join_expressions(using_clause, &alias)?;
				let with = Self::compile_join_with(with.as_ref(), &alias)?;

				Ok(LogicalPlan::JoinInner(JoinInnerNode {
					subquery,
					on,
					alias: Some(alias),
					with,
					rql: rql.to_string(),
				}))
			}
			AstJoin::LeftJoin {
				subquery,
				using_clause,
				alias,
				with,
				rql,
				..
			} => {
				let subquery = self.compile_join_subquery(subquery, &alias, tx)?;
				let on = build_join_expressions(using_clause, &alias)?;
				let with = Self::compile_join_with(with.as_ref(), &alias)?;

				Ok(LogicalPlan::JoinLeft(JoinLeftNode {
					subquery,
					on,
					alias: Some(alias),
					with,
					rql: rql.to_string(),
				}))
			}
			AstJoin::NaturalJoin {
				token,
				subquery,
				join_type,
				alias,
				with,
				rql,
				..
			} => {
				let subquery = self.compile_natural_join_subquery(subquery, &alias, tx)?;
				let with = Self::compile_join_with(with.as_ref(), &alias)?;

				Ok(LogicalPlan::JoinNatural(JoinNaturalNode {
					subquery,
					join_type: join_type.map(syntax::join_type).unwrap_or(JoinType::Inner),
					fragment: token.fragment,
					alias: Some(alias),
					with,
					rql: rql.to_string(),
				}))
			}
		}
	}

	fn compile_join_subquery(
		&self,
		subquery: AstSubQuery<'bump>,
		alias: &BumpFragment<'_>,
		tx: &mut Transaction<'_>,
	) -> Result<BumpVec<'bump, LogicalPlan<'bump>>, ValueError> {
		self.compile_join_subquery_nodes(subquery, alias, tx)
	}

	fn compile_natural_join_subquery(
		&self,
		subquery: AstSubQuery<'bump>,
		alias: &BumpFragment<'_>,
		tx: &mut Transaction<'_>,
	) -> Result<BumpVec<'bump, LogicalPlan<'bump>>, ValueError> {
		self.compile_join_subquery_nodes(subquery, alias, tx)
	}

	pub(crate) fn compile_join_subquery_nodes(
		&self,
		subquery: AstSubQuery<'bump>,
		alias: &BumpFragment<'_>,
		tx: &mut Transaction<'_>,
	) -> Result<BumpVec<'bump, LogicalPlan<'bump>>, ValueError> {
		let mut nodes = subquery.statement.nodes.into_iter();
		let Some(first) = nodes.next() else {
			return Err(RqlError::MissingInput {
				operator: "join",
				fragment: Fragment::internal("join"),
			}
			.into());
		};

		let source_plan = match first {
			Ast::From(AstFrom::Source {
				source,
				..
			}) => {
				let mut unresolved =
					UnresolvedObjectIdentifier::new(source.namespace.clone(), source.name);
				unresolved = unresolved.with_alias(*alias);
				resolve_join_plan(&self.catalog, tx, &unresolved)?
			}
			Ast::Identifier(identifier) => {
				let mut unresolved = UnresolvedObjectIdentifier::new(vec![], identifier.token.fragment);
				unresolved = unresolved.with_alias(*alias);
				resolve_join_plan(&self.catalog, tx, &unresolved)?
			}
			Ast::Infix(AstInfix {
				left,
				operator,
				right,
				..
			}) => {
				assert!(matches!(operator, InfixOperator::AccessTable(_)));
				let Ast::Identifier(namespace) = &*left else {
					unreachable!()
				};
				let Ast::Identifier(table) = &*right else {
					unreachable!()
				};

				let mut unresolved = UnresolvedObjectIdentifier::new(
					vec![namespace.token.fragment],
					table.token.fragment,
				);
				unresolved = unresolved.with_alias(*alias);
				resolve_join_plan(&self.catalog, tx, &unresolved)?
			}
			other => self.compile_query_step(other, tx)?,
		};

		let remaining: Vec<LogicalPlan<'bump>> =
			nodes.map(|node| self.compile_query_step(node, tx)).collect::<Result<_, ValueError>>()?;

		let mut result = BumpVec::with_capacity_in(1, self.bump);
		if remaining.is_empty() {
			result.push(source_plan);
		} else {
			let mut steps = BumpVec::with_capacity_in(1 + remaining.len(), self.bump);
			steps.push(source_plan);
			for plan in remaining {
				steps.push(plan);
			}
			result.push(LogicalPlan::Pipeline(PipelineNode {
				steps,
			}));
		}
		Ok(result)
	}
}

fn resolve_join_plan<'bump>(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	unresolved: &UnresolvedObjectIdentifier,
) -> Result<LogicalPlan<'bump>, ValueError> {
	let resolved = resolver::resolve_unresolved_source(catalog, tx, unresolved)?;
	match resolved {
		ResolvedSource::Object(p) => Ok(LogicalPlan::SourceScan(ObjectScanNode {
			source: p,
			columns: None,
			index: None,
			policy: ScanPolicy::Pending,
		})),
		ResolvedSource::Remote {
			address,
			token,
			local_namespace,
			remote_name,
		} => Ok(LogicalPlan::RemoteScan(RemoteScanNode {
			address,
			token,
			local_namespace,
			remote_name,
		})),
	}
}
