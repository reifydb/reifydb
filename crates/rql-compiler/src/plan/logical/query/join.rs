// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::{common::JoinType, operator_with::JoinWith};
use reifydb_rql_expression::{
	Expression,
	binary::{AndExpression, EqExpression, OrExpression},
};
use reifydb_rql_expression_compile::expression::join::JoinConditionCompiler;
use reifydb_rql_plan::{
	error::RqlError,
	logical::{
		JoinInnerNode, JoinLeftNode, JoinNaturalNode, LogicalPlan, ObjectScanNode, PipelineNode,
		RemoteScanNode, ScanPolicy,
	},
};
use reifydb_rql_syntax::{
	ast::{
		ast::{
			Ast, AstStatement,
			create_view::AstSubQuery,
			expression::{AstInfix, InfixOperator},
			query::{AstFrom, AstJoin, AstJoinExpressionPair, AstJoinType, AstUsingClause, JoinConnector},
		},
		identifier::UnresolvedObjectIdentifier,
	},
	print::{error::PrintError, expression::to_syntax, printer::print_node_lifted},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::plan::logical::{
	Compiler, operator_with::join::print::join_with_ast, query::from::refuse_index, resolver,
	resolver::ResolvedSource, syntax,
};

pub(crate) fn build_join_expressions(using: AstUsingClause, alias: &Fragment) -> Result<Vec<Expression>, ValueError> {
	let compiler = JoinConditionCompiler::new(Some(alias.to_owned()));
	let fragment = using.token.to_owned();

	let use_or = using.pairs.iter().any(|p| matches!(p.connector, Some(JoinConnector::Or)));

	let mut eq_exprs: Vec<Expression> = Vec::new();
	for pair in using.pairs {
		let pair_fragment = pair.fragment.to_owned();
		let left_expr = compiler.compile(*pair.first)?;
		let right_expr = compiler.compile(*pair.second)?;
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

pub(crate) fn inner_join_ast(
	on: &[Expression],
	alias: &Option<Fragment>,
	with: &JoinWith,
	right: AstStatement,
	lifted: &[Fragment],
) -> Result<Ast, (PrintError, AstStatement)> {
	let Some(alias) = alias else {
		return Err((
			PrintError::Unsupported {
				construct: "join without alias",
			},
			right,
		));
	};
	let using_clause = match using_clause(on) {
		Ok(using_clause) => using_clause,
		Err(error) => return Err((error, right)),
	};
	checked(
		AstJoin::InnerJoin {
			token: Fragment::internal("join"),
			subquery: AstSubQuery {
				token: Fragment::internal("{"),
				statement: right,
			},
			using_clause,
			alias: Fragment::internal(alias.text()),
			with: join_with_ast(with),
		},
		lifted,
	)
}

pub(crate) fn left_join_ast(
	on: &[Expression],
	alias: &Option<Fragment>,
	with: &JoinWith,
	right: AstStatement,
	lifted: &[Fragment],
) -> Result<Ast, (PrintError, AstStatement)> {
	let Some(alias) = alias else {
		return Err((
			PrintError::Unsupported {
				construct: "join without alias",
			},
			right,
		));
	};
	let using_clause = match using_clause(on) {
		Ok(using_clause) => using_clause,
		Err(error) => return Err((error, right)),
	};
	checked(
		AstJoin::LeftJoin {
			token: Fragment::internal("left"),
			subquery: AstSubQuery {
				token: Fragment::internal("{"),
				statement: right,
			},
			using_clause,
			alias: Fragment::internal(alias.text()),
			with: join_with_ast(with),
		},
		lifted,
	)
}

pub(crate) fn natural_join_ast(
	join_type: JoinType,
	alias: &Option<Fragment>,
	with: &JoinWith,
	right: AstStatement,
	lifted: &[Fragment],
) -> Result<Ast, (PrintError, AstStatement)> {
	let Some(alias) = alias else {
		return Err((
			PrintError::Unsupported {
				construct: "join without alias",
			},
			right,
		));
	};
	checked(
		AstJoin::NaturalJoin {
			token: Fragment::internal("natural"),
			subquery: AstSubQuery {
				token: Fragment::internal("{"),
				statement: right,
			},
			join_type: Some(match join_type {
				JoinType::Inner => AstJoinType::Inner,
				JoinType::Left => AstJoinType::Left,
			}),
			alias: Fragment::internal(alias.text()),
			with: join_with_ast(with),
		},
		lifted,
	)
}

fn using_clause(on: &[Expression]) -> Result<AstUsingClause, PrintError> {
	let unsupported = PrintError::Unsupported {
		construct: "join condition",
	};
	let [root] = on else {
		return Err(unsupported);
	};
	let mut equals = Vec::new();
	let mut connectors = Vec::new();
	let mut node = root;
	loop {
		match node {
			Expression::And(and) => {
				equals.push(&*and.right);
				connectors.push(JoinConnector::And);
				node = &and.left;
			}
			Expression::Or(or) => {
				equals.push(&*or.right);
				connectors.push(JoinConnector::Or);
				node = &or.left;
			}
			_ => {
				equals.push(node);
				break;
			}
		}
	}
	equals.reverse();
	connectors.reverse();
	let pairs = equals
		.into_iter()
		.enumerate()
		.map(|(i, equal)| match equal {
			Expression::Equal(equal) => Ok(AstJoinExpressionPair {
				first: Box::new(to_syntax(&equal.left)?),
				second: Box::new(to_syntax(&equal.right)?),
				connector: connectors.get(i).copied(),
				fragment: Fragment::internal("("),
			}),
			_ => Err(unsupported.clone()),
		})
		.collect::<Result<_, PrintError>>()?;
	Ok(AstUsingClause {
		token: Fragment::internal("using"),
		pairs,
	})
}

fn checked(join: AstJoin, lifted: &[Fragment]) -> Result<Ast, (PrintError, AstStatement)> {
	let join = Ast::Join(Box::new(join));
	let Err(error) = print_node_lifted(&join, lifted) else {
		return Ok(join);
	};
	let Ast::Join(join) = join else {
		unreachable!("checked wraps only a join");
	};
	let statement = match *join {
		AstJoin::InnerJoin {
			subquery,
			..
		}
		| AstJoin::LeftJoin {
			subquery,
			..
		}
		| AstJoin::NaturalJoin {
			subquery,
			..
		} => subquery.statement,
	};
	Err((error, statement))
}

impl Compiler {
	pub(crate) fn compile_join(&self, ast: AstJoin, tx: &mut Transaction<'_>) -> Result<LogicalPlan, ValueError> {
		match ast {
			AstJoin::InnerJoin {
				subquery,
				using_clause,
				alias,
				with,
				..
			} => {
				let subquery = self.compile_join_subquery(subquery, &alias, tx)?;
				let on = build_join_expressions(using_clause, &alias)?;
				let with = Self::compile_join_with(with.as_ref(), &alias, self.target.get())?;

				Ok(LogicalPlan::JoinInner(JoinInnerNode {
					subquery,
					on,
					alias: Some(alias.to_owned()),
					with,
				}))
			}
			AstJoin::LeftJoin {
				subquery,
				using_clause,
				alias,
				with,
				..
			} => {
				let subquery = self.compile_join_subquery(subquery, &alias, tx)?;
				let on = build_join_expressions(using_clause, &alias)?;
				let with = Self::compile_join_with(with.as_ref(), &alias, self.target.get())?;

				Ok(LogicalPlan::JoinLeft(JoinLeftNode {
					subquery,
					on,
					alias: Some(alias.to_owned()),
					with,
				}))
			}
			AstJoin::NaturalJoin {
				token,
				subquery,
				join_type,
				alias,
				with,
				..
			} => {
				let subquery = self.compile_natural_join_subquery(subquery, &alias, tx)?;
				let with = Self::compile_join_with(with.as_ref(), &alias, self.target.get())?;

				Ok(LogicalPlan::JoinNatural(JoinNaturalNode {
					subquery,
					join_type: join_type.map(syntax::join_type).unwrap_or(JoinType::Inner),
					fragment: token.to_owned(),
					alias: Some(alias.to_owned()),
					with,
				}))
			}
		}
	}

	fn compile_join_subquery(
		&self,
		subquery: AstSubQuery,
		alias: &Fragment,
		tx: &mut Transaction<'_>,
	) -> Result<Vec<LogicalPlan>, ValueError> {
		self.compile_join_subquery_nodes(subquery, alias, tx)
	}

	fn compile_natural_join_subquery(
		&self,
		subquery: AstSubQuery,
		alias: &Fragment,
		tx: &mut Transaction<'_>,
	) -> Result<Vec<LogicalPlan>, ValueError> {
		self.compile_join_subquery_nodes(subquery, alias, tx)
	}

	pub(crate) fn compile_join_subquery_nodes(
		&self,
		subquery: AstSubQuery,
		alias: &Fragment,
		tx: &mut Transaction<'_>,
	) -> Result<Vec<LogicalPlan>, ValueError> {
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
				index_name,
				..
			}) => {
				refuse_index(index_name)?;
				let mut unresolved =
					UnresolvedObjectIdentifier::new(source.namespace.clone(), source.name);
				unresolved = unresolved.with_alias(alias.clone());
				resolve_join_plan(&self.catalog, tx, &unresolved)?
			}
			other => match source_path(&other).as_deref().and_then(<[Fragment]>::split_last) {
				Some((name, namespace)) => {
					let unresolved =
						UnresolvedObjectIdentifier::new(namespace.to_vec(), name.clone())
							.with_alias(alias.clone());
					resolve_join_plan(&self.catalog, tx, &unresolved)?
				}
				None => self.compile_query_step(other, tx)?,
			},
		};

		let remaining: Vec<LogicalPlan> =
			nodes.map(|node| self.compile_query_step(node, tx)).collect::<Result<_, ValueError>>()?;

		let mut result = Vec::with_capacity(1);
		if remaining.is_empty() {
			result.push(source_plan);
		} else {
			let mut steps = Vec::with_capacity(1 + remaining.len());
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

fn source_path(ast: &Ast) -> Option<Vec<Fragment>> {
	match ast {
		Ast::Identifier(identifier) => Some(vec![identifier.token.clone()]),
		Ast::Infix(AstInfix {
			left,
			operator: InfixOperator::AccessNamespace(_) | InfixOperator::AccessTable(_),
			right,
			..
		}) => {
			let mut path = source_path(left)?;
			path.extend(source_path(right)?);
			Some(path)
		}
		_ => None,
	}
}

fn resolve_join_plan(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	unresolved: &UnresolvedObjectIdentifier,
) -> Result<LogicalPlan, ValueError> {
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
			from: unresolved.name.clone(),
		})),
	}
}
