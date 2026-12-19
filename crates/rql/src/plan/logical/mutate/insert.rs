// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::expression::{AliasExpression, Expression, reference::IdentExpression};
use reifydb_rql_frontend::{
	ast::{
		ast::{
			Ast,
			dml::{AstInsert, AstInsertWith},
			query::AstFrom,
		},
		identifier::{
			MaybeQualifiedDictionaryIdentifier, MaybeQualifiedQueueIdentifier,
			MaybeQualifiedRingBufferIdentifier, MaybeQualifiedSeriesIdentifier,
			MaybeQualifiedTableIdentifier, UnresolvedObjectIdentifier,
		},
	},
	bump::{BumpBox, BumpVec},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	error::{IdentifierError, RqlError},
	expression::ExpressionCompiler,
	plan::{
		logical::{
			Compiler, InlineDataNode, LogicalPlan,
			mutate::{
				compile_returning_clause,
				node::{
					InsertDictionaryNode, InsertQueueNode, InsertRingBufferNode, InsertSeriesNode,
					InsertTableNode,
				},
			},
		},
		view_not_writable,
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_insert(
		&self,
		ast: AstInsert<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let unresolved_target = ast.target;
		let source_ast = BumpBox::into_inner(ast.source);
		let returning = compile_returning_clause(ast.returning)?;
		let returning = self.compile_returning_pipeline(returning, &unresolved_target, tx)?;
		let source = self.compile_insert_source(source_ast, &unresolved_target, tx)?;
		self.build_insert_node(unresolved_target, source, ast.with_options, returning, tx)
	}

	fn compile_insert_source(
		&self,
		source_ast: Ast<'bump>,
		unresolved_target: &UnresolvedObjectIdentifier<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		match source_ast {
			Ast::From(AstFrom::Inline {
				list,
				..
			}) if list.nodes.iter().any(|n| matches!(n, Ast::Tuple(_))) => {
				let has_inlines = list.nodes.iter().any(|n| matches!(n, Ast::Inline(_)));
				if has_inlines {
					return Err(RqlError::InsertMixedRowTypes {
						fragment: list.token.fragment.to_owned(),
					}
					.into());
				}
				self.compile_ordinal_tuples(unresolved_target, list.nodes, tx)
			}
			other => self.compile_query_step(other, tx),
		}
	}

	fn build_insert_node(
		&self,
		unresolved_target: UnresolvedObjectIdentifier<'bump>,
		source: LogicalPlan<'bump>,
		with_options: Option<AstInsertWith<'bump>>,
		returning: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let target_name = unresolved_target.name.text();
		let name = unresolved_target.name;
		let namespace = unresolved_target.namespace;
		let ns_segments: Vec<&str> = namespace.iter().map(|n| n.text()).collect();

		let ns = if let Some(ns) = self.catalog.find_namespace_by_segments(tx, &ns_segments)? {
			if let Some(address) = ns.address() {
				let refusal = IdentifierError::RemoteNamespace {
					namespace: ns_segments.join("::"),
					name: target_name.to_string(),
					address: address.to_string(),
					fragment: name.to_owned(),
				};
				self.remote_target.set(Some(ns));
				return Err(refusal.into());
			}
			ns
		} else {
			if with_options.is_some() {
				return Err(RqlError::InsertWithOnlyForQueues {
					fragment: name.to_owned(),
				}
				.into());
			}
			let mut target = MaybeQualifiedTableIdentifier::new(name);
			if !namespace.is_empty() {
				target = target.with_namespace(namespace);
			}
			return Ok(LogicalPlan::InsertTable(InsertTableNode {
				target,
				source: BumpBox::new_in(source, self.bump),
				returning,
			}));
		};

		let namespace_id = ns.id();

		if with_options.is_some() && self.catalog.find_queue_by_name(tx, namespace_id, target_name)?.is_none() {
			if let Some(refusal) =
				view_not_writable(&self.catalog, tx, &ns, target_name, "INSERT", name.to_owned())?
			{
				return Err(refusal);
			}
			return Err(RqlError::InsertWithOnlyForQueues {
				fragment: name.to_owned(),
			}
			.into());
		}

		if self.catalog.find_ringbuffer_by_name(tx, namespace_id, target_name)?.is_some() {
			let mut target = MaybeQualifiedRingBufferIdentifier::new(name);
			if !namespace.is_empty() {
				target = target.with_namespace(namespace);
			}
			return Ok(LogicalPlan::InsertRingBuffer(InsertRingBufferNode {
				target,
				source: BumpBox::new_in(source, self.bump),
				returning,
			}));
		}

		if self.catalog.find_queue_by_name(tx, namespace_id, target_name)?.is_some() {
			if let Some(refusal) =
				view_not_writable(&self.catalog, tx, &ns, target_name, "INSERT", name.to_owned())?
			{
				return Err(refusal);
			}
			let mut target = MaybeQualifiedQueueIdentifier::new(name);
			if !namespace.is_empty() {
				target = target.with_namespace(namespace);
			}
			let (deduplication_key, not_before) = compile_insert_with(with_options)?;
			return Ok(LogicalPlan::InsertQueue(InsertQueueNode {
				target,
				source: BumpBox::new_in(source, self.bump),
				deduplication_key,
				not_before,
				returning,
			}));
		}

		if self.catalog.find_dictionary_by_name(tx, namespace_id, target_name)?.is_some() {
			let mut target = MaybeQualifiedDictionaryIdentifier::new(name);
			if !namespace.is_empty() {
				target = target.with_namespace(namespace);
			}
			return Ok(LogicalPlan::InsertDictionary(InsertDictionaryNode {
				target,
				source: BumpBox::new_in(source, self.bump),
				returning,
			}));
		}

		if self.catalog.find_series_by_name(tx, namespace_id, target_name)?.is_some() {
			let mut target = MaybeQualifiedSeriesIdentifier::new(name);
			if !namespace.is_empty() {
				target = target.with_namespace(namespace);
			}
			return Ok(LogicalPlan::InsertSeries(InsertSeriesNode {
				target,
				source: BumpBox::new_in(source, self.bump),
				returning,
			}));
		}

		let mut target = MaybeQualifiedTableIdentifier::new(name);
		if !namespace.is_empty() {
			target = target.with_namespace(namespace);
		}
		Ok(LogicalPlan::InsertTable(InsertTableNode {
			target,
			source: BumpBox::new_in(source, self.bump),
			returning,
		}))
	}

	fn compile_ordinal_tuples(
		&self,
		target: &UnresolvedObjectIdentifier<'bump>,
		nodes: Vec<Ast<'bump>>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = target.namespace.iter().map(|n| n.text()).collect();
		let target_name = target.name.text();

		let ns_name = if ns_segments.is_empty() {
			"default".to_string()
		} else {
			ns_segments.join("::")
		};
		let column_names = self.catalog.resolve_column_names(tx, &ns_name, target_name)?;

		let mut rows = Vec::with_capacity(nodes.len());
		for node in nodes {
			let tuple = match node {
				Ast::Tuple(t) => t,
				_ => unreachable!("validated to contain only tuples"),
			};
			let tuple_len = tuple.nodes.len();

			if tuple_len != column_names.len() {
				if column_names.is_empty()
					&& let Some(ns) = self.catalog.find_namespace_by_segments(tx, &ns_segments)?
					&& let Some(refusal) = view_not_writable(
						&self.catalog,
						tx,
						&ns,
						target_name,
						"INSERT",
						target.name.to_owned(),
					)? {
					return Err(refusal);
				}
				return Err(RqlError::InsertOrdinalWrongLength {
					fragment: tuple.token.fragment.to_owned(),
					expected: column_names.len(),
					actual: tuple_len,
					column_names: column_names.clone(),
				}
				.into());
			}

			let mut alias_fields = Vec::with_capacity(tuple_len);
			for (i, value_ast) in tuple.nodes.into_iter().enumerate() {
				let col_name = &column_names[i];
				let value_token_fragment = &value_ast.token().fragment;
				let fragment = Fragment::Statement {
					text: Arc::from(col_name.as_str()),
					line: value_token_fragment.line(),
					column: value_token_fragment.column(),
				};
				let alias = IdentExpression(fragment.clone());
				let expr = ExpressionCompiler::compile(value_ast)?;

				alias_fields.push(AliasExpression {
					alias,
					expression: Box::new(expr),
					fragment,
				});
			}
			rows.push(alias_fields);
		}

		Ok(LogicalPlan::InlineData(InlineDataNode {
			rows,
		}))
	}
}

fn compile_insert_with(
	with_options: Option<AstInsertWith<'_>>,
) -> Result<(Option<Expression>, Option<Expression>), ValueError> {
	let Some(with_options) = with_options else {
		return Ok((None, None));
	};

	let deduplication_key = with_options
		.deduplication_key
		.map(|ast| ExpressionCompiler::compile(BumpBox::into_inner(ast)))
		.transpose()?;
	let not_before =
		with_options.not_before.map(|ast| ExpressionCompiler::compile(BumpBox::into_inner(ast))).transpose()?;

	Ok((deduplication_key, not_before))
}
