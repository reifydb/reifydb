// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::namespace::Namespace;
use reifydb_rql_plan::logical::{LogicalPlan, PlanTarget};
use reifydb_rql_syntax::ast::ast::AstStatement;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{is::IsUint, number::parse::parse_primitive_uint},
};
use tracing::instrument;

pub mod alter;
pub mod append;
pub mod authentication_method;
pub mod column_bound;
pub(crate) mod compile;
pub mod create;
pub mod drop;
pub mod mutate;
pub mod operator_with;
pub mod partition_predicate;
pub mod query;
pub mod reserved;
pub mod resolver;
pub mod row_predicate;
pub mod scripting;
pub mod series_predicate;
pub(crate) mod syntax;
pub mod time_domain;
pub mod tree;
pub mod union;
pub mod variable;

pub(crate) struct Compiler {
	pub catalog: Catalog,
	pub target: Cell<PlanTarget>,
	pub remote_target: Cell<Option<Namespace>>,
}

#[instrument(name = "rql::compile::logical", level = "debug", skip(catalog, tx, ast))]
pub fn compile_logical(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	ast: AstStatement,
	target: PlanTarget,
) -> Result<Vec<LogicalPlan>, ValueError> {
	Compiler {
		catalog: catalog.clone(),
		target: Cell::new(target),
		remote_target: Cell::new(None),
	}
	.compile(ast, tx)
}

pub(crate) fn whole_number<T: IsUint + 'static>(fragment: &Fragment) -> Option<T> {
	if fragment.text().contains(['.', 'e', 'E']) {
		return None;
	}
	parse_primitive_uint(fragment.clone()).ok()
}
