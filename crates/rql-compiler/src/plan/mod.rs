// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::interface::catalog::namespace::Namespace;
use reifydb_rql_plan::{
	compile::{PolicyHook, RqlCompiler},
	error::RqlError,
	logical::PlanTarget,
	physical::PhysicalPlan,
};
use reifydb_rql_syntax::ast::ast::AstStatement;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::plan::{logical::compile_logical, physical::Compiler};

pub mod access;
pub mod logical;
pub mod physical;
pub mod system_columns;

#[instrument(name = "rql::plan", level = "trace", skip(compiler, catalog, rx, statement, lifted, policy))]
pub fn plan(
	compiler: &dyn RqlCompiler,
	catalog: &Catalog,
	rx: &mut Transaction<'_>,
	statement: AstStatement,
	target: PlanTarget,
	lifted: &Arc<[Fragment]>,
	policy: &PolicyHook<'_>,
) -> Result<Option<PhysicalPlan>, ValueError> {
	let logical = compile_logical(catalog, rx, statement, target)?;
	let logical = policy(logical, compiler, catalog, rx)?;
	Compiler {
		catalog: catalog.clone(),
		lifted: Arc::clone(lifted),
	}
	.compile(rx, logical)
}

pub(crate) fn view_not_writable(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	namespace: &Namespace,
	name: &str,
	operation: &'static str,
	fragment: Fragment,
) -> Result<Option<ValueError>, ValueError> {
	if namespace.address().is_some() || catalog.find_view_by_name(tx, namespace.id(), name)?.is_none() {
		return Ok(None);
	}
	Ok(Some(RqlError::ViewNotWritable {
		namespace: namespace.name().to_string(),
		view: name.to_string(),
		operation,
		fragment,
	}
	.into()))
}
