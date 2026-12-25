// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::catalog::Catalog;
use reifydb_model::interface::catalog::namespace::Namespace;
use reifydb_rql_syntax::ast::ast::AstStatement;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::{
	error::RqlError,
	plan::{
		logical::{LogicalPlan, PlanTarget, compile_logical},
		physical::{Compiler, PhysicalPlan},
	},
};

pub mod access;
pub mod logical;
pub mod physical;
pub mod system_columns;

#[instrument(name = "rql::plan", level = "trace", skip(catalog, rx, statement, lifted, policy))]
pub fn plan(
	catalog: &Catalog,
	rx: &mut Transaction<'_>,
	statement: AstStatement,
	target: PlanTarget,
	lifted: &Arc<[Fragment]>,
	policy: impl Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
) -> Result<Option<PhysicalPlan>, ValueError> {
	let logical = compile_logical(catalog, rx, statement, target)?;
	let logical = policy(logical, catalog, rx)?;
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
