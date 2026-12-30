// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod position;

use std::{fmt::Debug, sync::Arc, vec::IntoIter};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::{
	fingerprint::StatementFingerprint, interface::catalog::namespace::Namespace, metrics::collect::MetricsCollector,
};
use reifydb_rql_syntax::{
	ast::ast::AstStatement,
	token::token::{TokenKind, Tokens},
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, value::system_columns::SystemColumn};

use crate::{
	compile::position::Rebase,
	instruction::Instruction,
	logical::{LogicalPlan, PlanTarget},
	physical::PhysicalPlan,
	query::QueryPlan,
};

pub const OUTPUT_COLUMN: &str = "value";

pub type PolicyHook<'a> = dyn Fn(Vec<LogicalPlan>, &dyn RqlCompiler, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>
	+ 'a;

#[derive(Debug, Clone)]
pub struct Compiled {
	pub instructions: Arc<[Instruction]>,
	pub is_output: bool,
	pub fingerprint: StatementFingerprint,
	pub normalized_rql: Arc<str>,
	pub named_system_columns: Vec<SystemColumn>,
	pub rebase: Option<Arc<Rebase>>,
}

pub enum CompilationResult {
	Ready(Arc<Vec<Compiled>>),
	Incremental(IncrementalCompilation),
}

pub struct IncrementalCompilation {
	pub tokens: Tokens<TokenKind>,
	pub statements: IntoIter<AstStatement>,
}

pub trait RqlCompiler: MetricsCollector + Debug {
	fn compile(
		&self,
		tx: &mut Transaction<'_>,
		query: &str,
		policy: &PolicyHook<'_>,
	) -> Result<CompilationResult, ValueError>;

	fn compile_exact(
		&self,
		tx: &mut Transaction<'_>,
		body: &str,
		policy: &PolicyHook<'_>,
	) -> Result<CompilationResult, ValueError>;

	fn compile_query_plan(
		&self,
		tx: &mut Transaction<'_>,
		statement: AstStatement,
		policy: &PolicyHook<'_>,
	) -> Result<Option<(QueryPlan, Vec<SystemColumn>)>, ValueError>;

	fn compile_next(
		&self,
		tx: &mut Transaction<'_>,
		state: &mut IncrementalCompilation,
		policy: &PolicyHook<'_>,
	) -> Result<Option<Compiled>, ValueError>;

	fn compile_logical(
		&self,
		tx: &mut Transaction<'_>,
		statement: AstStatement,
		target: PlanTarget,
	) -> Result<Vec<LogicalPlan>, ValueError>;

	fn explain(
		&self,
		tx: &mut Transaction<'_>,
		statement: AstStatement,
		policy: &PolicyHook<'_>,
	) -> Result<Option<PhysicalPlan>, ValueError>;

	fn remote_target(&self, tx: &mut Transaction<'_>, query: &str) -> Result<Option<Namespace>, ValueError>;

	fn clear(&self);
}
