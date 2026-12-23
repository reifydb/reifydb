// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod compile_capacity;

use compile_capacity::CompileCapacity;

use crate::compiler::{instruction::compile_instructions, materialize::materialize_query_plan_with};
pub(crate) mod control;
pub(crate) mod expression;
pub(crate) mod instruction;
pub(crate) mod leaf;
pub(crate) mod materialize;
pub(crate) mod scripting;

use std::{
	fmt,
	fmt::Debug,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_catalog::catalog::Catalog;
use reifydb_core::event::catalog::CatalogStamp;
use reifydb_model::{
	common::CommitVersion,
	error::diagnostic::ephemeral_subscription,
	fingerprint::{CompilationFingerprint, StatementFingerprint},
	interface::catalog::namespace::Namespace,
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_plan::{
	instruction::{Addr, Instruction},
	query::QueryPlan,
};
use reifydb_rql_syntax::{
	ast::{ast::AstStatement, parse, parse_tokens},
	token::masked::lex_masked,
};
use reifydb_runtime::cache::sync::SyncLru;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, util::hash::xxh3_128, value::system_columns::SystemColumn};

use crate::{
	fingerprint::statement::fingerprint_of,
	optimize::optimize_physical,
	plan::{
		logical::{LogicalPlan, compile::find_remote_target},
		plan,
		system_columns::{check_flow_system_columns, named_system_columns},
	},
};

pub fn constrain_policy<F>(f: F) -> F
where
	F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
{
	f
}

#[derive(Debug, Clone)]
pub struct Compiled {
	pub instructions: Arc<[Instruction]>,
	pub is_output: bool,
	pub fingerprint: StatementFingerprint,
	pub normalized_rql: Arc<str>,
	pub named_system_columns: Vec<SystemColumn>,
}

pub enum CompilationResult {
	Ready(Arc<Vec<Compiled>>),
	Incremental(IncrementalCompilation),
}

pub struct IncrementalCompilation {
	query: String,
	total_statements: usize,
	current: usize,
}

#[derive(Debug, Clone)]
pub struct Compiler(Arc<CompilerInner>);

#[derive(Clone)]
struct CachedPlan {
	stamp: CommitVersion,
	plans: Arc<Vec<Compiled>>,
}

struct CompilerInner {
	catalog: Catalog,
	routines: Routines,
	cache: SyncLru<CompilationFingerprint, CachedPlan>,
	stamp: CatalogStamp,
	hits: AtomicU64,
	misses: AtomicU64,
}

impl Debug for CompilerInner {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("CompilerInner")
			.field("catalog", &self.catalog)
			.field("cache_len", &self.cache.len())
			.field("cache_capacity", &self.cache.capacity())
			.finish()
	}
}

impl Compiler {
	pub fn new(catalog: Catalog, routines: Routines, stamp: CatalogStamp) -> Self {
		Self(Arc::new(CompilerInner {
			catalog,
			routines,
			cache: SyncLru::new(CompileCapacity::DEFAULT.entries()),
			stamp,
			hits: AtomicU64::new(0),
			misses: AtomicU64::new(0),
		}))
	}

	fn cached(&self, tx: &Transaction<'_>, fingerprint: &CompilationFingerprint) -> Option<Arc<Vec<Compiled>>> {
		let found = if self.0.stamp.may_read(tx.version(), tx.has_pending_catalog_changes()) {
			self.0.cache
				.get(fingerprint)
				.filter(|entry| self.0.stamp.is_fresh(entry.stamp))
				.map(|entry| entry.plans)
		} else {
			None
		};
		if found.is_some() {
			self.0.hits.fetch_add(1, Ordering::Relaxed);
		} else {
			self.0.misses.fetch_add(1, Ordering::Relaxed);
		}
		found
	}

	fn remember(&self, tx: &Transaction<'_>, fingerprint: CompilationFingerprint, plans: &Arc<Vec<Compiled>>) {
		if !self.0.stamp.may_store(tx.version(), tx.has_pending_catalog_changes()) {
			return;
		}
		self.0.cache.put(
			fingerprint,
			CachedPlan {
				stamp: tx.version(),
				plans: plans.clone(),
			},
		);
	}

	pub fn compile<F>(
		&self,
		tx: &mut Transaction<'_>,
		query: &str,
		policy: F,
	) -> Result<CompilationResult, ValueError>
	where
		F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
	{
		let cacheable = tx.identity().is_privileged();
		let fingerprint = CompilationFingerprint::from(xxh3_128(query.as_bytes()));
		if cacheable && let Some(cached) = self.cached(&*tx, &fingerprint) {
			return Ok(CompilationResult::Ready(cached));
		}

		let lex = lex_masked(Arc::from(query))?;
		let tokens = lex.tokens.clone();
		let statements = parse_tokens(lex.tokens)?;

		let has_ddl = statements.iter().any(|s| s.contains_ddl());
		let total_statements = statements.len();
		let needs_incremental = total_statements > 1 && has_ddl;

		if needs_incremental {
			return Ok(CompilationResult::Incremental(IncrementalCompilation {
				query: query.to_string(),
				total_statements,
				current: 0,
			}));
		}

		let mut plans = Vec::new();
		for statement in statements {
			let is_output = statement.is_output;
			let (fingerprint, normalized_rql) = fingerprint_of(&tokens, &statement);
			if let Some(mut physical) = plan(&self.0.catalog, tx, statement, &policy)? {
				optimize_physical(&mut physical);
				let named_system_columns = named_system_columns(&mut physical)?;
				plans.push(Compiled {
					instructions: compile_instructions(physical, &self.0.routines)?,
					is_output,
					fingerprint,
					normalized_rql,
					named_system_columns,
				});
			}
		}

		let plans = Arc::new(plans);
		if cacheable && !has_ddl && query.len() <= CompileCapacity::CACHED_QUERY_BYTES_MAX {
			self.remember(&*tx, fingerprint, &plans);
		}
		Ok(CompilationResult::Ready(plans))
	}

	pub fn compile_query_plan<F>(
		&self,
		tx: &mut Transaction<'_>,
		statement: AstStatement,
		policy: F,
	) -> Result<Option<(QueryPlan, Vec<SystemColumn>)>, ValueError>
	where
		F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
	{
		let Some(mut physical) = plan(&self.0.catalog, tx, statement, &policy)? else {
			return Ok(None);
		};
		optimize_physical(&mut physical);
		check_flow_system_columns(&mut physical)?;
		let named_system_columns = named_system_columns(&mut physical)?;
		let plan = materialize_query_plan_with(physical, |_| ephemeral_subscription::single_query_required())?;
		Ok(Some((plan, named_system_columns)))
	}

	pub fn compile_next<F>(
		&self,
		tx: &mut Transaction<'_>,
		state: &mut IncrementalCompilation,
		policy: &F,
	) -> Result<Option<Compiled>, ValueError>
	where
		F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
	{
		if state.current >= state.total_statements {
			return Ok(None);
		}

		let lex = lex_masked(Arc::from(state.query.as_str()))?;
		let tokens = lex.tokens.clone();
		let statements = parse_tokens(lex.tokens)?;
		let idx = state.current;
		state.current += 1;

		let statement = statements.into_iter().nth(idx).unwrap();
		let is_output = statement.is_output;
		let (fingerprint, normalized_rql) = fingerprint_of(&tokens, &statement);
		if let Some(mut physical) = plan(&self.0.catalog, tx, statement, policy)? {
			optimize_physical(&mut physical);
			let named_system_columns = named_system_columns(&mut physical)?;
			Ok(Some(Compiled {
				instructions: compile_instructions(physical, &self.0.routines)?,
				is_output,
				fingerprint,
				normalized_rql,
				named_system_columns,
			}))
		} else {
			self.compile_next(tx, state, policy)
		}
	}

	pub fn remote_target(&self, tx: &mut Transaction<'_>, query: &str) -> Result<Option<Namespace>, ValueError> {
		let source: Arc<str> = Arc::from(query);
		for statement in parse(&source)? {
			if let Some(namespace) = find_remote_target(&self.0.catalog, tx, statement)? {
				return Ok(Some(namespace));
			}
		}
		Ok(None)
	}

	pub fn clear(&self) {
		self.0.cache.clear();
	}
}

impl MetricsCollector for Compiler {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		out.push(MetricsSample::counter("plan_cache", "hits", self.0.hits.load(Ordering::Relaxed)));
		out.push(MetricsSample::counter("plan_cache", "misses", self.0.misses.load(Ordering::Relaxed)));
	}
}

struct LoopContext {
	continue_addr: Addr,

	break_patches: Vec<usize>,

	scope_depth: usize,
}

struct InstructionCompiler {
	routines: Routines,
	instructions: Vec<Instruction>,
	loop_stack: Vec<LoopContext>,
	scope_depth: usize,
}

#[cfg(test)]
mod tests;
