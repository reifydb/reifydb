// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod compile_capacity;

use compile_capacity::CompileCapacity;

use crate::compiler::{
	instruction::{compile_instructions, needs_incremental_compile},
	materialize::materialize_query_plan_with,
};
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

use bumpalo::{Bump, collections::Vec as BumpVec};
use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	common::CommitVersion,
	error::diagnostic::ephemeral_subscription,
	fingerprint::{CompilationFingerprint, StatementFingerprint},
	interface::catalog::namespace::Namespace,
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_frontend::ast::{ast::AstStatement, parse_str};
use reifydb_runtime::cache::sync::SyncLru;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, util::hash::xxh3_128, value::system_columns::SystemColumn};

use crate::{
	fingerprint::statement::{fingerprint_statement, normalize_statement},
	instruction::{Addr, Instruction},
	optimize::optimize_physical,
	plan::{
		logical::{LogicalPlan, compile::find_remote_target},
		plan, plan_with_policy,
		system_columns::{check_flow_system_columns, named_system_columns},
	},
	query::QueryPlan,
};

pub fn constrain_policy<F>(f: F) -> F
where
	F: for<'a> Fn(
		BumpVec<'a, LogicalPlan<'a>>,
		&'a Bump,
		&Catalog,
		&mut Transaction<'_>,
	) -> Result<BumpVec<'a, LogicalPlan<'a>>, ValueError>,
{
	f
}

#[derive(Debug, Clone)]
pub struct Compiled {
	pub instructions: Arc<[Instruction]>,
	pub is_output: bool,
	pub fingerprint: StatementFingerprint,
	pub normalized_rql: String,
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
	last_catalog_change: AtomicU64,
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
	pub fn new(catalog: Catalog, routines: Routines) -> Self {
		Self(Arc::new(CompilerInner {
			catalog,
			routines,
			cache: SyncLru::new(CompileCapacity::DEFAULT.entries()),
			last_catalog_change: AtomicU64::new(0),
			hits: AtomicU64::new(0),
			misses: AtomicU64::new(0),
		}))
	}

	fn cached(&self, tx: &Transaction<'_>, fingerprint: &CompilationFingerprint) -> Option<Arc<Vec<Compiled>>> {
		let last = self.0.last_catalog_change.load(Ordering::SeqCst);
		let found = if tx.has_pending_catalog_changes() || tx.version().0 < last {
			None
		} else {
			self.0.cache.get(fingerprint).filter(|entry| entry.stamp.0 >= last).map(|entry| entry.plans)
		};
		if found.is_some() {
			self.0.hits.fetch_add(1, Ordering::Relaxed);
		} else {
			self.0.misses.fetch_add(1, Ordering::Relaxed);
		}
		found
	}

	fn remember(&self, tx: &Transaction<'_>, fingerprint: CompilationFingerprint, plans: &Arc<Vec<Compiled>>) {
		if tx.has_pending_catalog_changes() {
			return;
		}
		if tx.version().0 < self.0.last_catalog_change.load(Ordering::SeqCst) {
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

	pub fn compile(&self, tx: &mut Transaction<'_>, query: &str) -> Result<CompilationResult, ValueError> {
		let fingerprint = CompilationFingerprint::from(xxh3_128(query.as_bytes()));
		if let Some(cached) = self.cached(&*tx, &fingerprint) {
			return Ok(CompilationResult::Ready(cached));
		}

		let bump = Bump::new();
		let statements = parse_str(&bump, query)?;
		let has_ddl = statements.iter().any(|s| s.contains_ddl());
		if needs_incremental_compile(&statements, has_ddl) {
			return Ok(CompilationResult::Incremental(IncrementalCompilation {
				query: query.to_string(),
				total_statements: statements.len(),
				current: 0,
			}));
		}

		let plans = self.batch_compile_statements(&bump, tx, statements)?;
		let arc_plans = Arc::new(plans);
		if !has_ddl && query.len() <= CompileCapacity::MAX_CACHED_QUERY_BYTES {
			self.remember(&*tx, fingerprint, &arc_plans);
		}
		Ok(CompilationResult::Ready(arc_plans))
	}

	#[inline]
	fn batch_compile_statements<'b>(
		&self,
		bump: &'b Bump,
		tx: &mut Transaction<'_>,
		statements: Vec<AstStatement<'b>>,
	) -> Result<Vec<Compiled>, ValueError> {
		let mut plans = Vec::new();
		for statement in statements {
			let is_output = statement.is_output;
			let fingerprint = fingerprint_statement(&statement);
			let normalized_rql = normalize_statement(&statement);
			if let Some(mut physical) = plan(bump, &self.0.catalog, tx, statement)? {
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
		Ok(plans)
	}

	pub fn compile_next(
		&self,
		tx: &mut Transaction<'_>,
		state: &mut IncrementalCompilation,
	) -> Result<Option<Compiled>, ValueError> {
		if state.current >= state.total_statements {
			return Ok(None);
		}

		let bump = Bump::new();
		let statements = parse_str(&bump, &state.query)?;
		let idx = state.current;
		state.current += 1;

		let statement = statements.into_iter().nth(idx).unwrap();
		let is_output = statement.is_output;
		let fingerprint = fingerprint_statement(&statement);
		let normalized_rql = normalize_statement(&statement);
		if let Some(mut physical) = plan(&bump, &self.0.catalog, tx, statement)? {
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
			self.compile_next(tx, state)
		}
	}

	pub fn compile_with_policy<F>(
		&self,
		tx: &mut Transaction<'_>,
		query: &str,
		policy: F,
	) -> Result<CompilationResult, ValueError>
	where
		F: for<'a> Fn(
			BumpVec<'a, LogicalPlan<'a>>,
			&'a Bump,
			&Catalog,
			&mut Transaction<'_>,
		) -> Result<BumpVec<'a, LogicalPlan<'a>>, ValueError>,
	{
		let cacheable = tx.identity().is_privileged();
		let fingerprint = CompilationFingerprint::from(xxh3_128(query.as_bytes()));
		if cacheable && let Some(cached) = self.cached(&*tx, &fingerprint) {
			return Ok(CompilationResult::Ready(cached));
		}

		let bump = Bump::new();
		let statements = parse_str(&bump, query)?;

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
			let fingerprint = fingerprint_statement(&statement);
			let normalized_rql = normalize_statement(&statement);
			if let Some(mut physical) = plan_with_policy(&bump, &self.0.catalog, tx, statement, &policy)? {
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
		if cacheable && !has_ddl && query.len() <= CompileCapacity::MAX_CACHED_QUERY_BYTES {
			self.remember(&*tx, fingerprint, &plans);
		}
		Ok(CompilationResult::Ready(plans))
	}

	pub fn compile_query_plan_with_policy<'b, F>(
		&self,
		bump: &'b Bump,
		tx: &mut Transaction<'_>,
		statement: AstStatement<'b>,
		policy: F,
	) -> Result<Option<(QueryPlan, Vec<SystemColumn>)>, ValueError>
	where
		F: for<'a> Fn(
			BumpVec<'a, LogicalPlan<'a>>,
			&'a Bump,
			&Catalog,
			&mut Transaction<'_>,
		) -> Result<BumpVec<'a, LogicalPlan<'a>>, ValueError>,
	{
		let Some(mut physical) = plan_with_policy(bump, &self.0.catalog, tx, statement, &policy)? else {
			return Ok(None);
		};
		optimize_physical(&mut physical);
		check_flow_system_columns(&mut physical)?;
		let named_system_columns = named_system_columns(&mut physical)?;
		let plan = materialize_query_plan_with(physical, |_| ephemeral_subscription::single_query_required())?;
		Ok(Some((plan, named_system_columns)))
	}

	pub fn compile_next_with_policy<F>(
		&self,
		tx: &mut Transaction<'_>,
		state: &mut IncrementalCompilation,
		policy: &F,
	) -> Result<Option<Compiled>, ValueError>
	where
		F: for<'a> Fn(
			BumpVec<'a, LogicalPlan<'a>>,
			&'a Bump,
			&Catalog,
			&mut Transaction<'_>,
		) -> Result<BumpVec<'a, LogicalPlan<'a>>, ValueError>,
	{
		if state.current >= state.total_statements {
			return Ok(None);
		}

		let bump = Bump::new();
		let statements = parse_str(&bump, &state.query)?;
		let idx = state.current;
		state.current += 1;

		let statement = statements.into_iter().nth(idx).unwrap();
		let is_output = statement.is_output;
		let fingerprint = fingerprint_statement(&statement);
		let normalized_rql = normalize_statement(&statement);
		if let Some(mut physical) = plan_with_policy(&bump, &self.0.catalog, tx, statement, policy)? {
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
			self.compile_next_with_policy(tx, state, policy)
		}
	}

	pub fn remote_target(&self, tx: &mut Transaction<'_>, query: &str) -> Result<Option<Namespace>, ValueError> {
		let bump = Bump::new();
		for statement in parse_str(&bump, query)? {
			if let Some(namespace) = find_remote_target(&bump, &self.0.catalog, tx, statement)? {
				return Ok(Some(namespace));
			}
		}
		Ok(None)
	}

	pub fn record_catalog_change(&self, version: CommitVersion) {
		self.0.last_catalog_change.fetch_max(version.0, Ordering::SeqCst);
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
