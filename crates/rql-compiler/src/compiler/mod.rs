// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod cache;
mod collapse;
pub mod compile_capacity;

pub(crate) mod control;
pub(crate) mod expression;
pub(crate) mod instantiate;
pub(crate) mod instruction;
pub(crate) mod leaf;
pub(crate) mod materialize;
pub mod position;
pub(crate) mod scripting;
mod visit;

use std::{
	fmt,
	fmt::Debug,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use compile_capacity::CompileCapacity;
use reifydb_catalog::catalog::Catalog;
use reifydb_core::event::catalog::CatalogStamp;
use reifydb_model::{
	error::diagnostic::ephemeral_subscription,
	fingerprint::StatementFingerprint,
	interface::catalog::namespace::Namespace,
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_plan::{
	instruction::{Addr, Instruction},
	query::QueryPlan,
};
use reifydb_rql_syntax::{
	ast::{ast::AstStatement, parse, parse_lifted, parse_tokens},
	token::{
		masked::{MaskedLex, lex_masked},
		token::{TokenKind, Tokens},
		tokenize,
	},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, util::hash::xxh3_128, value::system_columns::SystemColumn};

use crate::{
	compiler::{
		cache::{CachedPlan, ExactKey, ExactPlan, PlanCache, PlanClass, ShapeGuard, ShapeKey, plan_bytes},
		instantiate::{Copy, collapse, instantiate, structural_literals, template_values},
		instruction::compile_instructions,
		materialize::materialize_query_plan_with,
		position::{Rebase, ShapeSpans, by_chunk},
		visit::is_shareable,
	},
	fingerprint::statement::fingerprint_of,
	optimize::optimize_physical,
	plan::{
		logical::{LogicalPlan, PlanTarget, compile::find_remote_target},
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
	pub rebase: Option<Arc<Rebase>>,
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

enum Found {
	Units(Result<Vec<Compiled>, ValueError>),
	OtherPath,
	Missing,
}

struct CompilerInner {
	catalog: Catalog,
	routines: Routines,
	plans: PlanCache,
	stamp: CatalogStamp,
	hits: AtomicU64,
	misses: AtomicU64,
}

impl Debug for CompilerInner {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("CompilerInner").field("catalog", &self.catalog).field("plans", &self.plans).finish()
	}
}

impl Compiler {
	pub fn new(catalog: Catalog, routines: Routines, stamp: CatalogStamp) -> Self {
		Self(Arc::new(CompilerInner {
			catalog,
			routines,
			plans: PlanCache::new(CompileCapacity::DEFAULT.entries(), CompileCapacity::BYTES),
			stamp,
			hits: AtomicU64::new(0),
			misses: AtomicU64::new(0),
		}))
	}

	fn count(&self, is_hit: bool) {
		let counter = if is_hit {
			&self.0.hits
		} else {
			&self.0.misses
		};
		counter.fetch_add(1, Ordering::Relaxed);
	}

	fn may_read(&self, tx: &Transaction<'_>) -> bool {
		self.0.stamp.may_read(tx.version(), tx.has_pending_catalog_changes())
	}

	fn may_store(&self, tx: &Transaction<'_>) -> bool {
		self.0.stamp.may_store(tx.version(), tx.has_pending_catalog_changes())
	}

	fn find(&self, class: PlanClass, lex: &MaskedLex, index: usize) -> Found {
		let chunk = &lex.chunks[index];
		let Some(cached) = self.0.plans.fresh(&self.0.stamp, class, chunk) else {
			return Found::Missing;
		};
		let mut units = match instantiate(&cached, &lex.tokens, chunk) {
			Ok(Copy::Units(units)) => units,
			Ok(Copy::OtherPath) => return Found::OtherPath,
			Err(error) => return Found::Units(Err(error)),
		};
		let rebase = Arc::new(Rebase {
			cached: Arc::clone(&cached.spans),
			source: Arc::clone(&cached.source),
			current: Arc::clone(lex.tokens.source()),
			chunk: index,
		});
		for unit in &mut units {
			unit.rebase = Some(Arc::clone(&rebase));
		}
		Found::Units(Ok(units))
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
		let class = PlanClass::of(tx.identity());
		let lex = lex_masked(Arc::from(query))?;
		let may_read = self.may_read(tx);
		let found: Vec<Found> = (0..lex.chunks.len())
			.map(|index| {
				if may_read {
					self.find(class, &lex, index)
				} else {
					Found::Missing
				}
			})
			.collect();
		for entry in &found {
			self.count(matches!(entry, Found::Units(_)));
		}

		let all_found = !found.is_empty() && found.iter().all(|entry| matches!(entry, Found::Units(_)));
		let can_share = may_read
			&& lex.chunks
				.iter()
				.all(|chunk| chunk.template_literals() <= CompileCapacity::TEMPLATE_LITERALS_MAX);
		let mut statements = Vec::new();
		if !all_found {
			let parsed = if can_share {
				by_chunk(&lex, parse_lifted(lex.tokens.clone(), &lex.chunks)?)
			} else {
				None
			};
			match parsed {
				Some(parsed) => statements = parsed,
				None => {
					let plain = parse_tokens(lex.tokens.clone())?;
					return self.compile_text(tx, query, &lex.tokens, plain, &policy);
				}
			}
		}

		let mut statements = statements.into_iter();
		let mut units = Vec::new();
		for (index, entry) in found.into_iter().enumerate() {
			let statements = statements.next().unwrap_or_default();
			let compiled = match entry {
				Found::Units(compiled) => compiled?,
				Found::OtherPath => self.compile_chunk(tx, None, &lex, index, statements, &policy)?,
				Found::Missing => {
					self.compile_chunk(tx, Some(class), &lex, index, statements, &policy)?
				}
			};
			units.extend(compiled);
		}
		Ok(CompilationResult::Ready(Arc::new(units)))
	}

	fn compile_chunk<F>(
		&self,
		tx: &mut Transaction<'_>,
		store_as: Option<PlanClass>,
		lex: &MaskedLex,
		index: usize,
		statements: Vec<AstStatement>,
		policy: &F,
	) -> Result<Vec<Compiled>, ValueError>
	where
		F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
	{
		let chunk = &lex.chunks[index];
		let values = template_values(chunk);
		let mut units = self.compile_statements(tx, &lex.tokens, statements, &values, policy)?;
		let store = match store_as {
			Some(class)
				if self.may_store(tx) && units.iter().all(|unit| is_shareable(&unit.instructions)) =>
			{
				let guard = ShapeGuard {
					structural: structural_literals(&mut units, chunk)?.into(),
				};
				Some((class, guard))
			}
			_ => None,
		};
		let Some(collapsed) = collapse(units, chunk) else {
			let plain = by_chunk(lex, parse_tokens(lex.tokens.clone())?)
				.expect("a text that was split by its literals must split without them")
				.swap_remove(index);
			return self.compile_statements(tx, &lex.tokens, plain, &no_values(), policy);
		};
		let cached = CachedPlan {
			stamp: tx.version(),
			source: Arc::clone(lex.tokens.source()),
			spans: Arc::new(ShapeSpans::of(&lex.tokens, chunk)),
			units: collapsed,
		};
		let Copy::Units(copied) = instantiate(&cached, &lex.tokens, chunk)? else {
			panic!("a plan must take its own access path when it is copied for its own query");
		};
		if let Some((class, guard)) = store {
			let shape = ShapeKey {
				masked: chunk.key,
				class,
			};
			self.0.plans.plans.put(guard.key(shape, chunk), Arc::new(cached));
			self.0.plans.guards.put(shape, guard);
		}
		Ok(copied)
	}

	fn compile_statements<F>(
		&self,
		tx: &mut Transaction<'_>,
		tokens: &Tokens<TokenKind>,
		statements: Vec<AstStatement>,
		values: &Arc<[Fragment]>,
		policy: &F,
	) -> Result<Vec<Compiled>, ValueError>
	where
		F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
	{
		let mut units = Vec::with_capacity(statements.len());
		for statement in statements {
			units.extend(self.compile_statement(tx, tokens, statement, values, policy)?);
		}
		Ok(units)
	}

	fn compile_statement<F>(
		&self,
		tx: &mut Transaction<'_>,
		tokens: &Tokens<TokenKind>,
		statement: AstStatement,
		values: &Arc<[Fragment]>,
		policy: &F,
	) -> Result<Option<Compiled>, ValueError>
	where
		F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
	{
		tx.refuse_if_stopped()?;
		let is_output = statement.is_output;
		let (fingerprint, normalized_rql) = fingerprint_of(tokens, &statement);
		let Some(mut physical) = plan(&self.0.catalog, tx, statement, PlanTarget::OneShot, values, policy)?
		else {
			return Ok(None);
		};
		optimize_physical(&mut physical);
		let named_system_columns = named_system_columns(&mut physical)?;
		Ok(Some(Compiled {
			instructions: compile_instructions(physical, &self.0.routines)?,
			is_output,
			fingerprint,
			normalized_rql,
			named_system_columns,
			rebase: None,
		}))
	}

	fn compile_text<F>(
		&self,
		tx: &mut Transaction<'_>,
		query: &str,
		tokens: &Tokens<TokenKind>,
		statements: Vec<AstStatement>,
		policy: &F,
	) -> Result<CompilationResult, ValueError>
	where
		F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
	{
		let total_statements = statements.len();
		if total_statements > 1 && statements.iter().any(|statement| statement.contains_ddl()) {
			return Ok(CompilationResult::Incremental(IncrementalCompilation {
				query: query.to_string(),
				total_statements,
				current: 0,
			}));
		}
		let units = self.compile_statements(tx, tokens, statements, &no_values(), policy)?;
		Ok(CompilationResult::Ready(Arc::new(units)))
	}

	pub fn compile_exact<F>(
		&self,
		tx: &mut Transaction<'_>,
		body: &str,
		policy: F,
	) -> Result<CompilationResult, ValueError>
	where
		F: Fn(Vec<LogicalPlan>, &Catalog, &mut Transaction<'_>) -> Result<Vec<LogicalPlan>, ValueError>,
	{
		let key = ExactKey {
			text: xxh3_128(body.as_bytes()),
			class: PlanClass::of(tx.identity()),
		};
		let found = if self.may_read(tx) {
			self.0.plans.exact.get(&key).filter(|entry| self.0.stamp.is_fresh(entry.stamp))
		} else {
			None
		};
		self.count(found.is_some());
		if let Some(entry) = found {
			return Ok(CompilationResult::Ready(entry.units));
		}
		let tokens = tokenize(Arc::from(body))?;
		let statements = parse_tokens(tokens.clone())?;
		let has_ddl = statements.iter().any(|statement| statement.contains_ddl());
		let result = self.compile_text(tx, body, &tokens, statements, &policy)?;
		if let CompilationResult::Ready(units) = &result
			&& !has_ddl && self.may_store(tx)
		{
			self.0.plans.exact.put(
				key,
				ExactPlan {
					stamp: tx.version(),
					units: Arc::clone(units),
					bytes: plan_bytes(body, tokens.as_slice().len()),
				},
			);
		}
		Ok(result)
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
		let Some(mut physical) = plan(&self.0.catalog, tx, statement, PlanTarget::Flow, &no_values(), &policy)?
		else {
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
		match self.compile_statement(tx, &tokens, statement, &no_values(), policy)? {
			Some(compiled) => Ok(Some(compiled)),
			None => self.compile_next(tx, state, policy),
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
		self.0.plans.clear();
	}
}

impl MetricsCollector for Compiler {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		out.push(MetricsSample::counter("plan_cache", "hits", self.0.hits.load(Ordering::Relaxed)));
		out.push(MetricsSample::counter("plan_cache", "misses", self.0.misses.load(Ordering::Relaxed)));
	}
}

fn no_values() -> Arc<[Fragment]> {
	Arc::from([])
}

struct LoopContext {
	continue_addr: Addr,

	break_patches: Vec<usize>,

	outer_scope_depth: usize,
}

struct InstructionCompiler {
	routines: Routines,
	instructions: Vec<Instruction>,
	loop_stack: Vec<LoopContext>,
	scope_depth: usize,
}

#[cfg(test)]
mod tests;
