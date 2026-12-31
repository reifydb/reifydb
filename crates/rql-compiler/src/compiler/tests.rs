// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, atomic::Ordering};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_catalog_impl::testing_catalog;
use reifydb_core::event::catalog::CatalogStamp;
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_expression::{Expression, compound::ListItems};
use reifydb_rql_plan::{
	compile::{PolicyHook, RqlCompiler},
	instruction::Instruction,
	logical::{LogicalPlan, ScanPolicy},
	nodes::inline::InlineRows,
	query::QueryPlan,
};
use reifydb_rql_syntax::{print::printer::print, token::masked::lex_masked};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::{Transaction, query::QueryTransaction};
use reifydb_value::error::ValueError;

use super::{
	CompilationResult, Compiler,
	cache::{CachedPlan, PlanClass, ShapeKey},
	visit::{Folding, PlanVisitor, visit_instructions},
};

#[test]
fn an_entry_stamped_before_the_last_catalog_change_is_not_served() {
	let t = TestEngine::new();
	t.admin("create namespace plan_cache_stamp");
	let body = "map { x: 1 }";
	for exact in [false, true] {
		// Both caches check the stamp on their own; without either check a changed table keeps its old plan.
		let stamp = CatalogStamp::new();
		let compiler = Compiler::new(testing_catalog(), Routines::empty(), stamp.clone());
		let compile = || {
			let mut q = t.inner().begin_query(TestEngine::identity()).unwrap();
			let mut tx = Transaction::Query(&mut q);
			let compiled = if exact {
				compiler.compile_exact(&mut tx, body, &|plans, _, _, _| Ok(plans))
			} else {
				compiler.compile(&mut tx, body, &|plans, _, _, _| Ok(plans))
			};
			assert!(matches!(compiled.unwrap(), CompilationResult::Ready(_)));
			let hits = compiler.0.hits.load(Ordering::Relaxed);
			(tx.version(), hits, compiler.0.misses.load(Ordering::Relaxed))
		};

		let (old, hits, misses) = compile();
		assert_eq!((hits, misses), (0, 1));
		stamp.record(old);
		assert_eq!(compile(), (old, 1, 1), "an entry stamped at the last change must be served");

		t.admin(&format!("create namespace plan_cache_stamp_{exact}"));
		let new = t.inner().begin_query(TestEngine::identity()).unwrap().version();
		assert!(new > old, "a newer snapshot must exist for the entry to be older than the change");
		stamp.record(new);
		assert_eq!(compile(), (new, 1, 2), "an entry stamped before the last change must not be served");
	}
}

#[test]
fn an_older_reader_never_gets_a_newer_plan_when_the_change_is_not_yet_recorded() {
	let t = TestEngine::new();
	t.admin("create namespace test");
	let body = "from test::later";
	for exact in [false, true] {
		// A reader paused during a change passed the first check, so only the plan version protects it.
		let compiler = Compiler::new(t.inner().catalog(), Routines::empty(), CatalogStamp::new());
		let compile = |q: &mut QueryTransaction| {
			let mut tx = Transaction::Query(q);
			let hook: &PolicyHook<'_> = &|plans, _, _, _| Ok(plans.into_iter().map(privileged).collect());
			if exact {
				compiler.compile_exact(&mut tx, body, hook)
			} else {
				compiler.compile(&mut tx, body, hook)
			}
		};
		let begin = || t.inner().begin_query(TestEngine::identity()).unwrap();

		let mut older = begin();
		t.admin("create table test::later { v: int32 }");
		assert!(compile(&mut begin()).is_ok(), "exact {exact}: the newer reader must see the table");
		assert!(compile(&mut older).is_err(), "exact {exact}: the table does not exist for the older reader");
		t.admin("drop table test::later");
	}
}

fn stored(setup: &[&str], rql: &str) -> Arc<CachedPlan> {
	let t = TestEngine::new();
	for statement in setup {
		t.admin(statement);
	}
	let compiler = Compiler::new(t.inner().catalog(), Routines::empty(), CatalogStamp::new());
	let mut q = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut tx = Transaction::Query(&mut q);
	compiler.compile(&mut tx, rql, &|plans, _, _, _| Ok(plans.into_iter().map(privileged).collect())).unwrap();
	let lex = lex_masked(Arc::from(rql)).unwrap();
	let shape = ShapeKey {
		masked: lex.chunks[0].key,
		class: PlanClass::Privileged,
	};
	let guard = compiler.0.plans.guards.get(&shape).expect("the shape must have a guard");
	compiler.0.plans.plans.get(&guard.key(shape, &lex.chunks[0])).expect("the plan must be stored")
}

fn privileged(plan: LogicalPlan) -> LogicalPlan {
	match plan {
		LogicalPlan::SourceScan(mut scan) => {
			scan.policy = ScanPolicy::Privileged;
			LogicalPlan::SourceScan(scan)
		}
		other => other,
	}
}

fn queries(plan: &CachedPlan) -> Vec<QueryPlan> {
	plan.units
		.iter()
		.flat_map(|unit| unit.compiled.instructions.iter())
		.filter_map(|instruction| match instruction {
			Instruction::Query(plan) => Some(plan.clone()),
			Instruction::InsertTable(node) => Some((*node.input).clone()),
			_ => None,
		})
		.collect()
}

#[test]
fn an_insert_of_many_rows_is_stored_as_one_row() {
	// Per-row objects in the cache would let a few big loads fill the memory without any wrong result.
	let rows: Vec<String> = (0..10_000).map(|v| format!("{{ v: {v} }}")).collect();
	let rql = format!("insert test::t [{}]", rows.join(", "));
	let plan = stored(&["create namespace test", "create table test::t { v: int32 }"], &rql);
	let plans = queries(&plan);
	let [QueryPlan::InlineData(node)] = plans.as_slice() else {
		panic!("the insert must hold one inline input, got {} plans", plans.len());
	};
	let InlineRows::Template {
		row,
		..
	} = &node.rows
	else {
		panic!("the rows must be stored as a template");
	};
	assert_eq!(row.len(), 1);
}

#[test]
fn a_list_of_many_items_is_stored_as_one_item() {
	// Per-item objects in the cache would let long lists fill the memory without any wrong result.
	let items: Vec<String> = (0..10_000).map(|v| v.to_string()).collect();
	let rql = format!("from test::t filter {{ v in [{}] }}", items.join(", "));
	let plan = stored(&["create namespace test", "create table test::t { v: int32 }"], &rql);
	let mut runs = 0;
	for query in queries(&plan) {
		let conditions = match query {
			QueryPlan::Filter(node) => node.conditions,
			QueryPlan::PendingAccess(node) => node.conditions,
			_ => continue,
		};
		for condition in &conditions {
			condition.visit(|expression| {
				if let Expression::List(list) = expression {
					assert!(
						matches!(list.expressions, ListItems::Run { .. }),
						"the items must be stored as a run"
					);
					runs += 1;
				}
			});
		}
	}
	assert_eq!(runs, 1, "the stored filter must hold the list");
}

#[test]
fn a_remote_step_with_a_shared_literal_is_still_pushed() {
	// A step kept local returns the right rows but fetches the whole remote table on every run.
	let setup = ["create remote namespace far with { grpc: 'localhost:1' }"];
	let plan = stored(&setup, "from far::t filter { v > 10 }");
	let plans = queries(&plan);
	let [QueryPlan::RemoteScan(node)] = plans.as_slice() else {
		panic!("the whole query must be one remote scan, got {plans:?}");
	};
	assert_eq!(node.query.nodes.len(), 2, "the remote tree must hold the source and the filter");
	assert!(node.lifted.is_empty(), "the cached node must not keep the first query's values");
	assert!(print(&node.query).is_err(), "a stored tree must never print without the current values");
}

#[test]
fn a_hit_serves_the_plan_of_a_compile_without_the_cache() {
	// A lifted key planned like a variable returns the right rows but adds a fallback or reads the whole table.
	let t = TestEngine::new();
	for statement in [
		"create namespace test",
		"create table test::t { v: int32 }",
		"create table test::parts { g: int32, v: int32 } with { partition: { by: { g } } }",
		"create series test::ticks { ts: int64, v: int64 } with { key: ts }",
	] {
		t.admin(statement);
	}
	let mut q = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut tx = Transaction::Query(&mut q);
	let mut plans_of = |compiler: &Compiler, rql: &str, exact: bool| {
		let policy = |plans: Vec<LogicalPlan>, _: &dyn RqlCompiler, _: &Catalog, _: &mut Transaction<'_>| {
			Ok(plans.into_iter().map(privileged).collect())
		};
		let compiled = if exact {
			compiler.compile_exact(&mut tx, rql, &policy)
		} else {
			compiler.compile(&mut tx, rql, &policy)
		};
		let CompilationResult::Ready(units) = compiled.unwrap() else {
			panic!("`{rql}` must compile at once");
		};
		let plans: Vec<QueryPlan> = units
			.iter()
			.flat_map(|unit| unit.instructions.iter())
			.filter_map(|instruction| match instruction {
				Instruction::Query(plan) => Some(plan.clone()),
				_ => None,
			})
			.collect();
		assert_eq!(plans.len(), 1, "`{rql}` must be one query");
		plans
	};
	for (first, second) in [
		("from test::t filter { #rownum == 1 }", "from test::t filter { #rownum == 3 }"),
		("from test::t filter { #rownum in [1] }", "from test::t filter { #rownum in [3, 2] }"),
		("from test::t filter { #rownum between 1 and 2 }", "from test::t filter { #rownum between 2 and 3 }"),
		("from test::t filter { v > 1 }", "from test::t filter { v > 3 }"),
		("from test::t map { v: v } filter { v > 1 + 2 }", "from test::t map { v: v } filter { v > 3 + 4 }"),
		("from test::t map { x: 1 + 2 }", "from test::t map { x: 3 + 4 }"),
		("from test::parts filter { g == 1 }", "from test::parts filter { g == 3 }"),
		("from test::ticks filter { ts > 100 }", "from test::ticks filter { ts > 200 }"),
	] {
		// A miss runs the same copy step as a hit, so only the exact compile can show a mistake in it.
		let compiler = Compiler::new(t.inner().catalog(), Routines::empty(), CatalogStamp::new());
		plans_of(&compiler, first, false);
		let hit = plans_of(&compiler, second, false);
		assert_eq!(compiler.0.hits.load(Ordering::Relaxed), 1, "`{second}` must be a hit");
		assert_eq!(hit, plans_of(&compiler, second, true), "`{second}` must be served its own plan");
	}
}

struct ToNone;

impl PlanVisitor for ToNone {
	fn expression(&mut self, _: &mut Expression, _: Folding) {}

	fn source(&mut self, _: &mut QueryPlan) -> Result<(), ValueError> {
		Ok(())
	}

	fn literal_push(&mut self, instruction: &mut Instruction) -> Result<(), ValueError> {
		*instruction = Instruction::PushNone;
		Ok(())
	}
}

fn one_literal() -> Arc<[Instruction]> {
	Arc::from([Instruction::PushLifted {
		index: 0,
		negated: false,
	}])
}

#[test]
fn a_walk_changes_an_unshared_plan_in_place() {
	// A copy here clones every row of a big insert on each miss without any wrong result.
	let mut plan = one_literal();
	let place = plan.as_ptr();
	visit_instructions(&mut plan, &mut ToNone).unwrap();
	assert!(matches!(*plan, [Instruction::PushNone]), "the walk must change the plan");
	assert_eq!(plan.as_ptr(), place, "a plan nobody else holds must not be copied");
}

#[test]
fn a_walk_never_changes_a_shared_plan() {
	// Without a copy the first hit would write its values into the stored plan for every later query.
	let stored = one_literal();
	let mut copy = Arc::clone(&stored);
	visit_instructions(&mut copy, &mut ToNone).unwrap();
	assert!(matches!(*copy, [Instruction::PushNone]), "the walk must change the copy");
	assert!(
		matches!(
			*stored,
			[Instruction::PushLifted {
				index: 0,
				negated: false
			}]
		),
		"the stored plan must stay"
	);
}
