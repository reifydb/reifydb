// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rand::{SeedableRng, rngs::StdRng};
use reifydb_testing::scenario::registry::by_name;

use crate::{
	client::Operation,
	runner::{Runner, select_query},
};

#[test]
fn setup_routes_ddl_to_admin_and_rows_to_command() {
	// DDL on the command path is rejected outright by the engine, so this routing is the
	// difference between a seeded table and a run against nothing.
	let scenario = by_name("read").unwrap();
	let runner = Runner::new(scenario, 0, 10);
	let operations = runner.setup_operations();

	assert!(matches!(operations[0], Operation::Admin(_)));
	assert!(matches!(operations[1], Operation::Admin(_)));
	assert!(matches!(operations[2], Operation::Command(_)));
}

#[test]
fn teardown_is_admin_because_dropping_a_namespace_is_ddl() {
	let scenario = by_name("read").unwrap();
	let runner = Runner::new(scenario, 0, 10);

	let operations = runner.teardown_operations();
	assert_eq!(operations.len(), 1);
	assert!(matches!(operations[0], Operation::Admin(_)));
}

#[test]
fn sequence_advances_across_calls_so_concurrent_writers_do_not_collide() {
	// Every worker shares one Runner; a per-worker counter would hand the same primary key
	// to several connections at once.
	let scenario = by_name("write").unwrap();
	let runner = Runner::new(scenario, 0, 0);
	let mut rng = StdRng::seed_from_u64(1);

	let first = runner.next_operation(&mut rng);
	let second = runner.next_operation(&mut rng);

	assert!(first.rql().contains("id: 0"), "{}", first.rql());
	assert!(second.rql().contains("id: 1"), "{}", second.rql());
}

#[test]
fn write_operations_travel_on_the_command_path() {
	let scenario = by_name("write").unwrap();
	let runner = Runner::new(scenario, 0, 0);
	let mut rng = StdRng::seed_from_u64(1);

	assert!(matches!(runner.next_operation(&mut rng), Operation::Command(_)));
}

#[test]
fn a_single_query_scenario_needs_no_explicit_selection() {
	// `read` is used rather than `scan` because it genuinely defines one query; pointing this
	// at a scenario that later grows a second query silently turns it into an ambiguity test.
	let scenario = by_name("read").unwrap();
	assert_eq!(select_query(&scenario, None), Ok(0));
}

#[test]
fn a_multi_query_scenario_rejects_an_absent_selection() {
	// Defaulting to the first query would silently benchmark range_scan when the caller meant
	// full_scan, so the ambiguity has to surface as an error naming every candidate.
	let scenario = by_name("scan").unwrap();
	let error = select_query(&scenario, None).unwrap_err();

	assert!(error.contains("--query is required"), "{}", error);
	assert!(error.contains("range_scan"), "{}", error);
	assert!(error.contains("full_scan"), "{}", error);
}

#[test]
fn an_unknown_query_name_is_rejected_with_the_available_names() {
	let scenario = by_name("scan").unwrap();
	let error = select_query(&scenario, Some("nope")).unwrap_err();

	assert!(error.contains("has no query 'nope'"), "{}", error);
	assert!(error.contains("range_scan"), "{}", error);
}
