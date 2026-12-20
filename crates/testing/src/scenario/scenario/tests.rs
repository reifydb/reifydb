// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

use crate::scenario::{
	dataset::{Dataset, RowCount, TableSeed},
	error::TestingScenarioError,
	profile::{Profile, StopCondition},
	query::{NamedQuery, OperationKind, QueryTemplate},
	scenario::Scenario,
};

fn generated_dataset() -> Dataset {
	Dataset::generated(
		vec!["create table bench::users { id: int64, name: utf8 }".to_string()],
		vec![TableSeed {
			table: "bench::users",
			columns: &["id", "name"],
			count: RowCount::Scaled,
			row: |index, _| vec![Value::Int64(index as i64), Value::Utf8(format!("user_{}", index))],
		}],
	)
}

fn scenario(dataset: Dataset, profiles: Vec<Profile>) -> Scenario {
	Scenario {
		name: "test",
		description: "test",
		dataset,
		queries: vec![NamedQuery::query("lookup", QueryTemplate::Fixed("from bench::users".to_string()))],
		profiles,
		teardown: vec!["drop namespace bench".to_string()],
	}
}

#[test]
fn generated_setup_emits_ddl_then_batched_inserts() {
	let scenario = scenario(generated_dataset(), vec![Profile::scaled(1, 10_000, StopCondition::Iterations(1))]);
	let statements = scenario.setup_statements(2500);

	assert_eq!(statements[0].rql, "create table bench::users { id: int64, name: utf8 }");
	assert_eq!(statements[0].kind, OperationKind::Admin);
	assert_eq!(statements[1].kind, OperationKind::Command);

	assert_eq!(statements.len(), 4);
	assert!(statements[1].rql.starts_with("INSERT bench::users [{ id: 0, name: \"user_0\" }"));
}

#[test]
fn generated_setup_row_count_tracks_the_requested_scale() {
	let scenario = scenario(generated_dataset(), vec![Profile::scaled(1, 10_000, StopCondition::Iterations(1))]);

	assert_eq!(scenario.setup_statements(10_000).len(), 1 + 10);
	assert_eq!(scenario.setup_statements(1_000_000).len(), 1 + 1000);
}

#[test]
fn manual_setup_passes_hand_written_rows_through_verbatim() {
	let dataset = Dataset::manual(
		vec!["create table bench::t { id: int64 }".to_string()],
		vec!["INSERT bench::t [{ id: 1 }, { id: 2 }]".to_string()],
	);
	let scenario = scenario(dataset, vec![Profile::fixed(1, StopCondition::Iterations(1))]);
	let statements = scenario.setup_statements(0);

	assert_eq!(statements.len(), 2);
	assert_eq!(statements[1].rql, "INSERT bench::t [{ id: 1 }, { id: 2 }]");
}

#[test]
fn manual_dataset_rejects_a_scaled_profile() {
	let dataset = Dataset::manual(vec![], vec![]);
	let scenario = scenario(dataset, vec![Profile::scaled(1, 1_000_000, StopCondition::Iterations(1))]);

	assert_eq!(
		scenario.validate(),
		Err(TestingScenarioError::ScaledProfileOnManualDataset {
			scenario: "test".to_string(),
			profile: "t1_1m".to_string(),
		})
	);
}

#[test]
fn generated_dataset_rejects_a_fixed_profile() {
	let scenario = scenario(generated_dataset(), vec![Profile::fixed(1, StopCondition::Iterations(1))]);

	assert_eq!(
		scenario.validate(),
		Err(TestingScenarioError::FixedProfileOnGeneratedDataset {
			scenario: "test".to_string(),
			profile: "t1".to_string(),
		})
	);
}

#[test]
fn duplicate_profile_names_are_rejected() {
	let scenario = scenario(
		generated_dataset(),
		vec![
			Profile::scaled(1, 10_000, StopCondition::Iterations(1)),
			Profile::scaled(1, 10_000, StopCondition::Iterations(2)),
		],
	);

	assert_eq!(
		scenario.validate(),
		Err(TestingScenarioError::DuplicateProfile {
			scenario: "test".to_string(),
			profile: "t1_10k".to_string(),
		})
	);
}

#[test]
fn a_well_formed_scenario_validates() {
	let scenario = scenario(generated_dataset(), vec![Profile::scaled(1, 10_000, StopCondition::Iterations(1))]);
	assert_eq!(scenario.validate(), Ok(()));
	assert!(scenario.query("lookup").is_some());
	assert!(scenario.query("missing").is_none());
}
