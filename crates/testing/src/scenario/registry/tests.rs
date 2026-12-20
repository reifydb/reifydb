// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use crate::scenario::{
	profile::Scale,
	query::{OperationKind, QueryTemplate},
	registry::{all, by_name, names},
};

#[test]
fn every_registered_scenario_validates() {
	for scenario in all() {
		assert_eq!(scenario.validate(), Ok(()), "scenario '{}' failed validation", scenario.name);
	}
}

#[test]
fn the_migrated_workloads_are_all_present() {
	let mut registered = names();
	registered.sort();
	assert_eq!(registered, vec!["join", "key", "ping", "project", "read", "scan", "write"]);
}

#[test]
fn scenario_names_are_unique() {
	let registered = names();
	let unique: HashSet<&str> = registered.iter().copied().collect();
	assert_eq!(unique.len(), registered.len());
}

#[test]
fn lookup_by_name_finds_registered_scenarios_only() {
	assert!(by_name("scan").is_some());
	assert!(by_name("nope").is_none());
}

#[test]
fn generated_scenarios_seed_rows_at_every_declared_scale() {
	for scenario in all() {
		if scenario.dataset.is_manual() {
			continue;
		}

		for profile in &scenario.profiles {
			let rows = profile.scale.rows();
			assert!(
				scenario.dataset.row_count(rows) >= rows,
				"scenario '{}' profile '{}' seeds fewer rows than its scale",
				scenario.name,
				profile.name
			);
		}
	}
}

#[test]
fn manual_scenarios_pair_with_fixed_profiles_and_generated_ones_with_scaled() {
	for scenario in all() {
		for profile in &scenario.profiles {
			let fixed = matches!(profile.scale, Scale::Fixed);
			assert_eq!(
				fixed,
				scenario.dataset.is_manual(),
				"scenario '{}' profile '{}' pairs the wrong scale with its dataset",
				scenario.name,
				profile.name
			);
		}
	}
}

#[test]
fn write_paths_are_tagged_as_commands() {
	for scenario in all() {
		for query in &scenario.queries {
			if let QueryTemplate::Sequential(_) = query.rql {
				assert_eq!(
					query.kind,
					OperationKind::Command,
					"scenario '{}' query '{}' inserts through the query path",
					scenario.name,
					query.name
				);
			}
		}
	}
}
