// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use crate::scenario::{
	dataset::{Dataset, INSERT_BATCH_DEFAULT},
	error::TestingScenarioError,
	profile::{Profile, Scale},
	query::{NamedQuery, OperationKind},
	render::insert_statements,
};

pub struct Scenario {
	pub name: &'static str,
	pub description: &'static str,
	pub dataset: Dataset,
	pub queries: Vec<NamedQuery>,
	pub profiles: Vec<Profile>,
	pub teardown: Vec<String>,
}

pub struct Statement {
	pub rql: String,
	pub kind: OperationKind,
}

impl Scenario {
	pub fn query(&self, name: &str) -> Option<&NamedQuery> {
		self.queries.iter().find(|query| query.name == name)
	}

	pub fn profile(&self, name: &str) -> Option<&Profile> {
		self.profiles.iter().find(|profile| profile.name == name)
	}

	pub fn setup_statements(&self, scale: u64) -> Vec<Statement> {
		let mut statements: Vec<Statement> = self
			.dataset
			.ddl()
			.iter()
			.map(|rql| Statement {
				rql: rql.clone(),
				kind: OperationKind::Admin,
			})
			.collect();

		match &self.dataset {
			Dataset::Manual(dataset) => {
				statements.extend(dataset.rows.iter().map(|rql| Statement {
					rql: rql.clone(),
					kind: OperationKind::Command,
				}));
			}
			Dataset::Generated(dataset) => {
				for seed in &dataset.seeds {
					statements.extend(insert_statements(
						seed.table,
						seed.columns,
						seed.rows(scale),
						INSERT_BATCH_DEFAULT,
					)
					.into_iter()
					.map(|rql| Statement {
						rql,
						kind: OperationKind::Command,
					}));
				}
			}
		}

		statements
	}

	pub fn teardown_statements(&self) -> Vec<Statement> {
		self.teardown
			.iter()
			.map(|rql| Statement {
				rql: rql.clone(),
				kind: OperationKind::Admin,
			})
			.collect()
	}

	pub fn validate(&self) -> Result<(), TestingScenarioError> {
		if self.queries.is_empty() {
			return Err(TestingScenarioError::NoQueries {
				scenario: self.name.to_string(),
			});
		}

		if self.profiles.is_empty() {
			return Err(TestingScenarioError::NoProfiles {
				scenario: self.name.to_string(),
			});
		}

		let mut seen_queries = HashSet::new();
		for query in &self.queries {
			if !seen_queries.insert(query.name) {
				return Err(TestingScenarioError::DuplicateQuery {
					scenario: self.name.to_string(),
					query: query.name.to_string(),
				});
			}
		}

		let mut seen_profiles = HashSet::new();
		for profile in &self.profiles {
			if !seen_profiles.insert(profile.name.as_str()) {
				return Err(TestingScenarioError::DuplicateProfile {
					scenario: self.name.to_string(),
					profile: profile.name.clone(),
				});
			}

			match (self.dataset.is_manual(), profile.scale) {
				(true, Scale::Rows(_)) => {
					return Err(TestingScenarioError::ScaledProfileOnManualDataset {
						scenario: self.name.to_string(),
						profile: profile.name.clone(),
					});
				}
				(false, Scale::Fixed) => {
					return Err(TestingScenarioError::FixedProfileOnGeneratedDataset {
						scenario: self.name.to_string(),
						profile: profile.name.clone(),
					});
				}
				_ => {}
			}
		}

		Ok(())
	}
}

#[cfg(test)]
mod tests;
