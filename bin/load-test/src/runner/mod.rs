// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use rand::rngs::StdRng;
use reifydb_testing::scenario::{
	query::{NamedQuery, OperationKind},
	scenario::{Scenario, Statement},
};

use crate::client::Operation;

pub struct Runner {
	scenario: Scenario,
	query: usize,
	sequence: Arc<AtomicU64>,
	scale: u64,
}

impl Runner {
	pub fn new(scenario: Scenario, query: usize, scale: u64) -> Self {
		Self {
			scenario,
			query,
			sequence: Arc::new(AtomicU64::new(0)),
			scale,
		}
	}

	pub fn description(&self) -> String {
		format!("{} / {} ({})", self.scenario.name, self.query().name, self.scenario.description)
	}

	pub fn query(&self) -> &NamedQuery {
		&self.scenario.queries[self.query]
	}

	pub fn setup_operations(&self) -> Vec<Operation> {
		self.scenario.setup_statements(self.scale).into_iter().map(to_operation).collect()
	}

	pub fn teardown_operations(&self) -> Vec<Operation> {
		self.scenario.teardown_statements().into_iter().map(to_operation).collect()
	}

	pub fn next_operation(&self, rng: &mut StdRng) -> Operation {
		let query = self.query();
		let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
		let rql = query.rql.render(rng, self.scale, sequence);

		match query.kind {
			OperationKind::Query => Operation::Query(rql),
			OperationKind::Command => Operation::Command(rql),
			OperationKind::Admin => Operation::Admin(rql),
		}
	}
}

fn to_operation(statement: Statement) -> Operation {
	match statement.kind {
		OperationKind::Query => Operation::Query(statement.rql),
		OperationKind::Command => Operation::Command(statement.rql),
		OperationKind::Admin => Operation::Admin(statement.rql),
	}
}

pub fn select_query(scenario: &Scenario, requested: Option<&str>) -> Result<usize, String> {
	match requested {
		Some(name) => scenario.queries.iter().position(|query| query.name == name).ok_or_else(|| {
			format!(
				"scenario '{}' has no query '{}'; available: {}",
				scenario.name,
				name,
				scenario.queries.iter().map(|query| query.name).collect::<Vec<_>>().join(", ")
			)
		}),
		None if scenario.queries.len() == 1 => Ok(0),
		None => Err(format!(
			"scenario '{}' defines several queries, so --query is required; available: {}",
			scenario.name,
			scenario.queries.iter().map(|query| query.name).collect::<Vec<_>>().join(", ")
		)),
	}
}

#[cfg(test)]
mod tests;
