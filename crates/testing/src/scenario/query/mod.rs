// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rand::rngs::StdRng;

pub type ParameterizedQuery = fn(rng: &mut StdRng, scale: u64) -> String;
pub type SequentialQuery = fn(sequence: u64) -> String;

pub struct NamedQuery {
	pub name: &'static str,
	pub kind: OperationKind,
	pub rql: QueryTemplate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationKind {
	Query,
	Command,
	Admin,
}

pub enum QueryTemplate {
	Fixed(String),
	Parameterized(ParameterizedQuery),
	Sequential(SequentialQuery),
}

impl QueryTemplate {
	pub fn render(&self, rng: &mut StdRng, scale: u64, sequence: u64) -> String {
		match self {
			QueryTemplate::Fixed(rql) => rql.clone(),
			QueryTemplate::Parameterized(build) => build(rng, scale),
			QueryTemplate::Sequential(build) => build(sequence),
		}
	}

	pub fn is_deterministic(&self) -> bool {
		!matches!(self, QueryTemplate::Parameterized(_))
	}
}

impl NamedQuery {
	pub fn query(name: &'static str, rql: QueryTemplate) -> Self {
		Self {
			name,
			kind: OperationKind::Query,
			rql,
		}
	}

	pub fn command(name: &'static str, rql: QueryTemplate) -> Self {
		Self {
			name,
			kind: OperationKind::Command,
			rql,
		}
	}

	pub fn admin(name: &'static str, rql: QueryTemplate) -> Self {
		Self {
			name,
			kind: OperationKind::Admin,
			rql,
		}
	}
}

#[cfg(test)]
mod tests;
