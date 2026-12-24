// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod collect;

use collect::{Collectors, collect_memory, collect_mvcc, collect_operators};
use reifydb_model::{interface::catalog::id::object::NamespaceId, metrics::sample::MetricsSample};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Domain {
	Memory,
	Mvcc,
	Operators,
}

impl Domain {
	pub const ALL: [Domain; 3] = [Domain::Memory, Domain::Mvcc, Domain::Operators];

	pub fn namespace(&self) -> NamespaceId {
		match self {
			Domain::Memory => NamespaceId::SYSTEM_METRIC_RUNTIME_MEMORY,
			Domain::Mvcc => NamespaceId::SYSTEM_METRIC_RUNTIME_MVCC,
			Domain::Operators => NamespaceId::SYSTEM_METRIC_RUNTIME_OPERATOR,
		}
	}

	pub fn local_name(&self) -> &'static str {
		match self {
			Domain::Memory => "memory",
			Domain::Mvcc => "mvcc",
			Domain::Operators => "operators",
		}
	}

	pub fn collect(&self, c: &Collectors) -> Vec<MetricsSample> {
		match self {
			Domain::Memory => collect_memory(c),
			Domain::Mvcc => collect_mvcc(c),
			Domain::Operators => collect_operators(c),
		}
	}
}

#[derive(Clone)]
pub struct SampleReader {
	collectors: Collectors,
}

impl SampleReader {
	pub fn new(collectors: Collectors) -> Self {
		Self {
			collectors,
		}
	}

	pub fn samples_for(&self, domain: Domain) -> Vec<MetricsSample> {
		domain.collect(&self.collectors)
	}
}
