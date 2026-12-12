// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_profiler::{category::ProfilerCategory, record::AggregateRecord};
use reifydb_runtime::sync::rwlock::RwLock;

use super::accumulator::ProfilerAccumulator;

#[derive(Clone)]
pub struct ProfilerReader {
	log_window: Arc<RwLock<ProfilerAccumulator>>,
}

impl ProfilerReader {
	pub fn new(log_window: Arc<RwLock<ProfilerAccumulator>>) -> Self {
		Self {
			log_window,
		}
	}

	pub fn top_n(&self, category: ProfilerCategory, n: usize) -> Vec<AggregateRecord> {
		self.log_window.read().top_n(category, n)
	}

	pub fn take(&self) -> Vec<AggregateRecord> {
		self.log_window.write().drain().into_iter().map(|(_, record)| record).collect()
	}

	pub fn len(&self) -> usize {
		self.log_window.read().len()
	}

	pub fn is_empty(&self) -> bool {
		self.log_window.read().is_empty()
	}
}
