// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use rayon::{ThreadPool, ThreadPoolBuilder};

use crate::pool::WORKER_STACK_BYTES;

pub struct ComputePool {
	pool: Option<Arc<ThreadPool>>,
}

impl ComputePool {
	pub(crate) fn without_threads() -> Self {
		Self {
			pool: None,
		}
	}

	pub(crate) fn new(threads: usize, name_prefix: &'static str) -> Self {
		Self {
			pool: Some(Arc::new(
				ThreadPoolBuilder::new()
					.num_threads(threads)
					.thread_name(move |i| format!("{name_prefix}-{i}"))
					.stack_size(WORKER_STACK_BYTES)
					.build()
					.unwrap_or_else(|_| panic!("failed to build {name_prefix} thread pool")),
			)),
		}
	}

	pub fn install<OP, R>(&self, op: OP) -> R
	where
		OP: FnOnce() -> R + Send,
		R: Send,
	{
		match &self.pool {
			Some(pool) => pool.install(op),
			None => op(),
		}
	}

	pub fn thread_count(&self) -> usize {
		match &self.pool {
			Some(pool) => pool.current_num_threads(),
			None => 1,
		}
	}
}
