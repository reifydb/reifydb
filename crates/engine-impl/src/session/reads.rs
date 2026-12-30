// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	future::Future,
	mem,
	panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
	pin::Pin,
	sync::Arc,
	task::{Context, Poll, Waker},
	thread,
};

use reifydb_model::error::diagnostic::internal::shutdown;
use reifydb_runtime::{context::spawner::TaskError, pool::Pools, sync::mutex::Mutex};
use reifydb_value::error::ValueError;
use vortex_buffer::ByteBuffer;

use crate::vm::volcano::query::{WaitId, io::IoRequest};
#[cfg(test)]
use crate::{vm::volcano::query::tests::pool::pool_read, vm::volcano::query::tests::pool::wait_held};

type Read = Result<ByteBuffer, ValueError>;

#[derive(Default)]
struct Arrived {
	reads: Vec<(WaitId, thread::Result<Read>)>,
	waker: Option<Waker>,
}

pub(crate) struct PoolReads {
	arrived: Arc<Mutex<Arrived>>,
	expected: usize,
}

impl PoolReads {
	pub(crate) fn spawn(pools: &Pools, requests: Vec<(WaitId, IoRequest)>) -> Self {
		let arrived = Arc::new(Mutex::new(Arrived::default()));
		let expected = requests.len();
		#[cfg(test)]
		let poller = thread::current().id();
		for (id, request) in requests {
			let pending = Arc::downgrade(&arrived);
			let spawned = pools.spawn_task(move || {
				#[cfg(test)]
				wait_held(poller);
				let Some(arrived) = pending.upgrade() else {
					return;
				};
				let read = catch_unwind(AssertUnwindSafe(|| request.read()));
				#[cfg(test)]
				let read = pool_read(poller, read);
				deliver(&arrived, id, read);
			});
			if let Err(TaskError::Shutdown) = spawned {
				deliver(&arrived, id, Ok(Err(ValueError(Box::new(shutdown("task pool"))))));
			}
		}
		Self {
			arrived,
			expected,
		}
	}
}

fn deliver(arrived: &Mutex<Arrived>, id: WaitId, read: thread::Result<Read>) {
	let waker = {
		let mut arrived = arrived.lock();
		arrived.reads.push((id, read));
		arrived.waker.take()
	};
	if let Some(waker) = waker {
		waker.wake();
	}
}

impl Future for PoolReads {
	type Output = Vec<(WaitId, Read)>;

	fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
		let mut arrived = self.arrived.lock();
		if arrived.reads.len() < self.expected {
			arrived.waker = Some(cx.waker().clone());
			return Poll::Pending;
		}
		let reads = mem::take(&mut arrived.reads);
		Poll::Ready(
			reads.into_iter()
				.map(|(id, read)| (id, read.unwrap_or_else(|panic| resume_unwind(panic))))
				.collect(),
		)
	}
}
