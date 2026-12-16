// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::LazyLock,
	thread::{self, ThreadId},
};

use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::error::{Diagnostic, ValueError};
use vortex_buffer::ByteBuffer;

pub(crate) const POOL_READ_FAILED: &str = "TEST_POOL_READ_001";

type Read = thread::Result<Result<ByteBuffer, ValueError>>;

static READERS: LazyLock<Mutex<Vec<(ThreadId, ThreadId)>>> = LazyLock::new(|| Mutex::new(Vec::new()));
static FAILING: LazyLock<Mutex<Vec<ThreadId>>> = LazyLock::new(|| Mutex::new(Vec::new()));

pub(crate) fn pool_read(poller: ThreadId, read: Read) -> Read {
	// Keyed by the polling thread so tests running in parallel never see each other's reads.
	READERS.lock().push((poller, thread::current().id()));
	if !FAILING.lock().contains(&poller) {
		return read;
	}
	Ok(Err(ValueError(Box::new(Diagnostic {
		code: POOL_READ_FAILED.to_string(),
		message: "the pool lost the chunk".to_string(),
		..Default::default()
	}))))
}

pub(crate) fn readers() -> Vec<ThreadId> {
	let poller = thread::current().id();
	READERS.lock().iter().filter(|(by, _)| *by == poller).map(|(_, reader)| *reader).collect()
}

pub(crate) struct FailGuard(ThreadId);

impl Drop for FailGuard {
	fn drop(&mut self) {
		FAILING.lock().retain(|poller| *poller != self.0);
	}
}

pub(crate) fn fail_pool_reads() -> FailGuard {
	let poller = thread::current().id();
	FAILING.lock().push(poller);
	FailGuard(poller)
}
