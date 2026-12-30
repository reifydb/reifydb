// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use reifydb_codec::row::layout::RowLayout;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::vm::volcano::query::{Next, QueryContext, QueryNode, WaitId};

thread_local! {
	static EVERY: Cell<Option<usize>> = const { Cell::new(None) };
	static PAUSES: Cell<u64> = const { Cell::new(0) };
}

#[cfg(feature = "column")]
thread_local! {
	static READS: Cell<bool> = const { Cell::new(false) };
	static HELD: Cell<bool> = const { Cell::new(false) };
}

pub(crate) struct PauseGuard;

impl Drop for PauseGuard {
	fn drop(&mut self) {
		EVERY.set(None);
	}
}

pub(crate) fn pause_every(rows: usize) -> PauseGuard {
	EVERY.set(Some(rows.max(1)));
	PAUSES.set(0);
	PauseGuard
}

#[cfg(feature = "column")]
pub(crate) struct ReadPauseGuard;

#[cfg(feature = "column")]
impl Drop for ReadPauseGuard {
	fn drop(&mut self) {
		READS.set(false);
		HELD.set(false);
	}
}

#[cfg(feature = "column")]
pub(crate) fn pause_reads() -> ReadPauseGuard {
	READS.set(true);
	HELD.set(false);
	PAUSES.set(0);
	ReadPauseGuard
}

#[cfg(feature = "column")]
pub(crate) fn read_pause() -> Option<WaitId> {
	if !READS.get() || HELD.replace(false) {
		return None;
	}
	HELD.set(true);
	let wait = PAUSES.get() + 1;
	PAUSES.set(wait);
	Some(WaitId(wait))
}

pub(crate) fn pauses() -> u64 {
	PAUSES.get()
}

pub(crate) fn pausing(node: Box<dyn QueryNode>) -> Box<dyn QueryNode> {
	match EVERY.get() {
		None => node,
		Some(every) => Box::new(PausingNode {
			inner: node,
			every,
			pulled: 0,
			paused: false,
		}),
	}
}

struct PausingNode {
	inner: Box<dyn QueryNode>,
	every: usize,
	pulled: usize,
	paused: bool,
}

impl QueryNode for PausingNode {
	fn layout(&self) -> &RowLayout {
		self.inner.layout()
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if !self.paused && self.pulled.is_multiple_of(self.every) {
			self.paused = true;
			let wait = PAUSES.get() + 1;
			PAUSES.set(wait);
			return Ok(Next::Pending(WaitId(wait)));
		}
		self.paused = false;
		let next = self.inner.next(rx, ctx)?;
		if let Next::Row(_) = &next {
			self.pulled += 1;
		}
		Ok(next)
	}

	fn describe(&self) -> (&'static str, String) {
		self.inner.describe()
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		self.inner.children()
	}
}
