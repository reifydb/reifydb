// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod analyzer;
pub(crate) mod report;

use std::time::Duration;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::internal_error;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_transaction_api::{
	counting::{Counters, CountersSnapshot},
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, blob::Blob, system_columns::SystemColumn},
};

use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

#[derive(Clone, Debug, Default)]
pub struct NodeStats {
	pub(crate) rows_out: u64,
	pub(crate) calls: u64,
	pub(crate) total: CountersSnapshot,
	pub(crate) total_time: Duration,
	pub(crate) compile: CountersSnapshot,
	pub(crate) partitions: Option<u64>,
	pub(crate) spans: Option<u64>,
}

pub(crate) struct Analyzed {
	inner: Box<dyn QueryNode>,
	stats: NodeStats,
	counters: Counters,
	partition_slot: Option<usize>,
	last_partition: Option<Blob>,
}

impl Analyzed {
	pub(crate) fn new(inner: Box<dyn QueryNode>, recorder: &Recorder, scan: bool) -> Self {
		let partition_slot = if scan {
			partition_column(inner.layout())
		} else {
			None
		};
		let pending = recorder.take_pending();
		let stats = NodeStats {
			compile: pending.compile.unwrap_or_default(),
			partitions: partition_slot.map(|_| 0),
			spans: pending.spans,
			..NodeStats::default()
		};
		Self {
			inner,
			stats,
			counters: recorder.counters.clone(),
			partition_slot,
			last_partition: None,
		}
	}

	fn track_partition(&mut self, row: &Row) {
		let Some(slot) = self.partition_slot else {
			return;
		};
		let Value::Blob(partition) = row.value(self.inner.layout().columns()[slot].slot) else {
			return;
		};
		if self.last_partition.as_ref() != Some(&partition) {
			self.last_partition = Some(partition);
			if let Some(partitions) = self.stats.partitions.as_mut() {
				*partitions += 1;
			}
		}
	}
}

fn partition_column(layout: &RowLayout) -> Option<usize> {
	layout.columns()
		.iter()
		.position(|column| SystemColumn::from_name(&column.name) == Some(SystemColumn::Partitions))
}

impl QueryNode for Analyzed {
	fn layout(&self) -> &RowLayout {
		self.inner.layout()
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		let before = self.counters.snapshot();
		let start = ctx.services.runtime_context.clock.instant();
		let next = self.inner.next(rx, ctx)?;
		self.stats.total_time += start.elapsed();
		self.stats.total = self.stats.total + (self.counters.snapshot() - before);
		self.stats.calls += 1;
		if let Next::Row(row) = &next {
			self.stats.rows_out += 1;
			self.track_partition(row);
		}
		Ok(next)
	}

	fn describe(&self) -> (&'static str, String) {
		self.inner.describe()
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		self.inner.children()
	}

	fn analyzed(&self) -> Option<&NodeStats> {
		Some(&self.stats)
	}
}

#[derive(Default)]
struct Pending {
	compile: Option<CountersSnapshot>,
	spans: Option<u64>,
}

pub(crate) struct Recorder {
	counters: Counters,
	pending: Mutex<Pending>,
}

impl Recorder {
	pub(crate) fn new(counters: Counters) -> Self {
		Self {
			counters,
			pending: Mutex::new(Pending::default()),
		}
	}

	pub(crate) fn snapshot(&self) -> CountersSnapshot {
		self.counters.snapshot()
	}

	pub(crate) fn book_compile(&self, delta: CountersSnapshot) {
		let mut pending = self.pending.lock();
		let booked = pending.compile.unwrap_or_default();
		pending.compile = Some(booked + delta);
	}

	pub(crate) fn book_span(&self) {
		self.pending.lock().spans = Some(1);
	}

	fn take_pending(&self) -> Pending {
		let mut pending = self.pending.lock();
		Pending {
			compile: pending.compile.take(),
			spans: pending.spans.take(),
		}
	}

	pub(crate) fn finish(&self) -> Result<(), ValueError> {
		let pending = self.pending.lock();
		if pending.compile.is_some() || pending.spans.is_some() {
			return Err(internal_error!(
				"compile-time reads were booked but no node was built to carry them"
			));
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
