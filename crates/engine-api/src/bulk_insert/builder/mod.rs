// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_runtime::context::clock::Instant;
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use super::BulkInsertResult;
use crate::{
	bulk_insert::storage::{
		ringbuffer::{PendingRingBufferInsert, RingBufferInsertBuilder},
		series::{PendingSeriesInsert, SeriesInsertBuilder},
		table::{PendingTableInsert, TableInsertBuilder},
	},
	engine::StandardEngine,
};

#[derive(Debug, Clone, Default)]
pub struct BulkInsertBatch {
	pub tables: Vec<PendingTableInsert>,
	pub ringbuffers: Vec<PendingRingBufferInsert>,
	pub series: Vec<PendingSeriesInsert>,
	pub markers: Vec<Arc<[Instant]>>,
}

impl BulkInsertBatch {
	#[inline]
	pub fn total_rows(&self) -> usize {
		self.tables.iter().map(|p| p.row_count()).sum::<usize>()
			+ self.ringbuffers.iter().map(|p| p.row_count()).sum::<usize>()
			+ self.series.iter().map(|p| p.row_count()).sum::<usize>()
	}
}

pub struct BulkInsertBuilder<'e> {
	engine: &'e StandardEngine,
	identity: IdentityId,
	batch: BulkInsertBatch,
}

impl<'e> BulkInsertBuilder<'e> {
	pub(crate) fn new(engine: &'e StandardEngine, identity: IdentityId) -> Self {
		Self {
			engine,
			identity,
			batch: BulkInsertBatch::default(),
		}
	}

	pub fn table<'a>(&'a mut self, qualified_name: &str) -> TableInsertBuilder<'a, 'e> {
		let (namespace, table) = parse_qualified_name(qualified_name);
		TableInsertBuilder::new(self, namespace, table)
	}

	pub fn ringbuffer<'a>(&'a mut self, qualified_name: &str) -> RingBufferInsertBuilder<'a, 'e> {
		let (namespace, ringbuffer) = parse_qualified_name(qualified_name);
		RingBufferInsertBuilder::new(self, namespace, ringbuffer)
	}

	pub fn series<'a>(&'a mut self, qualified_name: &str) -> SeriesInsertBuilder<'a, 'e> {
		let (namespace, series) = parse_qualified_name(qualified_name);
		SeriesInsertBuilder::new(self, namespace, series)
	}

	pub fn marker(&mut self, t0s: Arc<[Instant]>) -> &mut Self {
		self.batch.markers.push(t0s);
		self
	}

	pub(crate) fn add_table_insert(&mut self, pending: PendingTableInsert) {
		if pending.encoded.is_empty()
			&& let Some(same) = self.batch.tables.iter_mut().find(|other| {
				other.encoded.is_empty()
					&& other.table == pending.table && other.namespace == pending.namespace
			}) {
			same.rows.extend(pending.rows);
			return;
		}
		self.batch.tables.push(pending);
	}

	pub(crate) fn add_ringbuffer_insert(&mut self, pending: PendingRingBufferInsert) {
		self.batch.ringbuffers.push(pending);
	}

	pub(crate) fn add_series_insert(&mut self, pending: PendingSeriesInsert) {
		self.batch.series.push(pending);
	}

	pub fn execute(self) -> Result<BulkInsertResult, ValueError> {
		self.engine.runtime().bulk_insert(self.engine, self.identity, &self.batch)
	}
}

fn parse_qualified_name(qualified_name: &str) -> (String, String) {
	if let Some((ns, name)) = qualified_name.rsplit_once("::") {
		(ns.to_string(), name.to_string())
	} else {
		("default".to_string(), qualified_name.to_string())
	}
}

#[cfg(test)]
mod tests;
