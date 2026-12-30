// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	interface::catalog::object::ObjectId, key::event_time_watermark::EventTimeWatermarkKey,
	lifecycle::event_time::EventTimeReader,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{
	change::{
		RowChange, TransactionalCatalogChanges,
		entry::{Change, OperationType},
	},
	interceptor::transaction::{PostCommitContext, PostCommitInterceptor},
	watermark::{
		HydrateRule,
		map::{Watermark, WatermarkMap},
		store::{hydrate, sweep},
	},
};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

#[derive(Clone, Default)]
pub struct EventTimeWatermarks {
	map: WatermarkMap<DateTime>,
}

impl EventTimeWatermarks {
	pub fn advance(&self, object: ObjectId, newest: DateTime) {
		self.map.advance(object, newest);
	}

	pub fn remove(&self, object: ObjectId) {
		self.map.remove(object);
	}

	pub fn get(&self, object: ObjectId) -> Option<DateTime> {
		self.map.get(object).map(|watermark| match watermark {
			Watermark::Provisional(time) | Watermark::Settled(time) => time,
		})
	}

	pub fn hydrate(&self, engine: &StandardEngine) -> Result<(), ValueError> {
		let entries = hydrate::<EventTimeWatermarkKey, DateTime>(
			&system_context(engine),
			&engine.single().read_store(),
		)?;
		self.map.hydrate(entries, HydrateRule::Floor);
		Ok(())
	}

	pub fn persist(&self, engine: &StandardEngine) -> Result<(), ValueError> {
		sweep::<EventTimeWatermarkKey, DateTime>(&system_context(engine), engine.single(), &self.map)
	}
}

fn system_context(engine: &StandardEngine) -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(engine.runtime_context().clone()))
}

impl EventTimeReader for EventTimeWatermarks {
	fn watermark(&self, object: ObjectId) -> Option<DateTime> {
		self.get(object)
	}
}

pub struct EventTimeHook {
	watermarks: EventTimeWatermarks,
}

impl EventTimeHook {
	pub fn new(watermarks: EventTimeWatermarks) -> Self {
		Self {
			watermarks,
		}
	}
}

impl PostCommitInterceptor for EventTimeHook {
	fn intercept(&self, ctx: &mut PostCommitContext) -> Result<(), ValueError> {
		for change in &ctx.row_changes {
			if let RowChange::EventTime(advance) = change {
				self.watermarks.advance(advance.object, advance.newest);
			}
		}
		for object in dropped_objects(&ctx.changes) {
			self.watermarks.remove(object);
		}
		Ok(())
	}
}

fn dropped_objects(changes: &TransactionalCatalogChanges) -> Vec<ObjectId> {
	let tables = changes.table.iter().filter_map(|change| deleted(change).map(|table| ObjectId::Table(table.id)));
	let series =
		changes.series.iter().filter_map(|change| deleted(change).map(|series| ObjectId::Series(series.id)));
	let ringbuffers = changes
		.ringbuffer
		.iter()
		.filter_map(|change| deleted(change).map(|ringbuffer| ObjectId::RingBuffer(ringbuffer.id)));
	tables.chain(series).chain(ringbuffers).collect()
}

fn deleted<T>(change: &Change<T>) -> Option<&T> {
	match change.op {
		OperationType::Delete => change.pre.as_ref(),
		_ => None,
	}
}
