// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	mem,
	sync::{Arc, atomic::Ordering},
};

use reifydb_value::reifydb_assertions;
use reifydb_wal::lsn::Lsn;
use tracing::instrument;

use crate::{
	buffer::{Rows, WriteBuffer},
	error::StoreOperatorError,
	flush::{FlushCoordinator, OperatorBufferMetrics, taken::Taken},
	persistent::Apply,
	types::FlushBatch,
};

impl FlushCoordinator {
	#[instrument(name = "store::operator::flush::pending", level = "trace", skip_all)]
	pub(crate) fn pending(&self, buffer: &WriteBuffer) -> bool {
		let staged = {
			let global = self.global.lock();
			!global.checkpoints.is_empty() || !global.drops.is_empty() || !global.forgotten.is_empty()
		};
		staged || buffer.dirty().1 > 0 || self.operator_queues.pending()
	}

	#[instrument(name = "store::operator::flush::all", level = "debug", skip_all)]
	pub(crate) fn flush_all(&self, buffer: &WriteBuffer) {
		let _flusher = self.flusher.lock();
		let mut flushed = false;
		while self.flush_pass(buffer) {
			flushed = true;
		}
		if !flushed {
			self.advance_idle(buffer);
		}
	}

	#[instrument(name = "store::operator::flush::once", level = "debug", skip_all)]
	pub(crate) fn flush_once(&self, buffer: &WriteBuffer) {
		let _flusher = self.flusher.lock();
		if !self.flush_pass(buffer) {
			self.advance_idle(buffer);
		}
	}

	pub(crate) fn note_tick(&self) {
		self.metrics.lock().tick_wakes += 1;
	}

	pub(crate) fn metrics(&self, buffer: &WriteBuffer) -> OperatorBufferMetrics {
		let mut metrics = *self.metrics.lock();
		metrics.backlog = buffer.bytes();
		metrics
	}

	fn flush_pass(&self, buffer: &WriteBuffer) -> bool {
		let taken = {
			let _staging = self.flush_guard();
			self.take(buffer)
		};
		let Some(mut taken) = taken else {
			return false;
		};
		taken.collect();
		self.probe.on_freeze();
		self.persist(&taken.batch)
			.expect("operator state flush must persist; a dropped batch loses buffered rows");
		self.filters.record_persisted(&taken.batch.writes);
		self.point_cache.record_persisted(&taken.batch);
		let released = {
			let _staging = self.flush_guard();
			self.settle(buffer, &taken)
		};
		drop(released);
		self.probe.on_settled();
		true
	}

	fn marker_through(&self) -> Option<Lsn> {
		let applied = *self.applied.lock();
		let lowest_live = self.live_heads.lock().values().min().copied();
		match lowest_live {
			Some(head) => applied.min(head),
			None => applied,
		}
	}

	fn advance_idle(&self, buffer: &WriteBuffer) {
		let Some(checkpoint) = self.checkpoint() else {
			return;
		};
		let head = checkpoint.durable_head().unwrap_or_else(|err| {
			panic!("operator idle flush could not read the commit log durable head: {err}")
		});
		{
			let _staging = self.flush_guard();
			if self.in_flight.load(Ordering::SeqCst) != 0
				|| self.pending(buffer) || self.global.lock().flushing
			{
				return;
			}
		}
		let Some(head) = head else {
			return;
		};
		if self.last_saved.lock().is_some_and(|last| head <= last) {
			return;
		}
		let marker = FlushBatch {
			through: Some(head),
			..FlushBatch::default()
		};
		self.persist(&marker).expect("operator idle flush must persist its saved lsn marker");
		let mut applied = self.applied.lock();
		*applied = (*applied).max(Some(head));
	}

	#[instrument(name = "store::operator::flush::take", level = "debug", skip_all)]
	fn take(&self, buffer: &WriteBuffer) -> Option<Taken> {
		let frozen = buffer.freeze();
		let operator_queues = self.operator_queues.freeze();
		let mut global = self.global.lock();
		if frozen.maps.is_empty()
			&& operator_queues.is_empty()
			&& global.checkpoints.is_empty()
			&& global.drops.is_empty()
			&& global.forgotten.is_empty()
		{
			return None;
		}
		let through = match self.checkpoint().is_some() {
			true => self.marker_through(),
			false => None,
		};
		let checkpoints = mem::take(&mut global.checkpoints);
		let drops = mem::take(&mut global.drops);
		global.in_flight_checkpoints = checkpoints.clone();
		global.in_flight_drops = drops.clone();
		self.publish_drops(&global);
		global.flushing = true;
		Some(Taken {
			batch: FlushBatch {
				writes: Vec::new(),
				checkpoints,
				drops,
				forgotten: mem::take(&mut global.forgotten).into_iter().collect(),
				operator_queues: Vec::new(),
				bytes: frozen.bytes,
				through,
			},
			frozen,
			queues: operator_queues,
		})
	}

	#[instrument(name = "store::operator::flush::persist", level = "debug", skip_all)]
	fn persist(&self, batch: &FlushBatch) -> Result<(), StoreOperatorError> {
		#[cfg(test)]
		{
			let interlock = self.persist_interlock.lock().take();
			if let Some(interlock) = interlock {
				interlock();
			}
		}
		let durable = match batch.through {
			Some(through) => Some(through),
			None if !batch.writes.is_empty() && self.checkpoint().is_some() => *self.applied.lock(),
			None => None,
		};
		if let Some(through) = durable {
			self.checkpoint()
				.expect(
					"a flush batch carries a saved lsn only when a commit log checkpoint is attached",
				)
				.make_durable(through)
				.unwrap_or_else(|err| {
					panic!(
						"operator flush could not make the commit log durable through lsn {}: {err}",
						through.as_u64()
					)
				});
		}
		Apply::apply(&self.sinks.persistent, batch)?;
		self.probe.on_apply(batch.through);
		if let Some(through) = batch.through {
			self.checkpoint()
				.expect(
					"a flush batch carries a saved lsn only when a commit log checkpoint is attached",
				)
				.saved_through(through)
				.unwrap_or_else(|err| {
					panic!(
						"operator flush saved through lsn {} but could not move its commit log floor: {err}",
						through.as_u64()
					)
				});
			*self.last_saved.lock() = Some(through);
			self.probe.on_saved(through);
		}
		Ok(())
	}

	#[instrument(name = "store::operator::flush::settle", level = "debug", skip_all)]
	fn settle(&self, buffer: &WriteBuffer, taken: &Taken) -> Vec<Arc<Rows>> {
		{
			let mut global = self.global.lock();
			global.in_flight_drops.clear();
			self.publish_drops(&global);
		}
		let released = buffer.settle(&taken.frozen.operators());
		self.probe.on_released();
		{
			let mut global = self.global.lock();
			for flow in taken.batch.checkpoints.keys() {
				global.first_unflushed.remove(flow);
			}
			global.in_flight_checkpoints.clear();
		}
		self.operator_queues.settle();
		self.triggered.store(false, Ordering::Release);
		{
			let mut metrics = self.metrics.lock();
			metrics.slices += 1;
			metrics.persisted += taken.batch.writes.len() as u64;
			metrics.released = metrics.released.saturating_add(taken.batch.bytes);
		}
		reifydb_assertions! {
			let counted = buffer.dirty();
			let walked = buffer.walked_dirty();
			assert_eq!(
				counted, walked,
				"store::operator::buffer dirty counters drifted: the counters carry {:?}, the active maps walk to {:?}",
				counted, walked
			);
		}
		self.global.lock().flushing = false;
		released
	}
}
