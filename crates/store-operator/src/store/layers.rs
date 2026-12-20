// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::catalog::flow::OperatorId;
use reifydb_runtime::sync::rwlock::RwLockReadGuard;

use crate::{
	buffer::WriteBuffer,
	flush::FlushCoordinator,
	operator_queue::OperatorQueueStore,
	persistent::PersistentTier,
	types::{BufferedRange, BufferedState, Scan},
};

#[derive(Clone, Copy)]
pub(crate) struct StateLayers<'a> {
	pub(crate) buffer: &'a WriteBuffer,
	pub(crate) queues: &'a OperatorQueueStore,
	pub(crate) disk: Option<Disk<'a>>,
}

#[derive(Clone, Copy)]
pub(crate) struct Disk<'a> {
	pub(crate) persistent: &'a PersistentTier,
	pub(crate) flush: &'a FlushCoordinator,
}

impl<'a> StateLayers<'a> {
	fn dropped(&self, operator: OperatorId) -> bool {
		self.disk.is_some_and(|disk| disk.flush.dropped(operator))
	}

	pub(crate) fn lookup(&self, operator: OperatorId, keys: &[&EncodedKey]) -> Vec<BufferedState> {
		let mut states = self.buffer.lookup(operator, keys);
		if states.contains(&BufferedState::Absent) && self.dropped(operator) {
			for state in &mut states {
				if *state == BufferedState::Absent {
					*state = BufferedState::Dropped;
				}
			}
		}
		states
	}

	pub(crate) fn page(
		&self,
		operator: OperatorId,
		start: Bound<&EncodedKey>,
		end: Bound<&EncodedKey>,
		limit: usize,
		scan: Scan,
	) -> BufferedRange {
		BufferedRange {
			items: self.buffer.page(operator, start, end, limit, scan),
			dropped: self.dropped(operator),
		}
	}

	pub(crate) fn read_guard(&self) -> Option<RwLockReadGuard<'a, ()>> {
		self.disk.map(|disk| disk.flush.apply_guard())
	}

	pub(crate) fn settle_epoch(&self) -> u64 {
		self.disk.map_or(0, |disk| disk.flush.settle_epoch())
	}
}
