// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::Ordering;

use reifydb_model::interface::catalog::flow::OperatorId;
use reifydb_store_api::operator::types::DropMarker;

use crate::flush::FlushCoordinator;

impl FlushCoordinator {
	pub(crate) fn record_drop(&self, marker: DropMarker) {
		let mut global = self.global.lock();
		global.drops.push(marker);
		self.publish_drops(&global);
	}

	pub(crate) fn dropped(&self, operator: OperatorId) -> bool {
		if !self.drops_outstanding.load(Ordering::Acquire) {
			return false;
		}
		self.global.lock().any_drop(operator)
	}
}
