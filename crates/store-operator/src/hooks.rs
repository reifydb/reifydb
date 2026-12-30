// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use std::sync::Arc;

use reifydb_core::wal::lsn::Lsn;
use reifydb_model::interface::catalog::flow::OperatorId;

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
use crate::persistent::testing::PersistentHooks;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Continue {
	Yes,
	Crash,
}

pub trait FlushHooks: Send + Sync {
	fn on_freeze(&self) -> Continue {
		Continue::Yes
	}

	fn on_apply(&self, _through: Option<Lsn>) -> Continue {
		Continue::Yes
	}

	fn on_saved(&self, _through: Lsn) -> Continue {
		Continue::Yes
	}

	fn on_settled(&self) -> Continue {
		Continue::Yes
	}

	fn on_released(&self) -> Continue {
		Continue::Yes
	}

	fn on_queues_dropped(&self, _operator: OperatorId) -> Continue {
		Continue::Yes
	}
}

pub struct NoFaults;

impl FlushHooks for NoFaults {}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
#[derive(Clone)]
pub struct OperatorHooks {
	pub persistent: Arc<dyn PersistentHooks>,
	pub flush: Arc<dyn FlushHooks>,
}

#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
impl Default for OperatorHooks {
	fn default() -> Self {
		Self {
			persistent: Arc::new(NoFaults),
			flush: Arc::new(NoFaults),
		}
	}
}
