// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_wal::lsn::Lsn;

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
}

pub struct NoFaults;

impl FlushHooks for NoFaults {}
