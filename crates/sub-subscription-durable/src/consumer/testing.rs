// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::value::uuid::Uuid7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumerPoint {
	ConnectionRemoved(Uuid7),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Continue {
	Yes,
	Crash,
}

pub trait ConsumerHooks: Send + Sync {
	fn on_point(&self, _point: ConsumerPoint) -> Continue {
		Continue::Yes
	}
}

pub struct NoFaults;

impl ConsumerHooks for NoFaults {}

#[derive(Clone)]
pub struct InstalledConsumerHooks(pub Arc<dyn ConsumerHooks>);
