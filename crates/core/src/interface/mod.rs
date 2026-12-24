// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::event::EventBus;

pub mod auth;
pub mod commit;
pub mod operator;
pub mod store;

pub trait WithEventBus {
	fn event_bus(&self) -> &EventBus;
}
