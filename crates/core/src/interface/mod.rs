// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::event::EventBus;

pub mod auth;
pub mod catalog;
pub mod change;
pub mod commit;
pub mod consolidate;
pub mod ephemeral_subscription;
pub mod evaluate;
pub mod flow;
pub mod identifier;
pub mod lifecycle;
pub mod metrics;
pub mod operator;
pub mod resolved;
pub mod store;
pub mod store_trigger;
pub mod version;

pub trait WithEventBus {
	fn event_bus(&self) -> &EventBus;
}
