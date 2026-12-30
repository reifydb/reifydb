// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{event::EventBus, interface::WithEventBus};

use crate::multi::transaction::MultiTransactionInner;

impl WithEventBus for MultiTransactionInner {
	fn event_bus(&self) -> &EventBus {
		&self.event_bus
	}
}
