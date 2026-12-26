// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::VecDeque, sync::Arc};

use crate::{pool::actor_pool::Runnable, sync::mutex::Mutex};

pub(crate) struct ManualQueue {
	items: Mutex<VecDeque<Arc<dyn Runnable>>>,
}

impl ManualQueue {
	pub(crate) fn new() -> Self {
		Self {
			items: Mutex::new(VecDeque::new()),
		}
	}

	pub(crate) fn push(&self, item: Arc<dyn Runnable>) {
		self.items.lock().push_back(item);
	}

	pub(crate) fn pop(&self) -> Option<Arc<dyn Runnable>> {
		self.items.lock().pop_front()
	}

	pub(crate) fn close(&self) {
		while let Some(item) = self.pop() {
			item.abandon();
		}
	}
}
