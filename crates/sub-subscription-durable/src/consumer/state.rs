// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	mem::take,
	sync::Arc,
};

use reifydb_core::interface::catalog::id::{buffer::QueueId, object::DurableSubscriptionId};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_subscription::delivery::{DurableConsumerId, DurableSubscriptionDelivery};
use reifydb_value::{
	error::Diagnostic,
	value::{
		datetime::DateTime, duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount,
		uuid::Uuid7,
	},
};
use tokio::sync::{Notify, watch};

#[derive(Debug, Clone)]
pub(crate) enum CloseCause {
	Cancelled,
	Disconnected,
	Closed(Diagnostic),
}

#[derive(Debug, Default)]
pub(crate) struct Flight {
	current: HashMap<String, DateTime>,
	unsettled: HashSet<String>,
	previous: HashSet<String>,
}

impl Flight {
	pub(crate) fn begin(&mut self, leases: impl IntoIterator<Item = (String, DateTime)>) {
		self.previous = take(&mut self.unsettled);
		self.current = leases.into_iter().collect();
		self.unsettled = self.current.keys().cloned().collect();
	}

	pub(crate) fn outside<'a>(&self, tokens: impl IntoIterator<Item = &'a String>) -> Option<&'a String> {
		tokens.into_iter().find(|token| !self.current.contains_key(*token) && !self.previous.contains(*token))
	}

	pub(crate) fn settle<'a>(&mut self, tokens: impl IntoIterator<Item = &'a String>) {
		for token in tokens {
			self.unsettled.remove(token);
			self.previous.remove(token);
		}
	}

	pub(crate) fn extend(&mut self, token: &str, deadline: DateTime) {
		if let Some(current) = self.current.get_mut(token) {
			*current = deadline;
		}
	}

	pub(crate) fn lease_end(&self) -> Option<DateTime> {
		self.unsettled.iter().filter_map(|token| self.current.get(token)).max().copied()
	}
}

pub(crate) struct ConsumerShared {
	pub(crate) id: DurableConsumerId,
	pub(crate) connection: Uuid7,
	pub(crate) subscription: DurableSubscriptionId,
	pub(crate) queue: QueueId,
	pub(crate) namespace: String,
	pub(crate) name: String,
	pub(crate) identity: IdentityId,
	pub(crate) worker: String,
	pub(crate) since: DateTime,
	pub(crate) batch: ClaimCount,
	pub(crate) lease_ttl: Duration,
	pub(crate) delivery: Arc<dyn DurableSubscriptionDelivery>,
	pub(crate) flight: Mutex<Flight>,
	pub(crate) settled: Notify,
	pub(crate) close: watch::Sender<Option<CloseCause>>,
}

impl ConsumerShared {
	pub(crate) fn qualified(&self) -> String {
		format!("{}::{}", self.namespace, self.name)
	}

	pub(crate) fn close(&self, cause: CloseCause) {
		self.close.send_if_modified(|current| {
			if current.is_some() {
				return false;
			}
			*current = Some(cause);
			true
		});
	}
}
