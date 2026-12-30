// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_subscription::store::EphemeralSubscriptionStore;
use reifydb_transaction_api::staged::StagedCommit;

pub mod buffer;
pub(crate) mod hydration;
pub(crate) mod sink;

pub struct DeliveryBuffer {
	store: Arc<EphemeralSubscriptionStore>,
	staging: Mutex<HashMap<EphemeralSubscriptionId, Vec<StagedCommit>>>,
}

impl DeliveryBuffer {
	pub fn new(store: Arc<EphemeralSubscriptionStore>) -> Self {
		Self {
			store,
			staging: Mutex::new(HashMap::new()),
		}
	}

	pub fn push(&self, ephemeral_subscription_id: EphemeralSubscriptionId, commit: StagedCommit) {
		self.staging.lock().entry(ephemeral_subscription_id).or_default().push(commit);
	}

	pub fn take_staged(&self, ephemeral_subscription_id: EphemeralSubscriptionId) -> Vec<StagedCommit> {
		self.staging.lock().remove(&ephemeral_subscription_id).unwrap_or_default()
	}

	pub fn commit_batch(&self) {
		let staged: HashMap<EphemeralSubscriptionId, Vec<StagedCommit>> =
			self.staging.lock().extract_if(|id, _| !self.store.is_hydrating(id)).collect();
		self.store.commit_staged(staged);
	}

	pub fn commit_for(&self, ephemeral_subscription_id: EphemeralSubscriptionId) {
		let staged: HashMap<EphemeralSubscriptionId, Vec<StagedCommit>> =
			self.staging.lock().remove_entry(&ephemeral_subscription_id).into_iter().collect();
		self.store.commit_staged(staged);
	}
}
