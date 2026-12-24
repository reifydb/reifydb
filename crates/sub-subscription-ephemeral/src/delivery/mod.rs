// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::interface::{catalog::id::ephemeral_subscription::EphemeralSubscriptionId, change::StagedBatch};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::value::diff_type::DiffType;

use crate::store::EphemeralSubscriptionStore;

pub(crate) mod hydration;
pub(crate) mod sink;

pub struct DeliveryBuffer {
	store: Arc<EphemeralSubscriptionStore>,
	staging: Mutex<HashMap<EphemeralSubscriptionId, Vec<StagedBatch>>>,
}

impl DeliveryBuffer {
	pub fn new(store: Arc<EphemeralSubscriptionStore>) -> Self {
		Self {
			store,
			staging: Mutex::new(HashMap::new()),
		}
	}

	pub fn push(
		&self,
		ephemeral_subscription_id: EphemeralSubscriptionId,
		op: DiffType,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) {
		self.staging.lock().entry(ephemeral_subscription_id).or_default().push((op, layout, rows));
	}

	pub fn take_staged(&self, ephemeral_subscription_id: EphemeralSubscriptionId) -> Vec<StagedBatch> {
		self.staging.lock().remove(&ephemeral_subscription_id).unwrap_or_default()
	}

	pub fn commit_batch(&self) {
		let staged: HashMap<EphemeralSubscriptionId, Vec<StagedBatch>> =
			self.staging.lock().extract_if(|id, _| !self.store.is_hydrating(id)).collect();
		self.store.commit_staged(staged);
	}

	pub fn commit_for(&self, ephemeral_subscription_id: EphemeralSubscriptionId) {
		let staged: HashMap<EphemeralSubscriptionId, Vec<StagedBatch>> =
			self.staging.lock().remove_entry(&ephemeral_subscription_id).into_iter().collect();
		self.store.commit_staged(staged);
	}
}
