// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_model::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::catalog::{
		ephemeral_subscription::EphemeralSubscriptionRows, id::ephemeral_subscription::EphemeralSubscriptionId,
		object::ObjectId,
	},
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_transaction_api::{
	multi::lease::VersionLeaseGuard,
	staged::StagedCommit,
	transaction::{Transaction, query::QueryTransaction},
};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{duration::Duration, identity::IdentityId, partition::ScanPartitions, system_columns::SystemColumn},
};

use crate::engine::StandardEngine;

#[derive(Debug, Clone)]
pub struct EphemeralSubscriptionContext {
	pub id: EphemeralSubscriptionId,
	pub identity: IdentityId,
	pub symbols: SymbolTable,
	pub params: Params,
	pub named_system_columns: Vec<SystemColumn>,
	pub partitions: BTreeMap<ObjectId, ScanPartitions>,
	pub rows: EphemeralSubscriptionRows,
}

#[derive(Debug)]
pub enum HydrateError {
	EphemeralSubscriptionNotFound,
	UnsupportedSourceType,
	Engine(ValueError),
	Internal(String),
}

impl From<ValueError> for HydrateError {
	fn from(e: ValueError) -> Self {
		HydrateError::Engine(e)
	}
}

impl HydrateError {
	pub fn is_version_evicted(&self) -> bool {
		matches!(self, HydrateError::Engine(e) if e.0.code == "TXN_012")
	}

	pub fn wire_code(&self) -> &'static str {
		match self {
			HydrateError::EphemeralSubscriptionNotFound => "HYDRATION_FAILED",
			HydrateError::UnsupportedSourceType => "HYDRATION_UNSUPPORTED_SOURCE",
			HydrateError::Engine(_) => {
				if self.is_version_evicted() {
					"HYDRATION_VERSION_EVICTED"
				} else {
					"HYDRATION_FAILED"
				}
			}
			HydrateError::Internal(_) => "HYDRATION_FAILED",
		}
	}

	pub fn wire_message(&self) -> String {
		match self {
			HydrateError::EphemeralSubscriptionNotFound => "Ephemeral subscription not found at hydration time".to_string(),
			HydrateError::UnsupportedSourceType => "hydration is not supported for SourceInlineData; leave out the hydrate subscribe option to subscribe without it".to_string(),
			HydrateError::Engine(e) => {
				if self.is_version_evicted() {
					e.0.message.clone()
				} else {
					e.to_string()
				}
			}
			HydrateError::Internal(s) => s.clone(),
		}
	}
}

#[derive(Debug)]
pub struct HydrateOutcome {
	pub version: CommitVersion,
	pub batches: StagedCommit,
	pub total: Duration,
}

pub type RegistrationDone = Box<dyn FnOnce(Result<EphemeralSubscriptionId, ValueError>) + Send>;

pub trait EphemeralSubscriptionService: Send + Sync {
	fn next_id(&self) -> EphemeralSubscriptionId;

	fn register_ephemeral_subscription(
		&self,
		flow_dag: FlowDag,
		ctx: EphemeralSubscriptionContext,
		txn: &mut Transaction<'_>,
	) -> Result<(), ValueError>;

	fn register_then(
		&self,
		flow_dag: FlowDag,
		ctx: EphemeralSubscriptionContext,
		txn: QueryTransaction,
		done: RegistrationDone,
	);

	fn unregister_ephemeral_subscription(&self, id: &EphemeralSubscriptionId) -> Result<bool, ValueError>;

	fn give_back(&self, id: EphemeralSubscriptionId);

	fn hydrate(
		&self,
		sub_id: EphemeralSubscriptionId,
		identity: IdentityId,
		lease: VersionLeaseGuard,
	) -> Result<HydrateOutcome, HydrateError>;
}

pub type EphemeralSubscriptionServiceRef = Arc<dyn EphemeralSubscriptionService>;

#[cfg(feature = "testing")]
pub trait HandOffHooks: Send + Sync {
	fn during_hand_off(&self, _ephemeral_subscription: EphemeralSubscriptionId) {}
}

#[cfg(feature = "testing")]
#[derive(Clone)]
pub struct InstalledHandOffHooks(pub Arc<dyn HandOffHooks>);

pub fn acquire_hand_off_lease(
	engine: &StandardEngine,
	_ephemeral_subscriptions: &[EphemeralSubscriptionId],
) -> Result<(CommitVersion, VersionLeaseGuard), ValueError> {
	#[cfg(feature = "testing")]
	if let Some(InstalledHandOffHooks(hooks)) = engine.ioc().try_resolve::<InstalledHandOffHooks>() {
		for subscription in _ephemeral_subscriptions {
			hooks.during_hand_off(*subscription);
		}
	}
	engine.acquire_current_snapshot_lease()
}
