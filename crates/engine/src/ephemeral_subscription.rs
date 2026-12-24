// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_model::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::{
		catalog::{id::ephemeral_subscription::EphemeralSubscriptionId, object::ObjectId},
		change::StagedBatch,
	},
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_transaction::{multi::lease::VersionLeaseGuard, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows, identity::IdentityId,
		partition::ScanPartitions, system_columns::SystemColumn,
	},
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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HydrationBound {
	Present,
	Absent,
}

impl HydrationBound {
	pub fn advice(&self) -> String {
		match self {
			HydrationBound::Absent => "add `TAKE N` upstream, raise the hydration.max_rows subscribe option, or set the hydration.enabled subscribe option to false".to_string(),
			HydrationBound::Present => "the query's `TAKE` still returns more rows than the cap, so raise the hydration.max_rows subscribe option or set the hydration.enabled subscribe option to false".to_string(),
		}
	}
}

#[derive(Debug)]
pub enum HydrateError {
	EphemeralSubscriptionNotFound,
	UnsupportedSourceType,
	RowCapExceeded {
		cap: u64,
		bound: HydrationBound,
	},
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
			HydrateError::RowCapExceeded {
				..
			} => "HYDRATION_TOO_LARGE",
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

	pub fn wire_message(&self, rql: &str, cap: u64) -> String {
		match self {
			HydrateError::EphemeralSubscriptionNotFound => "Ephemeral subscription not found at hydration time".to_string(),
			HydrateError::UnsupportedSourceType => "hydration is not supported for SourceInlineData; set the hydration.enabled subscribe option to false to subscribe without it".to_string(),
			HydrateError::RowCapExceeded {
				bound,
				..
			} => format!(
				"Hydration exceeds subscribe.max_hydration_rows={}; {}. Query: {}",
				cap,
				bound.advice(),
				rql
			),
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
	pub batches: Vec<StagedBatch>,
	pub total: Duration,
}

pub trait EphemeralSubscriptionService: Send + Sync {
	fn next_id(&self) -> EphemeralSubscriptionId;

	fn register_ephemeral_subscription(
		&self,
		flow_dag: FlowDag,
		hydration_enabled: bool,
		ctx: EphemeralSubscriptionContext,
		txn: &mut Transaction<'_>,
	) -> Result<(), ValueError>;

	fn unregister_ephemeral_subscription(&self, id: &EphemeralSubscriptionId) -> Result<bool, ValueError>;

	fn hydrate(
		&self,
		sub_id: EphemeralSubscriptionId,
		identity: IdentityId,
		lease: VersionLeaseGuard,
		rows_max: HydrationRows,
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
