// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "sub_flow")]
use std::sync::Arc;

#[cfg(feature = "sub_flow")]
use reifydb_codec::result_set::ResultSet;
#[cfg(feature = "sub_flow")]
use reifydb_engine_api::{
	engine::StandardEngine, ephemeral_subscription::EphemeralSubscriptionServiceRef,
	ephemeral_subscription::HydrateError, ephemeral_subscription::acquire_hand_off_lease,
};
#[cfg(feature = "sub_flow")]
use reifydb_model::{
	error::diagnostic::subsystem::feature_disabled,
	interface::catalog::{
		ephemeral_subscription::{
			EphemeralSubscribeOptions, EphemeralSubscribeOutcome, EphemeralSubscriptionRows,
		},
		id::ephemeral_subscription::EphemeralSubscriptionId,
	},
	internal,
};
#[cfg(feature = "sub_flow")]
use reifydb_sub_core::cleanup::cleanup_ephemeral_subscription_sync;
#[cfg(feature = "sub_flow")]
use reifydb_sub_subscription_ephemeral::subsystem::EphemeralSubscriptionSubsystem;
#[cfg(feature = "sub_flow")]
use reifydb_subscription::store::EphemeralSubscriptionStore;
#[cfg(feature = "sub_flow")]
use reifydb_transaction_api::staged::StagedBatch;
#[cfg(feature = "sub_flow")]
use reifydb_value::{error::ValueError, params::Params, value::identity::IdentityId};

use crate::database::Database;
#[cfg(feature = "sub_flow")]
use crate::ephemeral_subscribe::EphemeralSubscription;

impl Database {
	/// `query` is the subscription body only, e.g. `from ns::t | map { id, score }`.
	/// `EphemeralSubscriptionRows::default()` delivers only changes and holds any number of rows.
	#[cfg(feature = "sub_flow")]
	pub fn ephemeral_subscribe_as_root(
		&self,
		query: &str,
		params: impl Into<Params>,
		rows: EphemeralSubscriptionRows,
	) -> Result<EphemeralSubscription, ValueError> {
		self.ephemeral_subscribe_as(IdentityId::root(), query, params, rows)
	}

	/// `query` is the subscription body only, e.g. `from ns::t | map { id, score }`. With `hydrate`
	/// that many existing rows are delivered before forward commit log changes. `rows_max` limits the
	/// rows held; without it `hydrate` is the limit.
	#[cfg(feature = "sub_flow")]
	pub fn ephemeral_subscribe_as(
		&self,
		identity: IdentityId,
		query: &str,
		params: impl Into<Params>,
		rows: EphemeralSubscriptionRows,
	) -> Result<EphemeralSubscription, ValueError> {
		ephemeral_subscribe_on(&self.engine, identity, query, params, rows)
	}

	/// Use after `stop()` + reopen: a handle from `ephemeral_subscribe_as` holds the pre-restart store and
	/// is stale afterwards. `None` if the subscription subsystem is not running.
	#[cfg(feature = "sub_flow")]
	pub fn ephemeral_subscription(&self, id: EphemeralSubscriptionId) -> Option<EphemeralSubscription> {
		let subsystem = self.subsystem::<EphemeralSubscriptionSubsystem>()?;
		let store = subsystem.store().clone();
		Some(EphemeralSubscription::new(id, store, Vec::new()))
	}
}

#[cfg(feature = "sub_flow")]
pub fn ephemeral_subscribe_on(
	engine: &StandardEngine,
	identity: IdentityId,
	query: &str,
	params: impl Into<Params>,
	rows: EphemeralSubscriptionRows,
) -> Result<EphemeralSubscription, ValueError> {
	let store = engine
		.ioc()
		.try_resolve::<Arc<EphemeralSubscriptionStore>>()
		.ok_or_else(|| ValueError(Box::new(feature_disabled("sub_flow"))))?;
	let options = EphemeralSubscribeOptions {
		rows,
		..EphemeralSubscribeOptions::default()
	};
	let id = match engine.ephemeral_subscribe_as(identity, query, params.into(), options)? {
		EphemeralSubscribeOutcome::Local {
			id,
		} => id,
		EphemeralSubscribeOutcome::Remote {
			..
		} => {
			return Err(ValueError(Box::new(internal!(
				"ephemeral_subscribe_as does not support remote subscriptions"
			))));
		}
	};
	let prelude = match build_hydration_prelude(engine, id, identity, &rows) {
		Ok(prelude) => prelude,
		Err(e) => {
			cleanup_ephemeral_subscription_sync(engine, id)?;
			return Err(e);
		}
	};
	Ok(EphemeralSubscription::new(id, store, prelude))
}

#[cfg(feature = "sub_flow")]
fn build_hydration_prelude(
	engine: &StandardEngine,
	id: EphemeralSubscriptionId,
	identity: IdentityId,
	rows: &EphemeralSubscriptionRows,
) -> Result<Vec<ResultSet>, ValueError> {
	if rows.hydrate.is_none() {
		return Ok(Vec::new());
	}
	let service = engine
		.ioc()
		.try_resolve::<EphemeralSubscriptionServiceRef>()
		.ok_or_else(|| ValueError(Box::new(feature_disabled("sub_flow"))))?;
	let (_, lease) = acquire_hand_off_lease(engine, &[id])?;
	let outcome = service.hydrate(id, identity, lease).map_err(hydrate_error_to_error)?;
	outcome.batches.into_iter().map(StagedBatch::into_result_set).collect()
}

#[cfg(feature = "sub_flow")]
fn hydrate_error_to_error(e: HydrateError) -> ValueError {
	match e {
		HydrateError::Engine(err) => err,
		HydrateError::EphemeralSubscriptionNotFound => {
			ValueError(Box::new(internal!("subscription not found at hydration time")))
		}
		HydrateError::UnsupportedSourceType => ValueError(Box::new(internal!(
			"hydration is not supported for this source type; subscribe without hydrate"
		))),
		HydrateError::Internal(s) => ValueError(Box::new(internal!("subscription hydration failed: {}", s))),
	}
}
