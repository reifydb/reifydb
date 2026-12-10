// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "sub_flow")]
use std::sync::Arc;

#[cfg(feature = "sub_flow")]
use reifydb_codec::frame::Frame;
#[cfg(feature = "sub_flow")]
use reifydb_engine::ephemeral_subscription::{EphemeralSubscriptionServiceRef, HydrateError, acquire_hand_off_lease};
#[cfg(feature = "sub_flow")]
use reifydb_sub_core::cleanup::cleanup_ephemeral_subscription_sync;
#[cfg(feature = "sub_flow")]
use reifydb_sub_subscription_ephemeral::{
	store::EphemeralSubscriptionStore, subsystem::EphemeralSubscriptionSubsystem,
};
#[cfg(feature = "sub_flow")]
use reifydb_value::value::ephemeral_subscription::hydration_rows::HydrationRows;
#[cfg(feature = "sub_flow")]
use reifydb_value::{error::ValueError, params::Params, value::identity::IdentityId};
#[cfg(feature = "sub_flow")]
use {
	reifydb_core::error::diagnostic::ephemeral_subscription::hydration_row_cap_exceeded,
	reifydb_core::error::diagnostic::subsystem::feature_disabled,
	reifydb_core::interface::catalog::ephemeral_subscription::EphemeralSubscribeOptions,
	reifydb_core::interface::catalog::ephemeral_subscription::EphemeralSubscribeOutcome,
	reifydb_core::interface::catalog::ephemeral_subscription::HydrationConfig,
	reifydb_core::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId, reifydb_core::internal,
};

use crate::database::Database;
#[cfg(feature = "sub_flow")]
use crate::ephemeral_subscribe::EphemeralSubscription;

impl Database {
	/// `query` is the subscription body only, e.g. `from ns::t | map { id, score }`.
	/// `HydrationConfig::default()` delivers the current snapshot before forward changes.
	#[cfg(feature = "sub_flow")]
	pub fn ephemeral_subscribe_as_root(
		&self,
		query: &str,
		params: impl Into<Params>,
		hydration: HydrationConfig,
	) -> Result<EphemeralSubscription, ValueError> {
		self.ephemeral_subscribe_as(IdentityId::root(), query, params, hydration)
	}

	/// `query` is the subscription body only, e.g. `from ns::t | map { id, score }`. With hydration
	/// enabled the snapshot at subscribe time is delivered before forward commit log changes, so a
	/// subscription created over a non-empty source still observes the existing rows.
	#[cfg(feature = "sub_flow")]
	pub fn ephemeral_subscribe_as(
		&self,
		identity: IdentityId,
		query: &str,
		params: impl Into<Params>,
		hydration: HydrationConfig,
	) -> Result<EphemeralSubscription, ValueError> {
		let store = self.resolve_ephemeral_subscription_store()?;
		let options = EphemeralSubscribeOptions {
			hydration: HydrationConfig {
				enabled: hydration.enabled,
				rows_max: None,
			},
			..EphemeralSubscribeOptions::default()
		};
		let id = match self.engine.ephemeral_subscribe_as(identity, query, params.into(), options)? {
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
		let prelude = match self.build_hydration_prelude(id, identity, &hydration) {
			Ok(prelude) => prelude,
			Err(e) => {
				cleanup_ephemeral_subscription_sync(&self.engine, id)?;
				return Err(e);
			}
		};
		Ok(EphemeralSubscription::new(id, store, prelude))
	}

	#[cfg(feature = "sub_flow")]
	#[inline]
	fn resolve_ephemeral_subscription_store(&self) -> Result<Arc<EphemeralSubscriptionStore>, ValueError> {
		Ok(self.subsystem::<EphemeralSubscriptionSubsystem>()
			.ok_or_else(|| ValueError(Box::new(feature_disabled("sub_flow"))))?
			.store()
			.clone())
	}

	#[cfg(feature = "sub_flow")]
	#[inline]
	fn build_hydration_prelude(
		&self,
		id: EphemeralSubscriptionId,
		identity: IdentityId,
		hydration: &HydrationConfig,
	) -> Result<Vec<Frame>, ValueError> {
		if !hydration.enabled {
			return Ok(Vec::new());
		}
		let service = self
			.engine
			.ioc()
			.try_resolve::<EphemeralSubscriptionServiceRef>()
			.ok_or_else(|| ValueError(Box::new(feature_disabled("sub_flow"))))?;
		let (_, lease) = acquire_hand_off_lease(&self.engine, &[id])?;
		let rows_max = hydration.rows_max.unwrap_or(HydrationRows::new(u64::MAX));
		let outcome = service.hydrate(id, identity, lease, rows_max).map_err(hydrate_error_to_error)?;
		outcome.batches
			.into_iter()
			.map(|(op, layout, rows)| Ok(Frame::new(&layout, rows)?.with_op(op)))
			.collect()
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
fn hydrate_error_to_error(e: HydrateError) -> ValueError {
	match e {
		HydrateError::Engine(err) => err,
		HydrateError::EphemeralSubscriptionNotFound => {
			ValueError(Box::new(internal!("subscription not found at hydration time")))
		}
		HydrateError::UnsupportedSourceType => ValueError(Box::new(internal!(
			"hydration is not supported for this source type; subscribe with hydration disabled"
		))),
		HydrateError::RowCapExceeded {
			cap,
			bound,
		} => ValueError(Box::new(hydration_row_cap_exceeded(cap, &bound.advice()))),
		HydrateError::Internal(s) => ValueError(Box::new(internal!("subscription hydration failed: {}", s))),
	}
}
