// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "sub_flow")]
use std::sync::Arc;

#[cfg(feature = "sub_flow")]
use reifydb_engine::subscription::{HydrateError, SubscriptionServiceRef, acquire_hand_off_lease};
#[cfg(feature = "sub_flow")]
use reifydb_routine_abi::value_call::collect_batch;
#[cfg(feature = "sub_flow")]
use reifydb_sub_core::cleanup::cleanup_subscription_sync;
#[cfg(feature = "sub_flow")]
use reifydb_sub_subscription::{store::SubscriptionStore, subsystem::SubscriptionSubsystem};
#[cfg(feature = "sub_flow")]
use reifydb_value::value::subscription::hydration_rows::HydrationRows;
#[cfg(feature = "sub_flow")]
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{frame::frame::Frame, identity::IdentityId},
};
#[cfg(feature = "sub_flow")]
use {
	reifydb_core::error::diagnostic::subscription::hydration_row_cap_exceeded,
	reifydb_core::error::diagnostic::subsystem::feature_disabled,
	reifydb_core::interface::catalog::id::subscription::SubscriptionId,
	reifydb_core::interface::catalog::subscription::HydrationConfig,
	reifydb_core::interface::catalog::subscription::SubscribeOptions,
	reifydb_core::interface::catalog::subscription::SubscribeOutcome, reifydb_core::internal,
};

use crate::database::Database;
#[cfg(feature = "sub_flow")]
use crate::subscribe::Subscription;

impl Database {
	/// `query` is the subscription body only, e.g. `from ns::t | map { id, score }`.
	/// `HydrationConfig::default()` delivers the current snapshot before forward changes.
	#[cfg(feature = "sub_flow")]
	pub fn subscribe_as_root(
		&self,
		query: &str,
		params: impl Into<Params>,
		hydration: HydrationConfig,
	) -> Result<Subscription, ValueError> {
		self.subscribe_as(IdentityId::root(), query, params, hydration)
	}

	/// `query` is the subscription body only, e.g. `from ns::t | map { id, score }`. With hydration
	/// enabled the snapshot at subscribe time is delivered before forward commit log changes, so a
	/// subscription created over a non-empty source still observes the existing rows.
	#[cfg(feature = "sub_flow")]
	pub fn subscribe_as(
		&self,
		identity: IdentityId,
		query: &str,
		params: impl Into<Params>,
		hydration: HydrationConfig,
	) -> Result<Subscription, ValueError> {
		let store = self.resolve_subscription_store()?;
		let options = SubscribeOptions {
			hydration: HydrationConfig {
				enabled: hydration.enabled,
				rows_max: None,
			},
			..SubscribeOptions::default()
		};
		let id = match self.engine.subscribe_as(identity, query, params.into(), options)? {
			SubscribeOutcome::Local {
				id,
			} => id,
			SubscribeOutcome::Remote {
				..
			} => {
				return Err(ValueError(Box::new(internal!(
					"subscribe_as does not support remote subscriptions"
				))));
			}
		};
		let prelude = match self.build_hydration_prelude(id, identity, &hydration) {
			Ok(prelude) => prelude,
			Err(e) => {
				cleanup_subscription_sync(&self.engine, id)?;
				return Err(e);
			}
		};
		Ok(Subscription::new(id, store, prelude))
	}

	#[cfg(feature = "sub_flow")]
	#[inline]
	fn resolve_subscription_store(&self) -> Result<Arc<SubscriptionStore>, ValueError> {
		Ok(self.subsystem::<SubscriptionSubsystem>()
			.ok_or_else(|| ValueError(Box::new(feature_disabled("subscription"))))?
			.store()
			.clone())
	}

	#[cfg(feature = "sub_flow")]
	#[inline]
	fn build_hydration_prelude(
		&self,
		id: SubscriptionId,
		identity: IdentityId,
		hydration: &HydrationConfig,
	) -> Result<Vec<Frame>, ValueError> {
		if !hydration.enabled {
			return Ok(Vec::new());
		}
		let service = self
			.engine
			.ioc()
			.try_resolve::<SubscriptionServiceRef>()
			.ok_or_else(|| ValueError(Box::new(feature_disabled("subscription"))))?;
		let (_, lease) = acquire_hand_off_lease(&self.engine, &[id])?;
		let rows_max = hydration.rows_max.unwrap_or(HydrationRows::new(u64::MAX));
		let outcome = service.hydrate(id, identity, lease, rows_max).map_err(hydrate_error_to_error)?;
		outcome.batches
			.into_iter()
			.map(|(op, layout, rows)| Ok(Frame::from(collect_batch(&layout, &rows)?).with_op(op)))
			.collect()
	}

	/// Use after `stop()` + reopen: a handle from `subscribe_as` holds the pre-restart store and
	/// is stale afterwards. `None` if the subscription subsystem is not running.
	#[cfg(feature = "sub_flow")]
	pub fn subscription(&self, id: SubscriptionId) -> Option<Subscription> {
		let subsystem = self.subsystem::<SubscriptionSubsystem>()?;
		let store = subsystem.store().clone();
		Some(Subscription::new(id, store, Vec::new()))
	}
}

#[cfg(feature = "sub_flow")]
fn hydrate_error_to_error(e: HydrateError) -> ValueError {
	match e {
		HydrateError::Engine(err) => err,
		HydrateError::SubscriptionNotFound => {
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
