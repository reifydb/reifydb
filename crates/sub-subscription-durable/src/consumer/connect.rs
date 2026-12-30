// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::Catalog,
	error::{CatalogError, kind::CatalogObjectKind},
};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	error::diagnostic::durable_subscription::{not_positive, over_limit},
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		durable_subscription::DurableSubscription,
		id::{
			buffer::QueueId,
			object::{DurableSubscriptionId, NamespaceId},
		},
	},
	internal_error,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	value::{duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount},
};

use crate::consumer::request::{ConsumeOptions, ConsumeRequest};

const POLICY_DENIED: &str = "POLICY_001";
const POLICY_MISSING: &str = "POLICY_002";

pub(crate) const BATCH_HELP: &str = "lower batch or raise DURABLE_SUBSCRIPTION_BATCH_MAX";
pub(crate) const LEASE_HELP: &str = "lower the lease or raise DURABLE_SUBSCRIPTION_LEASE_MAX";
pub(crate) const CONSUMERS_HELP: &str = "cancel a consumer or use another connection";

pub(crate) struct Resolved {
	pub(crate) subscription: DurableSubscriptionId,
	pub(crate) queue: QueueId,
	pub(crate) namespace: String,
	pub(crate) name: String,
	pub(crate) batch: ClaimCount,
	pub(crate) lease_ttl: Duration,
}

pub(crate) struct Limits {
	pub(crate) batch_default: u64,
	pub(crate) batch_max: u64,
	pub(crate) lease_default: Duration,
	pub(crate) lease_max: Duration,
}

impl Limits {
	pub(crate) fn read(catalog: &Catalog) -> Self {
		Self {
			batch_default: catalog.get_config_uint64(ConfigKey::DurableSubscriptionBatchDefault),
			batch_max: catalog.get_config_uint64(ConfigKey::DurableSubscriptionBatchMax),
			lease_default: catalog.get_config_duration(ConfigKey::DurableSubscriptionLeaseDefault),
			lease_max: catalog.get_config_duration(ConfigKey::DurableSubscriptionLeaseMax),
		}
	}
}

pub(crate) fn resolve_options(options: &ConsumeOptions, limits: &Limits) -> Result<(ClaimCount, Duration), Diagnostic> {
	let batch = match options.batch {
		Some(batch) if batch.count() == 0 => return Err(not_positive("batch")),
		Some(batch) if u64::from(batch.count()) > limits.batch_max => {
			return Err(over_limit(
				"batch",
				&batch.count().to_string(),
				&limits.batch_max.to_string(),
				BATCH_HELP,
			));
		}
		Some(batch) => batch,
		None => ClaimCount::new(limits.batch_default.min(limits.batch_max).min(u64::from(u32::MAX)) as u32),
	};

	let lease_ttl = match options.lease_ttl {
		Some(lease_ttl) if !lease_ttl.is_positive() => return Err(not_positive("lease_ttl")),
		Some(lease_ttl) if lease_ttl > limits.lease_max => {
			return Err(lease_over_limit("lease_ttl", lease_ttl, limits.lease_max));
		}
		Some(lease_ttl) => lease_ttl,
		None => limits.lease_default.min(limits.lease_max),
	};

	Ok((batch, lease_ttl))
}

pub(crate) fn lease_over_limit(what: &str, given: Duration, limit: Duration) -> Diagnostic {
	over_limit(what, &given.to_string(), &limit.to_string(), LEASE_HELP)
}

pub(crate) fn is_policy_refusal(error: &ValueError) -> bool {
	error.code == POLICY_DENIED || error.code == POLICY_MISSING
}

pub(crate) fn queue_name(subscription: DurableSubscriptionId) -> String {
	format!("ds_{}", subscription.0)
}

pub(crate) fn resolve(
	engine: &StandardEngine,
	identity: IdentityId,
	request: &ConsumeRequest,
) -> Result<Result<Resolved, Diagnostic>, ValueError> {
	let catalog = engine.catalog();

	let (batch, lease_ttl) = match resolve_options(&request.options, &Limits::read(&catalog)) {
		Ok(options) => options,
		Err(refusal) => return Ok(Err(refusal)),
	};

	let (namespace, name) = match Catalog::split_qualified_name(&request.subscription) {
		Some((namespace, name)) => (namespace, name.to_string()),
		None => return Ok(Err(not_found("", &request.subscription))),
	};

	let found = {
		let mut query = engine.begin_query(identity)?;
		lookup(&catalog, &mut Transaction::Query(&mut query), &namespace, &name)?
	};
	let Some((subscription, queue)) = found else {
		return Ok(Err(not_found(&namespace, &name)));
	};

	match engine.durable_subscription_authorize_connect(identity, &namespace, &name) {
		Ok(()) => {}
		Err(error) if is_policy_refusal(&error) => return Ok(Err(error.diagnostic())),
		Err(error) => return Err(error),
	}

	Ok(Ok(Resolved {
		subscription: subscription.id,
		queue,
		namespace,
		name,
		batch,
		lease_ttl,
	}))
}

fn lookup(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	namespace: &str,
	name: &str,
) -> Result<Option<(DurableSubscription, QueueId)>, ValueError> {
	let Some(namespace) = catalog.find_namespace_by_name(txn, namespace)? else {
		return Ok(None);
	};
	let Some(subscription) = catalog.find_durable_subscription_by_name(txn, namespace.id(), name)? else {
		return Ok(None);
	};

	let queue_name = queue_name(subscription.id);
	let Some(queue) = catalog.find_queue_by_name(txn, NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE, &queue_name)? else {
		return Err(internal_error!(
			"durable subscription {} has no queue system::subscription::queue::{}",
			subscription.id.0,
			queue_name
		));
	};

	Ok(Some((subscription, queue.id)))
}

fn not_found(namespace: &str, name: &str) -> Diagnostic {
	ValueError::from(CatalogError::NotFound {
		kind: CatalogObjectKind::DurableSubscription,
		namespace: namespace.to_string(),
		name: name.to_string(),
		fragment: Fragment::None,
	})
	.diagnostic()
}
