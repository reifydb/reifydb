// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	durable_subscription::DurableSubscription,
	id::object::{DurableSubscriptionId, NamespaceId, ViewId},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::identity::IdentityId};

#[derive(Debug, Clone)]
pub struct DurableSubscriptionToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub owner: IdentityId,
	pub view: ViewId,
}

pub trait DurableSubscriptionCatalog {
	fn find_durable_subscription_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<DurableSubscription>, ValueError>;

	fn find_durable_subscription_by_view(
		&self,
		txn: &mut Transaction<'_>,
		view: ViewId,
	) -> Result<Option<DurableSubscription>, ValueError>;

	fn create_durable_subscription(
		&self,
		txn: &mut AdminTransaction,
		id: DurableSubscriptionId,
		to_create: DurableSubscriptionToCreate,
	) -> Result<DurableSubscription, ValueError>;

	fn next_durable_subscription_id(&self, txn: &mut AdminTransaction)
	-> Result<DurableSubscriptionId, ValueError>;

	fn drop_durable_subscription(
		&self,
		txn: &mut AdminTransaction,
		subscription: DurableSubscription,
	) -> Result<(), ValueError>;

	fn drop_durable_subscription_row(
		&self,
		txn: &mut AdminTransaction,
		subscription: DurableSubscription,
	) -> Result<(), ValueError>;

	fn list_durable_subscriptions_all(
		&self,
		txn: &mut Transaction<'_>,
	) -> Result<Vec<DurableSubscription>, ValueError>;
}
