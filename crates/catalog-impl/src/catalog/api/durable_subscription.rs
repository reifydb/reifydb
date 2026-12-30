// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::durable_subscription::{DurableSubscriptionCatalog, DurableSubscriptionToCreate};
use reifydb_model::interface::catalog::{
	durable_subscription::DurableSubscription,
	id::object::{DurableSubscriptionId, NamespaceId, ViewId},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl DurableSubscriptionCatalog for CatalogImpl {
	fn find_durable_subscription_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<DurableSubscription>, ValueError> {
		CatalogImpl::find_durable_subscription_by_name(self, txn, namespace, name)
	}

	fn find_durable_subscription_by_view(
		&self,
		txn: &mut Transaction<'_>,
		view: ViewId,
	) -> Result<Option<DurableSubscription>, ValueError> {
		CatalogImpl::find_durable_subscription_by_view(self, txn, view)
	}

	fn create_durable_subscription(
		&self,
		txn: &mut AdminTransaction,
		id: DurableSubscriptionId,
		to_create: DurableSubscriptionToCreate,
	) -> Result<DurableSubscription, ValueError> {
		CatalogImpl::create_durable_subscription(self, txn, id, to_create)
	}

	fn next_durable_subscription_id(
		&self,
		txn: &mut AdminTransaction,
	) -> Result<DurableSubscriptionId, ValueError> {
		CatalogImpl::next_durable_subscription_id(self, txn)
	}

	fn drop_durable_subscription(
		&self,
		txn: &mut AdminTransaction,
		subscription: DurableSubscription,
	) -> Result<(), ValueError> {
		CatalogImpl::drop_durable_subscription(self, txn, subscription)
	}

	fn drop_durable_subscription_row(
		&self,
		txn: &mut AdminTransaction,
		subscription: DurableSubscription,
	) -> Result<(), ValueError> {
		CatalogImpl::drop_durable_subscription_row(self, txn, subscription)
	}

	fn list_durable_subscriptions_all(
		&self,
		txn: &mut Transaction<'_>,
	) -> Result<Vec<DurableSubscription>, ValueError> {
		CatalogImpl::list_durable_subscriptions_all(self, txn)
	}
}
