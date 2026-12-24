// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackDurableSubscriptionChangeOperations,
	durable_subscription::DurableSubscription,
	id::object::{DurableSubscriptionId, NamespaceId, ViewId},
};
use reifydb_transaction::{
	change::TransactionalDurableSubscriptionChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::identity::IdentityId};
use tracing::{instrument, warn};

use crate::{
	CatalogStore,
	catalog::Catalog,
	store::{
		durable_subscription::create::DurableSubscriptionToCreate as StoreDurableSubscriptionToCreate,
		sequence::durable_subscription::next_durable_subscription_id,
	},
};

#[derive(Debug, Clone)]
pub struct DurableSubscriptionToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub owner: IdentityId,
	pub view: ViewId,
}

impl From<DurableSubscriptionToCreate> for StoreDurableSubscriptionToCreate {
	fn from(to_create: DurableSubscriptionToCreate) -> Self {
		StoreDurableSubscriptionToCreate {
			name: to_create.name,
			namespace: to_create.namespace,
			owner: to_create.owner,
			view: to_create.view,
		}
	}
}

impl Catalog {
	#[instrument(name = "catalog::durable_subscription::find_by_name", level = "trace", skip(self, txn, name))]
	pub fn find_durable_subscription_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<DurableSubscription>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(subscription) =
					self.cache.find_durable_subscription_by_name_at(namespace, name, cmd.version())
				{
					return Ok(Some(subscription));
				}
				if let Some(subscription) = CatalogStore::find_durable_subscription_by_name(
					&mut Transaction::Command(&mut *cmd),
					namespace,
					name,
				)? {
					warn!(
						"DurableSubscription '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(subscription));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(subscription) =
					TransactionalDurableSubscriptionChanges::find_durable_subscription_by_name(
						admin, namespace, name,
					) {
					return Ok(Some(subscription.clone()));
				}
				if TransactionalDurableSubscriptionChanges::is_durable_subscription_deleted_by_name(
					admin, namespace, name,
				) {
					return Ok(None);
				}
				if let Some(subscription) = self.cache.find_durable_subscription_by_name_at(
					namespace,
					name,
					admin.version(),
				) {
					return Ok(Some(subscription));
				}
				if let Some(subscription) = CatalogStore::find_durable_subscription_by_name(
					&mut Transaction::Admin(&mut *admin),
					namespace,
					name,
				)? {
					warn!(
						"DurableSubscription '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(subscription));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(subscription) =
					self.cache.find_durable_subscription_by_name_at(namespace, name, qry.version())
				{
					return Ok(Some(subscription));
				}
				if let Some(subscription) = CatalogStore::find_durable_subscription_by_name(
					&mut Transaction::Query(&mut *qry),
					namespace,
					name,
				)? {
					warn!(
						"DurableSubscription '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(subscription));
				}
				Ok(None)
			}
			Transaction::Test(mut t) => {
				if let Some(subscription) =
					TransactionalDurableSubscriptionChanges::find_durable_subscription_by_name(
						t.inner, namespace, name,
					) {
					return Ok(Some(subscription.clone()));
				}
				if TransactionalDurableSubscriptionChanges::is_durable_subscription_deleted_by_name(
					t.inner, namespace, name,
				) {
					return Ok(None);
				}
				if let Some(subscription) = CatalogStore::find_durable_subscription_by_name(
					&mut Transaction::Test(Box::new(t.reborrow())),
					namespace,
					name,
				)? {
					return Ok(Some(subscription));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::durable_subscription::find_by_view", level = "trace", skip(self, txn))]
	pub fn find_durable_subscription_by_view(
		&self,
		txn: &mut Transaction<'_>,
		view: ViewId,
	) -> Result<Option<DurableSubscription>, ValueError> {
		Ok(self.list_durable_subscriptions_all(txn)?.into_iter().find(|subscription| subscription.view == view))
	}

	#[instrument(name = "catalog::durable_subscription::create", level = "info", skip(self, txn, to_create))]
	pub fn create_durable_subscription(
		&self,
		txn: &mut AdminTransaction,
		id: DurableSubscriptionId,
		to_create: DurableSubscriptionToCreate,
	) -> Result<DurableSubscription, ValueError> {
		let subscription = CatalogStore::create_durable_subscription(txn, id, to_create.into())?;
		txn.track_durable_subscription_created(subscription.clone())?;
		Ok(subscription)
	}

	#[instrument(name = "catalog::durable_subscription::next_id", level = "trace", skip(self, txn))]
	pub fn next_durable_subscription_id(
		&self,
		txn: &mut AdminTransaction,
	) -> Result<DurableSubscriptionId, ValueError> {
		next_durable_subscription_id(txn)
	}

	#[instrument(name = "catalog::durable_subscription::drop", level = "info", skip(self, txn))]
	pub fn drop_durable_subscription(
		&self,
		txn: &mut AdminTransaction,
		subscription: DurableSubscription,
	) -> Result<(), ValueError> {
		let view = self.get_view(&mut Transaction::Admin(&mut *txn), subscription.view)?;
		let flow = self.find_flow_by_name(&mut Transaction::Admin(&mut *txn), view.namespace(), view.name())?;
		self.drop_view(txn, view)?;
		if let Some(flow) = flow {
			self.drop_flow(txn, flow)?;
		}
		let namespace = self.get_namespace(&mut Transaction::Admin(&mut *txn), subscription.namespace)?;
		let policies = CatalogStore::list_durable_subscription_policy_ids(
			&mut Transaction::Admin(&mut *txn),
			namespace.name(),
			&subscription.name,
		)?;
		for policy in policies {
			self.drop_policy(txn, policy)?;
		}
		self.drop_durable_subscription_row(txn, subscription)
	}

	#[instrument(name = "catalog::durable_subscription::drop_row", level = "info", skip(self, txn))]
	pub fn drop_durable_subscription_row(
		&self,
		txn: &mut AdminTransaction,
		subscription: DurableSubscription,
	) -> Result<(), ValueError> {
		CatalogStore::drop_durable_subscription(txn, subscription.id)?;
		txn.track_durable_subscription_deleted(subscription)?;
		Ok(())
	}

	#[instrument(name = "catalog::durable_subscription::list_all", level = "trace", skip(self, txn))]
	pub fn list_durable_subscriptions_all(
		&self,
		txn: &mut Transaction<'_>,
	) -> Result<Vec<DurableSubscription>, ValueError> {
		CatalogStore::list_durable_subscriptions_all(txn)
	}

	pub(crate) fn drop_durable_subscriptions_in(
		&self,
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
	) -> Result<(), ValueError> {
		for subscription in self.list_durable_subscriptions_all(&mut Transaction::Admin(&mut *txn))? {
			if subscription.namespace == namespace {
				self.drop_durable_subscription(txn, subscription)?;
			}
		}
		Ok(())
	}
}
