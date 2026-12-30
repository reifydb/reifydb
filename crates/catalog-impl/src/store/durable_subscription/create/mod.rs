// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{
		durable_subscription::DurableSubscription,
		id::object::{DurableSubscriptionId, NamespaceId, ViewId},
	},
	key::{catalog::object::DurableSubscriptionKey, namespace::NamespaceDurableSubscriptionKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::identity::IdentityId};

use crate::{
	CatalogStore,
	store::durable_subscription::shape::{durable_subscription, durable_subscription_namespace},
};

#[derive(Debug, Clone)]
pub struct DurableSubscriptionToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub owner: IdentityId,
	pub view: ViewId,
}

impl CatalogStore {
	pub(crate) fn create_durable_subscription(
		txn: &mut AdminTransaction,
		subscription_id: DurableSubscriptionId,
		to_create: DurableSubscriptionToCreate,
	) -> Result<DurableSubscription, ValueError> {
		let namespace_id = to_create.namespace;
		Self::reject_existing_durable_subscription(txn, namespace_id, &to_create.name)?;

		Self::store_durable_subscription(txn, subscription_id, namespace_id, &to_create)?;
		Self::link_durable_subscription_to_namespace(
			txn,
			namespace_id,
			subscription_id,
			to_create.name.text(),
		)?;
		Self::get_durable_subscription(&mut Transaction::Admin(&mut *txn), subscription_id)
	}

	#[inline]
	fn reject_existing_durable_subscription(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		if CatalogStore::find_durable_subscription_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			name.text(),
		)?
		.is_none()
		{
			return Ok(());
		}
		let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::DurableSubscription,
			namespace: namespace.name().to_string(),
			name: name.text().to_string(),
			fragment: name.clone(),
		}
		.into())
	}

	fn store_durable_subscription(
		txn: &mut AdminTransaction,
		subscription: DurableSubscriptionId,
		namespace: NamespaceId,
		to_create: &DurableSubscriptionToCreate,
	) -> Result<(), ValueError> {
		let mut row = durable_subscription::allocate();
		durable_subscription::set_id(&mut row, u64::from(subscription));
		durable_subscription::set_namespace(&mut row, u64::from(namespace));
		durable_subscription::set_name(&mut row, to_create.name.text());
		durable_subscription::set_owner(&mut row, to_create.owner);
		durable_subscription::set_view(&mut row, u64::from(to_create.view));

		let key = DurableSubscriptionKey::new(subscription);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_durable_subscription_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		subscription: DurableSubscriptionId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = durable_subscription_namespace::allocate();
		durable_subscription_namespace::set_id(&mut row, u64::from(subscription));
		durable_subscription_namespace::set_name(&mut row, name);
		let key = NamespaceDurableSubscriptionKey::new(namespace, subscription);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
