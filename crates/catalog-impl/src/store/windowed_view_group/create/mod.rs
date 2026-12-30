// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{
		flow::FlowId,
		id::object::{NamespaceId, ViewId, WindowedViewGroupId},
		windowed_view_group::WindowedViewGroup,
	},
	key::{catalog::object::WindowedViewGroupKey, namespace::NamespaceWindowedViewGroupKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	store::{
		sequence::windowed_view_group::next_windowed_view_group_id,
		windowed_view_group::shape::{serialize_members, windowed_view_group, windowed_view_group_namespace},
	},
};

#[derive(Debug, Clone)]
pub struct WindowedViewGroupToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub flow: FlowId,
	pub members: Vec<ViewId>,
}

impl CatalogStore {
	pub(crate) fn create_windowed_view_group(
		txn: &mut AdminTransaction,
		to_create: WindowedViewGroupToCreate,
	) -> Result<WindowedViewGroup, ValueError> {
		let namespace_id = to_create.namespace;
		Self::reject_existing_windowed_view_group(txn, namespace_id, &to_create.name)?;

		let group_id = next_windowed_view_group_id(txn)?;
		Self::store_windowed_view_group(txn, group_id, namespace_id, &to_create)?;
		Self::link_windowed_view_group_to_namespace(txn, namespace_id, group_id, to_create.name.text())?;
		Self::get_windowed_view_group(&mut Transaction::Admin(&mut *txn), group_id)
	}

	#[inline]
	fn reject_existing_windowed_view_group(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		if CatalogStore::find_windowed_view_group_by_name(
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
			kind: CatalogObjectKind::WindowedViewGroup,
			namespace: namespace.name().to_string(),
			name: name.text().to_string(),
			fragment: name.clone(),
		}
		.into())
	}

	fn store_windowed_view_group(
		txn: &mut AdminTransaction,
		group: WindowedViewGroupId,
		namespace: NamespaceId,
		to_create: &WindowedViewGroupToCreate,
	) -> Result<(), ValueError> {
		let mut row = windowed_view_group::allocate();
		windowed_view_group::set_id(&mut row, u64::from(group));
		windowed_view_group::set_namespace(&mut row, u64::from(namespace));
		windowed_view_group::set_name(&mut row, to_create.name.text());
		windowed_view_group::set_flow(&mut row, u64::from(to_create.flow));
		windowed_view_group::set_members(&mut row, &serialize_members(&to_create.members));

		let key = WindowedViewGroupKey::new(group);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_windowed_view_group_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		group: WindowedViewGroupId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = windowed_view_group_namespace::allocate();
		windowed_view_group_namespace::set_id(&mut row, u64::from(group));
		windowed_view_group_namespace::set_name(&mut row, name);
		let key = NamespaceWindowedViewGroupKey::new(namespace, group);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
