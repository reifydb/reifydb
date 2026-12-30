// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{
		flow::{Flow, FlowId, FlowStatus},
		id::object::NamespaceId,
	},
	key::{flow::FlowKey, namespace::NamespaceFlowKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	store::flow::shape::{flow, flow_namespace},
};

#[derive(Debug, Clone)]
pub struct FlowToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
}

impl CatalogStore {
	pub(crate) fn create_flow(
		txn: &mut AdminTransaction,
		flow_id: FlowId,
		to_create: FlowToCreate,
	) -> Result<Flow, ValueError> {
		let namespace_id = to_create.namespace;
		Self::reject_existing_flow(txn, namespace_id, &to_create.name)?;
		Self::install_flow(txn, flow_id, namespace_id, &to_create)?;
		Ok(Flow {
			id: flow_id,
			namespace: namespace_id,
			name: to_create.name.text().to_string(),
			status: FlowStatus::Active,
		})
	}

	#[inline]
	fn reject_existing_flow(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		if CatalogStore::find_flow_by_name(&mut Transaction::Admin(&mut *txn), namespace_id, name.text())?
			.is_none()
		{
			return Ok(());
		}
		let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::Flow,
			namespace: namespace.name().to_string(),
			name: name.text().to_string(),
			fragment: name.clone(),
		}
		.into())
	}

	#[inline]
	fn install_flow(
		txn: &mut AdminTransaction,
		flow_id: FlowId,
		namespace_id: NamespaceId,
		to_create: &FlowToCreate,
	) -> Result<(), ValueError> {
		Self::store_flow(txn, flow_id, namespace_id, to_create)?;
		Self::link_flow_to_namespace(txn, namespace_id, flow_id, to_create.name.text())
	}

	fn store_flow(
		txn: &mut AdminTransaction,
		flow: FlowId,
		namespace: NamespaceId,
		to_create: &FlowToCreate,
	) -> Result<(), ValueError> {
		let mut row = flow::allocate();
		flow::set_id(&mut row, u64::from(flow));
		flow::set_namespace(&mut row, u64::from(namespace));
		flow::set_name(&mut row, to_create.name.text());
		flow::set_status(&mut row, FlowStatus::Active.to_u8());

		let key = FlowKey::new(flow);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_flow_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		flow: FlowId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = flow_namespace::allocate();
		flow_namespace::set_id(&mut row, u64::from(flow));
		flow_namespace::set_name(&mut row, name);
		let key = NamespaceFlowKey::new(namespace, flow);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
