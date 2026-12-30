// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{id::object::NamespaceId, namespace::Namespace},
	key::namespace::NamespaceKey,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	store::{namespace::shape::namespace, sequence::system::SystemSequence},
};

#[derive(Debug, Clone)]
pub struct NamespaceToCreate {
	pub namespace_fragment: Option<Fragment>,
	pub name: String,
	pub local_name: String,
	pub parent_id: NamespaceId,
	pub grpc: Option<String>,
	pub token: Option<String>,
}

impl CatalogStore {
	pub(crate) fn create_namespace(
		txn: &mut AdminTransaction,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError> {
		if let Some(namespace) =
			Self::find_namespace_by_name(&mut Transaction::Admin(&mut *txn), &to_create.name)?
		{
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Namespace,
				namespace: namespace.name().to_string(),
				name: namespace.name().to_string(),
				fragment: to_create.namespace_fragment.unwrap_or(Fragment::None),
			}
			.into());
		}

		let namespace_id = SystemSequence::next_namespace_id(txn)?;
		Self::store_namespace(txn, namespace_id, to_create)
	}

	pub(crate) fn create_namespace_with_id(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError> {
		Self::store_namespace(txn, namespace_id, to_create)
	}

	fn store_namespace(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError> {
		let namespace = Self::normalized_namespace(namespace_id, to_create);

		let mut row = namespace::allocate();
		namespace::set_id(&mut row, u64::from(namespace_id));
		namespace::set_name(&mut row, namespace.name());
		namespace::set_parent_id(&mut row, namespace.parent_id().0);
		namespace::set_local_name(&mut row, namespace.local_name());
		if let Namespace::Remote {
			address,
			token,
			..
		} = &namespace
		{
			namespace::set_grpc(&mut row, address);
			if let Some(token) = token {
				namespace::set_token(&mut row, token);
			}
		}

		txn.set(vec![(NamespaceKey::new(namespace_id).into(), row.freeze().into())])?;
		Ok(namespace)
	}

	fn normalized_namespace(id: NamespaceId, to_create: NamespaceToCreate) -> Namespace {
		let local_name = if to_create.local_name.is_empty() {
			to_create.name.rsplit_once("::").map(|(_, s)| s).unwrap_or(&to_create.name).to_string()
		} else {
			to_create.local_name
		};
		match to_create.grpc.filter(|address| !address.is_empty()) {
			Some(address) => Namespace::Remote {
				id,
				name: to_create.name,
				local_name,
				parent_id: to_create.parent_id,
				address,
				token: to_create.token.filter(|token| !token.is_empty()),
			},
			None => Namespace::Local {
				id,
				name: to_create.name,
				local_name,
				parent_id: to_create.parent_id,
			},
		}
	}
}

#[cfg(test)]
pub mod tests;
