// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{
		id::{connector::SourceId, object::NamespaceId},
		source::Source,
	},
	key::{catalog::object::SourceKey, namespace::NamespaceSourceKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};
use serde_json::to_string;

use crate::{
	CatalogStore,
	store::{
		sequence::source::next_object_id,
		source::shape::{source, source_namespace},
	},
};

#[derive(Debug, Clone)]
pub struct SourceToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub connector: String,
	pub config: Vec<(String, String)>,
	pub target_namespace: NamespaceId,
	pub target_name: String,
}

impl CatalogStore {
	pub(crate) fn create_source(
		txn: &mut AdminTransaction,
		to_create: SourceToCreate,
	) -> Result<Source, ValueError> {
		let namespace_id = to_create.namespace;

		if let Some(_source) = CatalogStore::find_source_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			to_create.name.text(),
		)? {
			let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Source,
				namespace: namespace.name().to_string(),
				name: to_create.name.text().to_string(),
				fragment: to_create.name.clone(),
			}
			.into());
		}

		let object_id = next_object_id(txn)?;
		Self::store_source(txn, object_id, namespace_id, &to_create)?;
		Self::link_source_to_namespace(txn, namespace_id, object_id, to_create.name.text())?;

		Ok(Source {
			id: object_id,
			namespace: namespace_id,
			name: to_create.name.text().to_string(),
			connector: to_create.connector,
			config: to_create.config,
			target_namespace: to_create.target_namespace,
			target_name: to_create.target_name,
		})
	}

	fn store_source(
		txn: &mut AdminTransaction,
		source: SourceId,
		namespace: NamespaceId,
		to_create: &SourceToCreate,
	) -> Result<(), ValueError> {
		let config_json = to_string(&to_create.config).map_err(|e| CatalogError::SourceConfigEncode {
			name: to_create.name.text().to_string(),
			reason: e.to_string(),
		})?;

		let mut row = source::allocate();
		source::set_id(&mut row, u64::from(source));
		source::set_namespace(&mut row, u64::from(namespace));
		source::set_name(&mut row, to_create.name.text());
		source::set_connector(&mut row, &to_create.connector);
		source::set_config(&mut row, &config_json);
		source::set_target_namespace(&mut row, u64::from(to_create.target_namespace));
		source::set_target_name(&mut row, &to_create.target_name);

		let key = SourceKey::new(source);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_source_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		source: SourceId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = source_namespace::allocate();
		source_namespace::set_id(&mut row, u64::from(source));
		source_namespace::set_name(&mut row, name);
		let key = NamespaceSourceKey::new(namespace, source);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
