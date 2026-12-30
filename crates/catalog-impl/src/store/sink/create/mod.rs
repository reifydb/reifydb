// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{
		id::{connector::SinkId, object::NamespaceId},
		sink::Sink,
	},
	key::{catalog::object::SinkKey, namespace::NamespaceSinkKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};
use serde_json::to_string;

use crate::{
	CatalogStore,
	store::{
		sequence::sink::next_sink_id,
		sink::shape::{sink, sink_namespace},
	},
};

#[derive(Debug, Clone)]
pub struct SinkToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub source_namespace: NamespaceId,
	pub source_name: String,
	pub connector: String,
	pub config: Vec<(String, String)>,
}

impl CatalogStore {
	pub(crate) fn create_sink(txn: &mut AdminTransaction, to_create: SinkToCreate) -> Result<Sink, ValueError> {
		let namespace_id = to_create.namespace;
		Self::reject_existing_sink(txn, namespace_id, &to_create.name)?;

		let sink_id = next_sink_id(txn)?;
		Self::store_sink(txn, sink_id, namespace_id, &to_create)?;
		Self::link_sink_to_namespace(txn, namespace_id, sink_id, to_create.name.text())?;
		Ok(Sink {
			id: sink_id,
			namespace: namespace_id,
			name: to_create.name.text().to_string(),
			source_namespace: to_create.source_namespace,
			source_name: to_create.source_name,
			connector: to_create.connector,
			config: to_create.config,
		})
	}

	#[inline]
	fn reject_existing_sink(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		if CatalogStore::find_sink_by_name(&mut Transaction::Admin(&mut *txn), namespace_id, name.text())?
			.is_none()
		{
			return Ok(());
		}
		let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::Sink,
			namespace: namespace.name().to_string(),
			name: name.text().to_string(),
			fragment: name.clone(),
		}
		.into())
	}

	fn store_sink(
		txn: &mut AdminTransaction,
		sink: SinkId,
		namespace: NamespaceId,
		to_create: &SinkToCreate,
	) -> Result<(), ValueError> {
		let config_json = to_string(&to_create.config).map_err(|e| CatalogError::SinkConfigEncode {
			name: to_create.name.text().to_string(),
			reason: e.to_string(),
		})?;

		let mut row = sink::allocate();
		sink::set_id(&mut row, u64::from(sink));
		sink::set_namespace(&mut row, u64::from(namespace));
		sink::set_name(&mut row, to_create.name.text());
		sink::set_source_namespace(&mut row, u64::from(to_create.source_namespace));
		sink::set_source_name(&mut row, &to_create.source_name);
		sink::set_connector(&mut row, &to_create.connector);
		sink::set_config(&mut row, &config_json);

		let key = SinkKey::new(sink);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_sink_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		sink: SinkId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = sink_namespace::allocate();
		sink_namespace::set_id(&mut row, u64::from(sink));
		sink_namespace::set_name(&mut row, name);
		let key = NamespaceSinkKey::new(namespace, sink);
		txn.set(vec![(key.clone().into(), row.freeze().into())])?;
		Ok(())
	}
}

#[cfg(test)]
pub mod tests;
