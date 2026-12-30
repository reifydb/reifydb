// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::object::NamespaceId;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use super::ensure_namespace;
use crate::{cache::CatalogCache, catalog::CatalogImpl};

const STORE_NAMESPACES: [(NamespaceId, &str, &str, NamespaceId); 11] = [
	(
		NamespaceId::SYSTEM_METRIC_STORE_MULTI,
		"system::metric::store::multi",
		"multi",
		NamespaceId::SYSTEM_METRIC_STORE,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_MULTI_COMMIT,
		"system::metric::store::multi::commit",
		"commit",
		NamespaceId::SYSTEM_METRIC_STORE_MULTI,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_MULTI_RANGE,
		"system::metric::store::multi::range",
		"range",
		NamespaceId::SYSTEM_METRIC_STORE_MULTI,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_MULTI_POINT,
		"system::metric::store::multi::point",
		"point",
		NamespaceId::SYSTEM_METRIC_STORE_MULTI,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_MULTI_PERSISTENT,
		"system::metric::store::multi::persistent",
		"persistent",
		NamespaceId::SYSTEM_METRIC_STORE_MULTI,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_MULTI_OBJECT,
		"system::metric::store::multi::object",
		"object",
		NamespaceId::SYSTEM_METRIC_STORE_MULTI,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_SINGLE,
		"system::metric::store::single",
		"single",
		NamespaceId::SYSTEM_METRIC_STORE,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_SINGLE_COMMIT,
		"system::metric::store::single::commit",
		"commit",
		NamespaceId::SYSTEM_METRIC_STORE_SINGLE,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_SINGLE_PERSISTENT,
		"system::metric::store::single::persistent",
		"persistent",
		NamespaceId::SYSTEM_METRIC_STORE_SINGLE,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_OPERATOR,
		"system::metric::store::operator",
		"operator",
		NamespaceId::SYSTEM_METRIC_STORE,
	),
	(
		NamespaceId::SYSTEM_METRIC_STORE_OPERATOR_PERSISTENT,
		"system::metric::store::operator::persistent",
		"persistent",
		NamespaceId::SYSTEM_METRIC_STORE_OPERATOR,
	),
];

pub fn bootstrap_store(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());
	ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_METRIC_STORE,
		"system::metric::store",
		"store",
		NamespaceId::SYSTEM_METRIC,
	)?;

	for (id, path, local_name, parent) in STORE_NAMESPACES {
		ensure_namespace(&catalog_api, &mut *admin, id, path, local_name, parent)?;
	}

	Ok(())
}
