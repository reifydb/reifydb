// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::interface::catalog::{id::object::NamespaceId, namespace::Namespace};
use reifydb_value::error::ValueError;

use crate::store::namespace::shape::namespace;

pub mod create;
pub mod drop;
pub mod find;
pub mod get;
pub mod list;
pub mod shape;
pub mod update;

pub(crate) fn convert_namespace<K>(multi: MultiVersionRow<K>) -> Result<Namespace, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	let id = NamespaceId(namespace::get_id(&bytes));
	let name = namespace::get_name(&bytes).to_string();
	let parent_id = NamespaceId(namespace::get_parent_id(&bytes));
	let grpc = namespace::try_get_grpc(&bytes).map(|s| s.to_string());
	let local_name = namespace::try_get_local_name(&bytes)
		.unwrap_or_else(|| panic!("namespace {id:?} is stored without a local name"))
		.to_string();

	Ok(if let Some(address) = grpc {
		let token = namespace::try_get_token(&bytes).map(|s| s.to_string());
		Namespace::Remote {
			id,
			name,
			local_name,
			parent_id,
			address,
			token,
		}
	} else {
		Namespace::Local {
			id,
			name,
			local_name,
			parent_id,
		}
	})
}
