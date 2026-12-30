// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		flow::{Flow, FlowId},
		id::object::NamespaceId,
	},
	key::{flow::FlowKey, namespace::NamespaceFlowKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::flow::{decode_flow, shape::flow_namespace},
};

impl CatalogStore {
	pub(crate) fn find_flow(rx: &mut Transaction<'_>, id: FlowId) -> Result<Option<Flow>, ValueError> {
		let Some(multi) = rx.get(&[FlowKey::new(id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		Ok(Some(decode_flow(EncodedCatalogRow::view(&multi.bytes))?))
	}

	pub(crate) fn find_flow_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<Flow>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceFlowKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_flow = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let flow_name = flow_namespace::get_name(bytes);
			if name == flow_name {
				found_flow = Some(FlowId(flow_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(flow) = found_flow else {
			return Ok(None);
		};

		Ok(Some(Self::get_flow(rx, flow)?))
	}
}

#[cfg(test)]
pub mod tests;
