// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::{
		flow::FlowId,
		id::object::{NamespaceId, WindowedViewGroupId},
		windowed_view_group::WindowedViewGroup,
	},
	key::catalog::object::WindowedViewGroupKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::store::windowed_view_group::shape::{deserialize_members, windowed_view_group};

pub(crate) fn load_windowed_view_groups(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = WindowedViewGroupKey::full_scan();
	let stream = rx.range(range, RangeScope::All, 1024)?;

	for entry in stream {
		let multi = entry?;
		let version = multi.version;
		let group = convert_windowed_view_group(multi)?;
		catalog.set_windowed_view_group(group.id, version, Some(group));
	}

	Ok(())
}

fn convert_windowed_view_group<K>(multi: MultiVersionRow<K>) -> Result<WindowedViewGroup, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	Ok(WindowedViewGroup {
		id: WindowedViewGroupId(windowed_view_group::get_id(&bytes)),
		namespace: NamespaceId(windowed_view_group::get_namespace(&bytes)),
		name: windowed_view_group::get_name(&bytes).to_string(),
		flow: FlowId(windowed_view_group::get_flow(&bytes)),
		members: deserialize_members(&windowed_view_group::get_members(&bytes)),
	})
}

#[cfg(test)]
mod tests;
