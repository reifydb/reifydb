// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::{
		flow::FlowId,
		id::object::{NamespaceId, WindowedViewGroupId},
		windowed_view_group::WindowedViewGroup,
	},
	key::{catalog::object::WindowedViewGroupKey, namespace::NamespaceWindowedViewGroupKey},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::windowed_view_group::shape::{deserialize_members, windowed_view_group, windowed_view_group_namespace},
};

impl CatalogStore {
	pub(crate) fn find_windowed_view_group(
		rx: &mut Transaction<'_>,
		id: WindowedViewGroupId,
	) -> Result<Option<WindowedViewGroup>, ValueError> {
		let Some(multi) = rx.get(&[WindowedViewGroupKey::new(id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::try_from(multi.bytes)?;
		Ok(Some(WindowedViewGroup {
			id: WindowedViewGroupId(windowed_view_group::get_id(&bytes)),
			namespace: NamespaceId(windowed_view_group::get_namespace(&bytes)),
			name: windowed_view_group::get_name(&bytes).to_string(),
			flow: FlowId(windowed_view_group::get_flow(&bytes)),
			members: deserialize_members(&windowed_view_group::get_members(&bytes)),
		}))
	}

	pub(crate) fn find_windowed_view_group_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<WindowedViewGroup>, ValueError> {
		let name = name.as_ref();
		let mut stream =
			rx.range(NamespaceWindowedViewGroupKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_group = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let group_name = windowed_view_group_namespace::get_name(bytes);
			if name == group_name {
				found_group = Some(WindowedViewGroupId(windowed_view_group_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(group) = found_group else {
			return Ok(None);
		};

		Ok(Some(Self::get_windowed_view_group(rx, group)?))
	}
}

#[cfg(test)]
pub mod tests;
