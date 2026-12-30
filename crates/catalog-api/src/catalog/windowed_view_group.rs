// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	flow::FlowId,
	id::object::{NamespaceId, ViewId},
	windowed_view_group::WindowedViewGroup,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment};

#[derive(Debug, Clone)]
pub struct WindowedViewGroupToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub flow: FlowId,
	pub members: Vec<ViewId>,
}

pub trait WindowedViewGroupCatalog {
	fn find_windowed_view_group_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<WindowedViewGroup>, ValueError>;

	fn create_windowed_view_group(
		&self,
		txn: &mut AdminTransaction,
		to_create: WindowedViewGroupToCreate,
	) -> Result<WindowedViewGroup, ValueError>;

	fn drop_windowed_view_group(
		&self,
		txn: &mut AdminTransaction,
		group: WindowedViewGroup,
	) -> Result<(), ValueError>;

	fn list_windowed_view_groups_all(
		&self,
		txn: &mut Transaction<'_>,
	) -> Result<Vec<WindowedViewGroup>, ValueError>;
}
