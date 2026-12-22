// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackWindowedViewGroupChangeOperations, id::object::NamespaceId,
	windowed_view_group::WindowedViewGroup,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalWindowedViewGroupChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackWindowedViewGroupChangeOperations for AdminTransaction {
	fn track_windowed_view_group_created(&mut self, group: WindowedViewGroup) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(group),
			op: OperationType::Create,
		};
		self.changes.add_windowed_view_group_change(change);
		Ok(())
	}

	fn track_windowed_view_group_deleted(&mut self, group: WindowedViewGroup) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(group),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_windowed_view_group_change(change);
		Ok(())
	}
}

impl TransactionalWindowedViewGroupChanges for AdminTransaction {
	fn find_windowed_view_group_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&WindowedViewGroup> {
		self.changes
			.windowed_view_group
			.find_latest(|group| (group.namespace, group.name.as_str()), (namespace, name))
	}

	fn is_windowed_view_group_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes
			.windowed_view_group
			.is_gone(|group| (group.namespace, group.name.as_str()), (namespace, name))
	}
}
