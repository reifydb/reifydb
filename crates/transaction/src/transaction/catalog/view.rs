// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackViewChangeOperations,
	id::object::{NamespaceId, ViewId},
	view::View,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalViewChanges, history::History},
	interceptor::view::{ViewPostCreateContext, ViewPreDeleteContext},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackViewChangeOperations for AdminTransaction {
	fn track_view_created(&mut self, view: View) -> Result<(), ValueError> {
		self.interceptors.view_post_create.execute(ViewPostCreateContext::new(&view))?;
		let change = Change {
			pre: None,
			post: Some(view),
			op: OperationType::Create,
		};
		self.changes.add_view_change(change);
		Ok(())
	}

	fn track_view_deleted(&mut self, view: View) -> Result<(), ValueError> {
		self.interceptors.view_pre_delete.execute(ViewPreDeleteContext::new(&view))?;
		let change = Change {
			pre: Some(view),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_view_change(change);
		Ok(())
	}
}

impl TransactionalViewChanges for AdminTransaction {
	fn find_view(&self, id: ViewId) -> Option<&View> {
		self.changes.view.find_latest(View::id, id)
	}

	fn find_view_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&View> {
		self.changes.view.find_latest(|view| (view.namespace(), view.name()), (namespace, name))
	}

	fn is_view_deleted(&self, id: ViewId) -> bool {
		self.changes.view.is_gone(View::id, id)
	}

	fn is_view_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.view.is_gone(|view| (view.namespace(), view.name()), (namespace, name))
	}
}
