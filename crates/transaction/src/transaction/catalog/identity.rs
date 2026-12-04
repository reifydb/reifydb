// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{change::CatalogTrackIdentityChangeOperations, identity::Identity};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{
	change::{Change, OperationType, TransactionalIdentityChanges},
	interceptor::identity::{IdentityPostCreateContext, IdentityPreDeleteContext},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackIdentityChangeOperations for AdminTransaction {
	fn track_identity_created(&mut self, identity: Identity) -> Result<(), ValueError> {
		self.interceptors.identity_post_create.execute(IdentityPostCreateContext::new(&identity))?;
		let change = Change {
			pre: None,
			post: Some(identity),
			op: OperationType::Create,
		};
		self.changes.add_identity_change(change);
		Ok(())
	}

	fn track_identity_updated(&mut self, pre: Identity, post: Identity) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(pre),
			post: Some(post),
			op: OperationType::Update,
		};
		self.changes.add_identity_change(change);
		Ok(())
	}

	fn track_identity_deleted(&mut self, identity: Identity) -> Result<(), ValueError> {
		self.interceptors.identity_pre_delete.execute(IdentityPreDeleteContext::new(&identity))?;
		let change = Change {
			pre: Some(identity),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_identity_change(change);
		Ok(())
	}
}

impl TransactionalIdentityChanges for AdminTransaction {
	fn find_identity(&self, id: IdentityId) -> Option<&Identity> {
		for change in self.changes.identity.iter().rev() {
			if let Some(identity) = &change.post {
				if identity.id == id {
					return Some(identity);
				}
			} else if let Some(identity) = &change.pre
				&& identity.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_identity_by_name(&self, name: &str) -> Option<&Identity> {
		for change in self.changes.identity.iter().rev() {
			if let Some(identity) = &change.post {
				if identity.name == name {
					return Some(identity);
				}
			} else if let Some(identity) = &change.pre
				&& identity.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_identity_deleted(&self, id: IdentityId) -> bool {
		self.changes.identity.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|u| u.id) == Some(id)
		})
	}

	fn is_identity_name_vacated(&self, name: &str) -> bool {
		for change in self.changes.identity.iter().rev() {
			if change.post.as_ref().is_some_and(|identity| identity.name == name) {
				return false;
			}
			if change.pre.as_ref().is_some_and(|identity| identity.name == name) {
				return true;
			}
		}
		false
	}
}
