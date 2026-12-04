// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	authentication::{Authentication, AuthenticationId},
	change::CatalogTrackAuthenticationChangeOperations,
};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{
	change::{Change, OperationType, TransactionalAuthenticationChanges},
	interceptor::authentication::{AuthenticationPostCreateContext, AuthenticationPreDeleteContext},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackAuthenticationChangeOperations for AdminTransaction {
	fn track_authentication_created(&mut self, auth: Authentication) -> Result<(), ValueError> {
		self.interceptors.authentication_post_create.execute(AuthenticationPostCreateContext::new(&auth))?;
		let change = Change {
			pre: None,
			post: Some(auth),
			op: OperationType::Create,
		};
		self.changes.add_authentication_change(change);
		Ok(())
	}

	fn track_authentication_deleted(&mut self, auth: Authentication) -> Result<(), ValueError> {
		self.interceptors.authentication_pre_delete.execute(AuthenticationPreDeleteContext::new(&auth))?;
		let change = Change {
			pre: Some(auth),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_authentication_change(change);
		Ok(())
	}
}

impl TransactionalAuthenticationChanges for AdminTransaction {
	fn find_authentication(&self, id: AuthenticationId) -> Option<&Authentication> {
		for change in self.changes.authentication.iter().rev() {
			if let Some(auth) = &change.post {
				if auth.id == id {
					return Some(auth);
				}
			} else if let Some(auth) = &change.pre
				&& auth.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_authentication_by_identity_and_method(
		&self,
		identity: IdentityId,
		method: &str,
	) -> Option<&Authentication> {
		self.changes.authentication.iter().rev().find_map(|change| {
			change.post.as_ref().filter(|a| a.identity == identity && a.method == method)
		})
	}

	fn is_authentication_deleted(&self, id: AuthenticationId) -> bool {
		self.changes.authentication.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|a| a.id) == Some(id)
		})
	}

	fn is_authentication_deleted_by_identity_and_method(&self, identity: IdentityId, method: &str) -> bool {
		self.changes.authentication.iter().rev().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|a| a.identity == identity && a.method == method)
					.unwrap_or(false)
		})
	}
}
