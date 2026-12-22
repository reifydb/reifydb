// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{change::CatalogTrackIdentityChangeOperations, identity::Identity};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{
	change::{
		TransactionalIdentityChanges,
		entry::{Change, OperationType},
		history::History,
	},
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
		self.changes.identity.find_latest(|identity| identity.id, id)
	}

	fn find_identity_by_name(&self, name: &str) -> Option<&Identity> {
		self.changes.identity.find_latest(|identity| identity.name.as_str(), name)
	}

	fn is_identity_deleted(&self, id: IdentityId) -> bool {
		self.changes.identity.is_gone(|identity| identity.id, id)
	}

	fn is_identity_name_vacated(&self, name: &str) -> bool {
		self.changes.identity.is_gone(|identity| identity.name.as_str(), name)
	}
}
