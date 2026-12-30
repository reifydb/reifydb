// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackIdentityAttributeChangeOperations,
	identity::{IdentityAttribute, IdentityAttributeId},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalIdentityAttributeChanges,
		entry::{Change, OperationType},
		history::History,
	},
	interceptor::identity_attribute::{IdentityAttributePostCreateContext, IdentityAttributePreDeleteContext},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackIdentityAttributeChangeOperations for AdminTransaction {
	fn track_identity_attribute_created(&mut self, attribute: IdentityAttribute) -> Result<(), ValueError> {
		self.interceptors
			.identity_attribute_post_create
			.execute(IdentityAttributePostCreateContext::new(&attribute))?;
		let change = Change {
			pre: None,
			post: Some(attribute),
			op: OperationType::Create,
		};
		self.changes.add_identity_attribute_change(change);
		Ok(())
	}

	fn track_identity_attribute_deleted(&mut self, attribute: IdentityAttribute) -> Result<(), ValueError> {
		self.interceptors
			.identity_attribute_pre_delete
			.execute(IdentityAttributePreDeleteContext::new(&attribute))?;
		let change = Change {
			pre: Some(attribute),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_identity_attribute_change(change);
		Ok(())
	}
}

impl TransactionalIdentityAttributeChanges for AdminTransaction {
	fn find_identity_attribute_by_name(&self, name: &str) -> Option<&IdentityAttribute> {
		self.changes.identity_attribute.find_latest(|attribute| attribute.name.as_str(), name)
	}

	fn is_identity_attribute_deleted(&self, id: IdentityAttributeId) -> bool {
		self.changes.identity_attribute.is_gone(|attribute| attribute.id, id)
	}

	fn is_identity_attribute_deleted_by_name(&self, name: &str) -> bool {
		self.changes.identity_attribute.is_gone(|attribute| attribute.name.as_str(), name)
	}
}
