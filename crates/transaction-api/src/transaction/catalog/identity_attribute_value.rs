// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackIdentityAttributeValueChangeOperations,
	identity::{IdentityAttributeId, IdentityAttributeValue},
};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::{
	change::{
		TransactionalIdentityAttributeValueChanges,
		entry::{Change, OperationType},
		history::History,
	},
	interceptor::identity_attribute_value::{
		IdentityAttributeValuePostCreateContext, IdentityAttributeValuePreDeleteContext,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackIdentityAttributeValueChangeOperations for AdminTransaction {
	fn track_identity_attribute_value_created(&mut self, value: IdentityAttributeValue) -> Result<(), ValueError> {
		self.interceptors
			.identity_attribute_value_post_create
			.execute(IdentityAttributeValuePostCreateContext::new(&value))?;
		let change = Change {
			pre: None,
			post: Some(value),
			op: OperationType::Create,
		};
		self.changes.add_identity_attribute_value_change(change);
		Ok(())
	}

	fn track_identity_attribute_value_deleted(&mut self, value: IdentityAttributeValue) -> Result<(), ValueError> {
		self.interceptors
			.identity_attribute_value_pre_delete
			.execute(IdentityAttributeValuePreDeleteContext::new(&value))?;
		let change = Change {
			pre: Some(value),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_identity_attribute_value_change(change);
		Ok(())
	}
}

impl TransactionalIdentityAttributeValueChanges for AdminTransaction {
	fn find_identity_attribute_values_for_identity(&self, identity: IdentityId) -> Vec<&IdentityAttributeValue> {
		self.changes.identity_attribute_value.find_all_latest(
			|value| value.identity,
			identity,
			|value| value.attribute,
		)
	}

	fn find_identity_attribute_values_for_attribute(
		&self,
		attribute: IdentityAttributeId,
	) -> Vec<&IdentityAttributeValue> {
		self.changes.identity_attribute_value.find_all_latest(
			|value| value.attribute,
			attribute,
			|value| value.identity,
		)
	}

	fn is_identity_attribute_value_deleted(&self, identity: IdentityId, attribute: IdentityAttributeId) -> bool {
		self.changes
			.identity_attribute_value
			.is_gone(|value| (value.identity, value.attribute), (identity, attribute))
	}
}
