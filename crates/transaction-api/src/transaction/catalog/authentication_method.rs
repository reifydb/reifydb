// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	authentication_method::AuthenticationMethod, change::CatalogTrackAuthenticationMethodChangeOperations,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalAuthenticationMethodChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackAuthenticationMethodChangeOperations for AdminTransaction {
	fn track_authentication_method_created(&mut self, method: AuthenticationMethod) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(method),
			op: OperationType::Create,
		};
		self.changes.add_authentication_method_change(change);
		Ok(())
	}

	fn track_authentication_method_updated(
		&mut self,
		pre: AuthenticationMethod,
		post: AuthenticationMethod,
	) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(pre),
			post: Some(post),
			op: OperationType::Update,
		};
		self.changes.add_authentication_method_change(change);
		Ok(())
	}

	fn track_authentication_method_deleted(&mut self, method: AuthenticationMethod) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(method),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_authentication_method_change(change);
		Ok(())
	}
}

impl TransactionalAuthenticationMethodChanges for AdminTransaction {
	fn find_authentication_method_by_name(&self, name: &str) -> Option<&AuthenticationMethod> {
		self.changes.authentication_method.find_latest(|method| method.name.as_str(), name)
	}

	fn is_authentication_method_deleted_by_name(&self, name: &str) -> bool {
		self.changes.authentication_method.is_gone(|method| method.name.as_str(), name)
	}
}
