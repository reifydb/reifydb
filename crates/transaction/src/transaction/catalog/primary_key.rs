// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackPrimaryKeyChangeOperations, key::PrimaryKey, object::ObjectId,
};
use reifydb_value::error::ValueError;

use crate::{
	change::entry::{Change, OperationType},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackPrimaryKeyChangeOperations for AdminTransaction {
	fn track_primary_key_created(&mut self, object: ObjectId, primary_key: PrimaryKey) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some((object, primary_key)),
			op: OperationType::Create,
		};
		self.changes.add_primary_key_change(change);
		Ok(())
	}

	fn track_primary_key_deleted(&mut self, object: ObjectId, primary_key: PrimaryKey) -> Result<(), ValueError> {
		let change = Change {
			pre: Some((object, primary_key)),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_primary_key_change(change);
		Ok(())
	}
}
