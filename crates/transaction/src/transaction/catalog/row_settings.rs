// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{change::CatalogTrackRowSettingsChangeOperations, storage::StorageId},
	row::RowSettings,
};
use reifydb_value::error::ValueError;

use crate::{
	change::entry::{Change, OperationType},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackRowSettingsChangeOperations for AdminTransaction {
	fn track_row_settings_created(&mut self, storage: StorageId, settings: RowSettings) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some((storage, settings)),
			op: OperationType::Create,
		};
		self.changes.add_row_settings_change(change);
		Ok(())
	}

	fn track_row_settings_deleted(&mut self, storage: StorageId, settings: RowSettings) -> Result<(), ValueError> {
		let change = Change {
			pre: Some((storage, settings)),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_row_settings_change(change);
		Ok(())
	}
}
