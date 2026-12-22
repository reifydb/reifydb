// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackSeriesChangeOperations,
	id::{buffer::SeriesId, object::NamespaceId},
	series::Series,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalSeriesChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackSeriesChangeOperations for AdminTransaction {
	fn track_series_created(&mut self, series: Series) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(series),
			op: OperationType::Create,
		};
		self.changes.add_series_change(change);
		Ok(())
	}

	fn track_series_updated(&mut self, pre: Series, post: Series) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(pre),
			post: Some(post),
			op: OperationType::Update,
		};
		self.changes.add_series_change(change);
		Ok(())
	}

	fn track_series_deleted(&mut self, series: Series) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(series),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_series_change(change);
		Ok(())
	}
}

impl TransactionalSeriesChanges for AdminTransaction {
	fn find_series(&self, id: SeriesId) -> Option<&Series> {
		self.changes.series.find_latest(|series| series.id, id)
	}

	fn find_series_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Series> {
		self.changes.series.find_latest(|series| (series.namespace, series.name.as_str()), (namespace, name))
	}

	fn is_series_deleted(&self, id: SeriesId) -> bool {
		self.changes.series.is_gone(|series| series.id, id)
	}

	fn is_series_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.series.is_gone(|series| (series.namespace, series.name.as_str()), (namespace, name))
	}
}
