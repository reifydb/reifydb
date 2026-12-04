// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackSeriesChangeOperations,
	id::{buffer::SeriesId, object::NamespaceId},
	series::Series,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalSeriesChanges},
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
		for change in self.changes.series.iter().rev() {
			if let Some(series) = &change.post
				&& series.id == id
			{
				return Some(series);
			}
			if let Some(series) = &change.pre
				&& series.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_series_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Series> {
		for change in self.changes.series.iter().rev() {
			if let Some(series) = &change.post
				&& series.namespace == namespace
				&& series.name == name
			{
				return Some(series);
			}
			if let Some(series) = &change.pre
				&& series.namespace == namespace
				&& series.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_series_deleted(&self, id: SeriesId) -> bool {
		self.changes.series.iter().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|s| s.id == id).unwrap_or(false)
		})
	}

	fn is_series_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.series.iter().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|s| s.namespace == namespace && s.name == name)
					.unwrap_or(false)
		})
	}
}
