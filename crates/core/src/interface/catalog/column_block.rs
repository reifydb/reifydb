// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	value::{Value, datetime::DateTime, partition::Partition},
};
use serde::{Deserialize, Serialize, de};

use crate::{
	interface::catalog::id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
	value::stats::ValueRange,
};

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub enum ColumnBlockKind {
	Series = 1,
}

impl From<ColumnBlockKind> for u8 {
	fn from(kind: ColumnBlockKind) -> Self {
		kind as u8
	}
}

impl TryFrom<u8> for ColumnBlockKind {
	type Error = ValueError;

	fn try_from(value: u8) -> Result<Self, Self::Error> {
		match value {
			1 => Ok(ColumnBlockKind::Series),
			_ => Err(de::Error::custom(format!("invalid ColumnBlockKind value: {value}"))),
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColumnBlockSource {
	Series {
		series_id: SeriesId,
		partition: Option<Partition>,
		start: u64,
		end: u64,
	},
}

impl ColumnBlockSource {
	pub fn kind(&self) -> ColumnBlockKind {
		match self {
			ColumnBlockSource::Series {
				..
			} => ColumnBlockKind::Series,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnBlock {
	pub id: ColumnBlockId,
	pub namespace: NamespaceId,
	pub source: ColumnBlockSource,
	pub row_count: u64,
	pub partition_values: Vec<Value>,
	pub newest_updated_at: DateTime,
	pub stats: Vec<ColumnStats>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnStats {
	pub column: String,
	pub range: ValueRange,
}

impl ColumnBlock {
	pub fn kind(&self) -> ColumnBlockKind {
		self.source.kind()
	}

	pub fn find_stats(&self, column: &str) -> Option<&ValueRange> {
		self.stats.iter().find(|stats| stats.column == column).map(|stats| &stats.range)
	}
}
