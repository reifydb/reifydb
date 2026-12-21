// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use serde::{Deserialize, Serialize};

use crate::{
	common::TimeSource,
	interface::catalog::{
		column::Column,
		id::object::{NamespaceId, TableId},
		key::PrimaryKey,
		partition::PartitionColumn,
	},
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Table {
	pub id: TableId,
	pub namespace: NamespaceId,
	pub name: String,
	pub columns: Vec<Column>,
	pub row_shape: RowShapeId,
	pub primary_key: Option<PrimaryKey>,
	pub partition_by: Vec<PartitionColumn>,
	pub time: TimeSource,
}

impl Table {
	pub fn name(&self) -> &str {
		&self.name
	}
}
