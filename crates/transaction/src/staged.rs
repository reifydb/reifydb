// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	result_set::ResultSet,
	row::{layout::RowLayout, view::Row},
};
use reifydb_value::{
	error::ValueError,
	value::{change_op::ChangeOp, row_number::RowNumber},
};

use crate::multi::lease::VersionLeaseGuard;

#[derive(Debug, Clone)]
pub struct StagedBatch {
	pub op: ChangeOp,
	pub layout: Arc<RowLayout>,
	pub rows: Vec<Row>,
	pub numbers: Option<Vec<RowNumber>>,
	pub lease: Option<VersionLeaseGuard>,
}

impl StagedBatch {
	pub fn from_result_set(result_set: ResultSet) -> Option<Self> {
		Some(Self {
			op: result_set.op?,
			layout: result_set.layout,
			rows: result_set.rows.into_vec(),
			numbers: None,
			lease: None,
		})
	}

	pub fn into_result_set(self) -> Result<ResultSet, ValueError> {
		Ok(ResultSet::new(&self.layout, self.rows)?.with_op(self.op))
	}
}

pub type StagedCommit = Vec<StagedBatch>;
