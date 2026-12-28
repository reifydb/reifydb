// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::Frame,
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
	pub fn from_frame(frame: Frame) -> Option<Self> {
		Some(Self {
			op: frame.op?,
			layout: frame.layout,
			rows: frame.rows,
			numbers: None,
			lease: None,
		})
	}

	pub fn into_frame(self) -> Result<Frame, ValueError> {
		Ok(Frame::new(&self.layout, self.rows)?.with_op(self.op))
	}
}

pub type StagedCommit = Vec<StagedBatch>;
