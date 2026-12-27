// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Deref, sync::Arc};

use reifydb_codec::{frame::Frame, row::layout::RowLayout};
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, system_columns::SystemColumn},
};

use crate::{internal_err, metrics::execution::ExecutionMetrics};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorOrigin {
	Scan,
	Policy,
	Statement,
}

impl ErrorOrigin {
	pub fn above_scan(identity: IdentityId) -> Self {
		match identity.is_privileged() {
			true => ErrorOrigin::Statement,
			false => ErrorOrigin::Policy,
		}
	}
}

#[derive(Debug)]
pub struct ExecutionResult {
	pub frames: Vec<Frame>,
	pub named_system_columns: Vec<Vec<SystemColumn>>,
	pub error: Option<ValueError>,
	pub origin: Option<ErrorOrigin>,
	pub metrics: ExecutionMetrics,
}

impl ExecutionResult {
	pub fn from_error(error: ValueError) -> Self {
		Self {
			frames: vec![],
			named_system_columns: vec![],
			error: Some(error),
			origin: Some(ErrorOrigin::Statement),
			metrics: ExecutionMetrics::default(),
		}
	}

	pub fn strip_unnamed_system_columns(&mut self) -> Result<(), ValueError> {
		if self.frames.len() != self.named_system_columns.len() {
			return internal_err!(
				"{} frames but {} named system column sets; every frame needs exactly one",
				self.frames.len(),
				self.named_system_columns.len()
			);
		}
		for (frame, named) in self.frames.iter_mut().zip(&self.named_system_columns) {
			let mut keep = named.clone();
			keep.push(SystemColumn::RowNumbers);
			let kept = frame
				.layout
				.columns()
				.iter()
				.filter(|column| {
					SystemColumn::from_name(&column.name)
						.is_none_or(|system| keep.contains(&system))
				})
				.cloned()
				.collect();
			frame.layout = Arc::new(RowLayout::new(kept));
		}
		Ok(())
	}

	pub fn is_ok(&self) -> bool {
		self.error.is_none()
	}

	pub fn is_err(&self) -> bool {
		self.error.is_some()
	}

	pub fn check(self) -> Result<Self, ValueError> {
		match self.error {
			Some(e) => Err(e),
			None => Ok(self),
		}
	}
}

impl Deref for ExecutionResult {
	type Target = [Frame];

	fn deref(&self) -> &[Frame] {
		&self.frames
	}
}
