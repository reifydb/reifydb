// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Deref, sync::Arc};

use reifydb_codec::{result_set::ResultSet, row::layout::RowLayout};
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
	pub result_sets: Vec<ResultSet>,
	pub named_system_columns: Vec<Vec<SystemColumn>>,
	pub error: Option<ValueError>,
	pub origin: Option<ErrorOrigin>,
	pub metrics: ExecutionMetrics,
}

impl ExecutionResult {
	pub fn from_error(error: ValueError) -> Self {
		Self {
			result_sets: vec![],
			named_system_columns: vec![],
			error: Some(error),
			origin: Some(ErrorOrigin::Statement),
			metrics: ExecutionMetrics::default(),
		}
	}

	pub fn strip_unnamed_system_columns(&mut self) -> Result<(), ValueError> {
		if self.result_sets.len() != self.named_system_columns.len() {
			return internal_err!(
				"{} result sets but {} named system column sets; every result set needs exactly one",
				self.result_sets.len(),
				self.named_system_columns.len()
			);
		}
		for (result_set, named) in self.result_sets.iter_mut().zip(&self.named_system_columns) {
			let mut keep = named.clone();
			keep.push(SystemColumn::RowNumbers);
			let kept = result_set
				.layout
				.columns()
				.iter()
				.filter(|column| {
					SystemColumn::from_name(&column.name)
						.is_none_or(|system| keep.contains(&system))
				})
				.cloned()
				.collect();
			result_set.layout = Arc::new(RowLayout::new(kept));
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
	type Target = [ResultSet];

	fn deref(&self) -> &[ResultSet] {
		&self.result_sets
	}
}
