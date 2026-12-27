// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::error::Diagnostic;

use crate::execute::ExecuteError;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RqlLength(usize);

impl RqlLength {
	pub const MAX: Self = Self(2 * 1024 * 1024);

	pub fn of<'a>(texts: impl IntoIterator<Item = &'a str>) -> Self {
		Self(texts.into_iter().map(str::len).sum())
	}

	pub const fn bytes(self) -> usize {
		self.0
	}

	pub fn check(self) -> Result<(), ExecuteError> {
		if self <= Self::MAX {
			return Ok(());
		}
		Err(ExecuteError::Engine {
			diagnostic: Arc::new(Diagnostic {
				code: "RQL_TOO_LARGE".to_string(),
				message: format!(
					"the RQL text of one request may have at most {} bytes, this one has {}",
					Self::MAX.bytes(),
					self.bytes()
				),
				help: Some("send large values as params, or split the text into several requests"
					.to_string()),
				..Default::default()
			}),
			rql: String::new(),
		})
	}
}
