// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
	mem,
};

use crate::{error::Diagnostic, fragment::Fragment};

impl Default for Diagnostic {
	fn default() -> Self {
		Self {
			code: String::new(),
			rql: None,
			message: String::new(),
			column: None,
			fragment: Fragment::None,
			label: None,
			help: None,
			notes: Vec::new(),
			cause: None,
			operator_chain: None,
		}
	}
}

impl Display for Diagnostic {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_fmt(format_args!("{}", self.code))
	}
}

impl Diagnostic {
	pub fn with_rql(&mut self, rql: String) {
		self.rql = Some(rql.clone());
		self.fragment = mem::take(&mut self.fragment).into_statement();

		if let Some(ref mut cause) = self.cause {
			let mut updated_cause = mem::take(cause.as_mut());
			updated_cause.with_rql(rql);
			**cause = updated_cause;
		}
	}

	pub fn with_fragment(&mut self, new_fragment: Fragment) {
		self.fragment = new_fragment;

		if let Some(ref mut cause) = self.cause {
			cause.with_fragment(self.fragment.clone());
		}
	}

	pub fn fragment(&self) -> Option<Fragment> {
		match &self.fragment {
			Fragment::Statement {
				..
			}
			| Fragment::Derived {
				..
			} => Some(self.fragment.clone()),
			_ => None,
		}
	}
}
