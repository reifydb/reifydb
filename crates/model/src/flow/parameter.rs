// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{Display, Formatter, Result as FmtResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParameterKind {
	Text,
	Bool,
	Integer,
	Number,
	Duration,
	Column,
	List(&'static ParameterKind),
}

impl Display for ParameterKind {
	fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
		match self {
			ParameterKind::Text => f.write_str("text"),
			ParameterKind::Bool => f.write_str("bool"),
			ParameterKind::Integer => f.write_str("integer"),
			ParameterKind::Number => f.write_str("number"),
			ParameterKind::Duration => f.write_str("duration"),
			ParameterKind::Column => f.write_str("column"),
			ParameterKind::List(item) => write!(f, "list of {item}"),
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredParameter {
	pub name: String,
	pub kind: ParameterKind,
	pub required: bool,
	pub description: String,
}
