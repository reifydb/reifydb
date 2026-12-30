// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::flow::parameter::{DeclaredParameter, ParameterKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperatorParameter {
	pub name: &'static str,
	pub kind: ParameterKind,
	pub required: bool,
	pub description: &'static str,
}

impl From<&OperatorParameter> for DeclaredParameter {
	fn from(parameter: &OperatorParameter) -> Self {
		Self {
			name: parameter.name.to_string(),
			kind: parameter.kind,
			required: parameter.required,
			description: parameter.description.to_string(),
		}
	}
}
