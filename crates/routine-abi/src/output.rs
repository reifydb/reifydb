// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_value::value::value_type::type_spec::TypeSpec;

#[derive(Debug, Clone)]
pub struct ProcedureOutput {
	pub columns: Vec<(String, TypeSpec)>,
	pub rows: Vec<Row>,
}

impl ProcedureOutput {
	pub fn empty() -> Self {
		Self {
			columns: Vec::new(),
			rows: Vec::new(),
		}
	}
}
