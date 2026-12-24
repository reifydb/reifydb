// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::query::system_column_reserved;
use reifydb_rql_expression::Expression;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

pub(crate) fn reject_reserved_column_name(name: &Fragment) -> Result<(), ValueError> {
	if name.text().starts_with('#') {
		return_error!(system_column_reserved(name.clone()));
	}
	Ok(())
}

pub(crate) fn reject_reserved_output_names(expressions: &[Expression]) -> Result<(), ValueError> {
	for expression in expressions {
		if let Expression::Alias(alias) = expression {
			reject_reserved_column_name(&alias.alias.0)?;
		}
	}
	Ok(())
}
