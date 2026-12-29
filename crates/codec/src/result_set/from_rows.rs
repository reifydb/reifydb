// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error,
	fmt::{self, Display, Formatter},
};

use reifydb_value::value::try_from::FromValueError;

use crate::result_set::ResultSet;

#[derive(Debug, Clone)]
pub enum FromRowsError {
	MissingColumn {
		column: String,
		struct_name: &'static str,
	},

	ValueError {
		column: String,
		row: usize,
		error: FromValueError,
	},
}

impl Display for FromRowsError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			FromRowsError::MissingColumn {
				column,
				struct_name,
			} => {
				write!(f, "missing column '{}' required by struct '{}'", column, struct_name)
			}
			FromRowsError::ValueError {
				column,
				row,
				error,
			} => {
				write!(f, "error extracting column '{}' row {}: {}", column, row, error)
			}
		}
	}
}

impl error::Error for FromRowsError {}

pub trait FromRows: Sized {
	fn from_rows(result_set: &ResultSet) -> Result<Vec<Self>, FromRowsError>;
}
