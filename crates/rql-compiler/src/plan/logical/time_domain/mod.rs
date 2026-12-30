// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::TimeSource;
use reifydb_rql_plan::error::RqlError;
use reifydb_rql_syntax::ast::ast::create_object::AstTimeDeclaration;
use reifydb_value::{error::ValueError, fragment::Fragment, value::value_type::ValueType};

#[derive(Debug, Default, Clone)]
pub enum TimeDeclaration {
	#[default]
	Undeclared,
	Event {
		column: Fragment,
	},
	Processing,
}

impl From<&AstTimeDeclaration> for TimeDeclaration {
	fn from(ast: &AstTimeDeclaration) -> Self {
		match ast {
			AstTimeDeclaration::Undeclared => TimeDeclaration::Undeclared,
			AstTimeDeclaration::Event {
				column,
				..
			} => TimeDeclaration::Event {
				column: column.to_owned(),
			},
			AstTimeDeclaration::Processing(_) => TimeDeclaration::Processing,
		}
	}
}

pub fn resolve_declared_source_time<'a>(
	declaration: &TimeDeclaration,
	columns: impl IntoIterator<Item = (&'a str, ValueType, bool)>,
) -> Result<TimeSource, ValueError> {
	match declaration {
		TimeDeclaration::Undeclared | TimeDeclaration::Processing => Ok(TimeSource::Processing),
		TimeDeclaration::Event {
			column,
		} => resolve_event_column(column, columns),
	}
}

fn resolve_event_column<'a>(
	column: &Fragment,
	columns: impl IntoIterator<Item = (&'a str, ValueType, bool)>,
) -> Result<TimeSource, ValueError> {
	let name = column.text();
	let mut available = Vec::new();

	for (candidate, value_type, has_dictionary) in columns {
		if candidate == name {
			if value_type != ValueType::DateTime {
				return Err(RqlError::TimePopulatorNotDateTime {
					column: name.to_string(),
					found: value_type,
					fragment: column.clone(),
				}
				.into());
			}
			if has_dictionary {
				return Err(RqlError::TimePopulatorDictionary {
					column: name.to_string(),
					fragment: column.clone(),
				}
				.into());
			}
			return Ok(TimeSource::Event {
				ts: name.to_string(),
			});
		}
		available.push(candidate.to_string());
	}

	Err(RqlError::TimePopulatorUnknownColumn {
		column: name.to_string(),
		available,
		fragment: column.clone(),
	}
	.into())
}

#[cfg(test)]
mod tests;
