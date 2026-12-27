// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::number_descriptor::NumberOutOfRangeDescriptor, value::value_type::type_spec::TypeSpec};

use crate::interface::{
	catalog::{column::Column, property::ColumnPropertyKind},
	resolved::column::{ResolvedColumn, resolved_column_to_number_descriptor},
};

#[derive(Debug, Clone)]
pub enum TargetColumn {
	Resolved(ResolvedColumn),

	Partial {
		source_name: Option<String>,
		column_name: Option<String>,
		column_type: TypeSpec,
		properties: Vec<ColumnPropertyKind>,
	},
}

impl TargetColumn {
	pub fn of_column(source_name: Option<String>, column: &Column) -> Self {
		TargetColumn::Partial {
			source_name,
			column_name: Some(column.name.clone()),
			column_type: TypeSpec {
				value_type: column.constraint.get_type(),
				optional: column.constraint.is_optional(),
			},
			properties: column.properties.iter().map(|p| p.property.clone()).collect(),
		}
	}

	pub fn column_type(&self) -> TypeSpec {
		match self {
			TargetColumn::Resolved(col) => TypeSpec {
				value_type: col.column_type(),
				optional: col.type_constraint().is_optional(),
			},
			TargetColumn::Partial {
				column_type,
				..
			} => column_type.clone(),
		}
	}

	pub fn properties(&self) -> Vec<ColumnPropertyKind> {
		match self {
			TargetColumn::Resolved(col) => col.properties(),
			TargetColumn::Partial {
				properties,
				..
			} => properties.clone(),
		}
	}

	pub fn to_number_descriptor(&self) -> Option<NumberOutOfRangeDescriptor> {
		match self {
			TargetColumn::Resolved(col) => Some(resolved_column_to_number_descriptor(col)),
			TargetColumn::Partial {
				column_type,
				source_name,
				column_name,
				..
			} => {
				if source_name.is_some() || column_name.is_some() {
					Some(NumberOutOfRangeDescriptor {
						namespace: None,
						table: source_name.clone(),
						column: column_name.clone(),
						column_type: Some(column_type.value_type.clone()),
					})
				} else {
					None
				}
			}
		}
	}
}
