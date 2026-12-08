// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_core::internal_error;
use reifydb_evaluate::stack::{Variable, field_label, strip_dollar_prefix};
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		value_type::{
			ValueType,
			field::{is_sumtype_tag, to_field},
		},
	},
};

use crate::vm::vm::Vm;

impl<'a> Vm<'a> {
	pub(crate) fn exec_load_var(&mut self, fragment: &Fragment) -> Result<(), ValueError> {
		let name = strip_dollar_prefix(fragment.text());
		match self.symbols.get(name) {
			Some(
				variable @ (Variable::Scalar {
					..
				}
				| Variable::Closure(_)),
			) => {
				let variable = variable.clone();
				self.stack.push(variable);
			}
			Some(Variable::Rows {
				..
			}) => {
				return Err(TypeError::Runtime {
					kind: RuntimeErrorKind::VariableIsDataframe {
						name: name.to_string(),
					},
					message: format!(
						"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
						name
					),
				}
				.into());
			}
			Some(Variable::ForIterator {
				..
			}) => {
				return Err(internal_error!("Cannot load a FOR iterator as a value"));
			}
			None => {
				return Err(TypeError::Runtime {
					kind: RuntimeErrorKind::VariableNotFound {
						fragment: fragment.clone(),
					},
					message: format!("Variable '{}' is not defined", name),
				}
				.into());
			}
		}
		Ok(())
	}

	pub(crate) fn exec_store_var(&mut self, fragment: &Fragment) -> Result<(), ValueError> {
		let name = strip_dollar_prefix(fragment.text());
		let variable = stored(self.stack.pop()?);
		self.symbols.reassign(name.to_string(), variable)?;
		Ok(())
	}

	pub(crate) fn exec_declare_var(&mut self, fragment: &Fragment) -> Result<(), ValueError> {
		let name = strip_dollar_prefix(fragment.text());
		if name == "identity" {
			return Err(TypeError::Runtime {
				kind: RuntimeErrorKind::VariableIsImmutable {
					name: name.to_string(),
				},
				message: "'$identity' is reserved and cannot be declared or shadowed".to_string(),
			}
			.into());
		}
		let variable = stored(self.stack.pop()?);
		self.symbols.set(name.to_string(), variable, true)?;
		Ok(())
	}

	pub(crate) fn exec_field_access(&mut self, object: &Fragment, field: &Fragment) -> Result<(), ValueError> {
		let var_name = strip_dollar_prefix(object.text());
		let field_name = field.text();
		let variable = match self.symbols.get(var_name) {
			Some(Variable::Rows {
				layout,
				rows,
			}) => {
				let row = rows.first();
				match layout.user_columns().find(|column| column.name == field_name) {
					Some(column) => {
						let value = match row {
							Some(row) => row.value(column.slot),
							None => Value::none_of(column_value_type(column)),
						};
						Variable::typed_scalar(value, column.field_type.clone())
					}
					None if let Some(value) = self.enum_field(layout, row, field_name)? => {
						Variable::scalar(value)
					}
					None => {
						let available: Vec<String> =
							layout.user_columns().map(column_label).collect();
						return Err(TypeError::Runtime {
							kind: RuntimeErrorKind::FieldNotFound {
								variable: var_name.to_string(),
								field: field_name.to_string(),
								available,
							},
							message: format!(
								"Field '{}' not found on variable '{}'",
								field_name, var_name
							),
						}
						.into());
					}
				}
			}
			Some(Variable::Scalar {
				..
			})
			| Some(Variable::Closure(_)) => {
				return Err(TypeError::Runtime {
					kind: RuntimeErrorKind::FieldNotFound {
						variable: var_name.to_string(),
						field: field_name.to_string(),
						available: vec![],
					},
					message: format!("Field '{}' not found on variable '{}'", field_name, var_name),
				}
				.into());
			}
			Some(Variable::ForIterator {
				..
			}) => {
				return Err(TypeError::Runtime {
					kind: RuntimeErrorKind::VariableIsDataframe {
						name: var_name.to_string(),
					},
					message: format!(
						"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
						var_name
					),
				}
				.into());
			}
			None => {
				return Err(TypeError::Runtime {
					kind: RuntimeErrorKind::VariableNotFound {
						fragment: object.clone(),
					},
					message: format!("Variable '{}' is not defined", var_name),
				}
				.into());
			}
		};
		self.stack.push(variable);
		Ok(())
	}

	fn enum_field(
		&self,
		layout: &RowLayout,
		row: Option<&Row>,
		field_name: &str,
	) -> Result<Option<Value>, ValueError> {
		let tag_name = format!("{field_name}_tag");
		let Some(column) = layout.columns().iter().find(|column| {
			column.name == tag_name && is_sumtype_tag(&to_field(&column.name, &column.field_type))
		}) else {
			return Ok(None);
		};
		let Some(id) = column.field_type.sumtype else {
			return Ok(None);
		};
		let tag = match row {
			Some(row) => row.value(column.slot),
			None => Value::none_of(ValueType::Uint8),
		};
		self.symbols.enum_variant(id, &tag, &column.name)
	}
}

fn stored(variable: Variable) -> Variable {
	match variable {
		Variable::ForIterator {
			layout,
			rows,
			..
		} => Variable::rows(layout, rows),
		other => other,
	}
}

fn column_label(column: &LayoutColumn) -> String {
	field_label(&to_field(&column.name, &column.field_type))
}

fn column_value_type(column: &LayoutColumn) -> ValueType {
	column.field_type
		.value_type
		.as_ref()
		.map(|value_type| value_type.inner_type().clone())
		.unwrap_or(ValueType::Any)
}
