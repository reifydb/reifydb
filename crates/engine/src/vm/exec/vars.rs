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
		value_type::{ValueType, field::is_sumtype_tag_type},
	},
};

use crate::vm::vm::Vm;

struct Record<'a> {
	layout: &'a RowLayout,
	row: Option<&'a Row>,
}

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
		let variable = self.pop_stored()?;
		let name = variable_name(fragment);
		self.symbols.reassign(name, variable)?;
		Ok(())
	}

	fn pop_stored(&mut self) -> Result<Variable, ValueError> {
		let popped = self.stack.pop()?;
		let variable = stored(popped);
		Ok(variable)
	}

	pub(crate) fn exec_declare_var(&mut self, fragment: &Fragment) -> Result<(), ValueError> {
		let name = variable_name(fragment);
		check_declarable(&name)?;
		let variable = self.pop_stored()?;
		self.symbols.set(name, variable, true)?;
		Ok(())
	}

	pub(crate) fn exec_field_access(&mut self, object: &Fragment, field: &Fragment) -> Result<(), ValueError> {
		let record = self.accessed_record(object, field)?;
		let variable = self.field_variable(record, object, field)?;
		self.stack.push(variable);
		Ok(())
	}

	fn accessed_record(&self, object: &Fragment, field: &Fragment) -> Result<Record<'_>, ValueError> {
		let var_name = strip_dollar_prefix(object.text());
		let field_name = field.text();
		match self.symbols.get(var_name) {
			Some(Variable::Rows {
				layout,
				rows,
			}) => Ok(Record {
				layout,
				row: rows.first(),
			}),
			Some(Variable::Scalar {
				..
			})
			| Some(Variable::Closure(_)) => Err(TypeError::Runtime {
				kind: RuntimeErrorKind::FieldNotFound {
					variable: var_name.to_string(),
					field: field_name.to_string(),
					available: vec![],
				},
				message: format!("Field '{}' not found on variable '{}'", field_name, var_name),
			}
			.into()),
			Some(Variable::ForIterator {
				..
			}) => Err(TypeError::Runtime {
				kind: RuntimeErrorKind::VariableIsDataframe {
					name: var_name.to_string(),
				},
				message: format!(
					"Variable '{}' contains a dataframe and cannot be used directly in scalar expressions",
					var_name
				),
			}
			.into()),
			None => Err(TypeError::Runtime {
				kind: RuntimeErrorKind::VariableNotFound {
					fragment: object.clone(),
				},
				message: format!("Variable '{}' is not defined", var_name),
			}
			.into()),
		}
	}

	fn field_variable(
		&self,
		record: Record<'_>,
		object: &Fragment,
		field: &Fragment,
	) -> Result<Variable, ValueError> {
		let field_name = field.text();
		let Some(column) = find_user_column(record.layout, field_name) else {
			return self.enum_variable(record, object, field);
		};
		let variable = column_variable(column, record.row);
		Ok(variable)
	}

	fn enum_variable(
		&self,
		record: Record<'_>,
		object: &Fragment,
		field: &Fragment,
	) -> Result<Variable, ValueError> {
		let field_name = field.text();
		let Some(value) = self.enum_field(record.layout, record.row, field_name)? else {
			return fail_on_missing_field(record.layout, object, field);
		};
		let variable = Variable::scalar(value);
		Ok(variable)
	}

	fn enum_field(
		&self,
		layout: &RowLayout,
		row: Option<&Row>,
		field_name: &str,
	) -> Result<Option<Value>, ValueError> {
		let tag_name = format!("{field_name}_tag");
		let Some(column) = layout
			.columns()
			.iter()
			.find(|column| column.name == tag_name && is_sumtype_tag_type(&column.field_type))
		else {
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

fn variable_name(fragment: &Fragment) -> String {
	strip_dollar_prefix(fragment.text()).to_string()
}

fn check_declarable(name: &str) -> Result<(), ValueError> {
	if name == "identity" {
		return Err(TypeError::Runtime {
			kind: RuntimeErrorKind::VariableIsImmutable {
				name: name.to_string(),
			},
			message: "'$identity' is reserved and cannot be declared or shadowed".to_string(),
		}
		.into());
	}
	Ok(())
}

fn find_user_column<'a>(layout: &'a RowLayout, name: &str) -> Option<&'a LayoutColumn> {
	layout.user_columns().find(|column| column.name == name)
}

fn column_variable(column: &LayoutColumn, row: Option<&Row>) -> Variable {
	let value = match row {
		Some(row) => row.value(column.slot),
		None => Value::none_of(column.field_type.value_type.clone()),
	};
	Variable::typed_scalar(value, column.field_type.clone())
}

fn column_label(column: &LayoutColumn) -> String {
	field_label(&column.name, &column.field_type)
}

fn fail_on_missing_field(layout: &RowLayout, object: &Fragment, field: &Fragment) -> Result<Variable, ValueError> {
	let var_name = strip_dollar_prefix(object.text());
	let field_name = field.text();
	let available: Vec<String> = layout.user_columns().map(column_label).collect();
	Err(TypeError::Runtime {
		kind: RuntimeErrorKind::FieldNotFound {
			variable: var_name.to_string(),
			field: field_name.to_string(),
			available,
		},
		message: format!("Field '{}' not found on variable '{}'", field_name, var_name),
	}
	.into())
}
