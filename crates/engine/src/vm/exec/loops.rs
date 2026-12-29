// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{internal_error, value::cast::cast_value};
use reifydb_rql_evaluate::{stack::Variable, tree::row::overlay_row};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::vm::vm::Vm;

impl Vm {
	pub(crate) fn exec_for_init(&mut self, variable_name: &Fragment) -> Result<(), ValueError> {
		let (layout, rows) = match self.stack.pop()? {
			Variable::Rows {
				layout,
				rows,
			}
			| Variable::ForIterator {
				layout,
				rows,
				..
			} => (layout, rows),
			Variable::Scalar {
				value,
				field_type,
			} => {
				let mut unwrapped = &value;
				while let Value::Any(inner) = unwrapped {
					unwrapped = inner;
				}
				match unwrapped {
					Value::List(items, element) => list_rows(items, TypeSpec::clone(element))?,
					_ => (
						Arc::new(RowLayout::overlay([("value".to_string(), field_type)])?),
						Arc::new(vec![overlay_row([value])]),
					),
				}
			}
			Variable::Closure(_) => {
				return Err(internal_error!("ForInit expects Columns on data stack, got Scalar"));
			}
		};
		let iter_key = format!("__for_{}", variable_name.text());
		self.symbols.set(
			iter_key,
			Variable::ForIterator {
				layout,
				rows,
				index: 0,
			},
			true,
		)?;
		Ok(())
	}

	pub(crate) fn exec_for_next(&mut self, variable_name: &Fragment, end_addr: usize) -> Result<bool, ValueError> {
		let var_name = variable_name.text();
		let clean_name = var_name.strip_prefix('$').unwrap_or(var_name);
		let iter_key = format!("__for_{}", var_name);

		let (layout, rows, index) = match self.symbols.get(&iter_key) {
			Some(Variable::ForIterator {
				layout,
				rows,
				index,
			}) => (layout.clone(), rows.clone(), *index),
			_ => {
				self.ip = end_addr;
				return Ok(true);
			}
		};

		let Some(row) = rows.get(index) else {
			self.ip = end_addr;
			return Ok(true);
		};

		let user: Vec<_> = layout.user_columns().cloned().collect();
		let variable = match user.as_slice() {
			[column] => {
				let value = row.value(column.slot);
				let named = match column.field_type.sumtype {
					Some(id) => self.symbols.enum_variant(id, &value, &column.name)?,
					None => None,
				};
				match named {
					Some(named) => Variable::scalar(named),
					None => Variable::typed_scalar(value, column.field_type.clone()),
				}
			}
			_ => Variable::rows(Arc::new(RowLayout::new(user)), Arc::new(vec![row.clone()])),
		};
		self.symbols.set(clean_name.to_string(), variable, true)?;

		self.symbols.advance_iterator(&iter_key);
		Ok(false)
	}
}

fn list_rows(items: &[Value], element: TypeSpec) -> Result<(Arc<RowLayout>, Arc<Vec<Row>>), ValueError> {
	let element = match items.iter().any(|item| matches!(item, Value::Type(_))) {
		true => TypeSpec {
			value_type: ValueType::Any,
			..element
		},
		false => element,
	};
	let rows = items
		.iter()
		.map(|item| Ok(overlay_row([list_item(item.clone(), &element.value_type)?])))
		.collect::<Result<Vec<_>, ValueError>>()?;
	let field_type = FieldType {
		optional: element.optional,
		..FieldType::from(element.value_type)
	};
	let layout = RowLayout::overlay([("value".to_string(), field_type)])?;
	Ok((Arc::new(layout), Arc::new(rows)))
}

fn list_item(item: Value, element: &ValueType) -> Result<Value, ValueError> {
	match (item, element) {
		(
			Value::None {
				..
			},
			_,
		) => Ok(Value::none_of(element.clone())),
		(item @ Value::Any(_), ValueType::Any) => Ok(item),
		(item, ValueType::Any) => Ok(Value::Any(Box::new(item))),
		(item, _) => cast_value(item.adopt(element)?, element),
	}
}
