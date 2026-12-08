// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::internal_error;
use reifydb_evaluate::stack::Variable;
use reifydb_value::{error::ValueError, fragment::Fragment, value::Value};

use crate::vm::{instruction::result::result_rows, vm::Vm, volcano::layout::overlay_row};

impl<'a> Vm<'a> {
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
					Value::List(items) => {
						let rows = items.iter().map(|item| vec![item.clone()]).collect();
						match result_rows(&["value"], rows)? {
							Variable::Rows {
								layout,
								rows,
							} => (layout, rows),
							_ => {
								return Err(internal_error!(
									"ForInit list rows are not rows"
								));
							}
						}
					}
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

		self.symbols.reassign(
			iter_key,
			Variable::ForIterator {
				layout,
				rows,
				index: index + 1,
			},
		)?;
		Ok(false)
	}
}
