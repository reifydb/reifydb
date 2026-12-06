// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt8Array};
use arrow_schema::{Field, FieldRef};
use reifydb_core::{
	internal,
	value::batch::{scalar::is_scalar, single_row},
};
use reifydb_rql::{
	instruction::{CompiledClosure, CompiledFunction, Instruction},
	nodes::FunctionParameter,
};
use reifydb_value::{
	error,
	error::ValueError,
	value::{
		Value,
		constraint::TypeConstraint,
		enum_variant::EnumVariant,
		sumtype::SumTypeId,
		system_columns::{sumtype_tag_index, user_columns},
		value_type::{
			ValueType,
			field::{from_field, is_sumtype_tag},
		},
	},
};

use crate::error::EvaluateError;

pub fn field_label(field: &Field) -> String {
	match is_sumtype_tag(field) {
		true => field.name().strip_suffix("_tag").unwrap_or(field.name()).to_string(),
		false => field.name().clone(),
	}
}

pub fn strip_dollar_prefix(name: &str) -> &str {
	name.strip_prefix('$').unwrap_or(name)
}

#[derive(Debug, Clone)]
pub struct ClosureValue {
	pub def: CompiledClosure,
	pub captured: HashMap<String, Variable>,
}

#[derive(Debug, Clone)]
pub struct Callable {
	pub parameters: Vec<FunctionParameter>,
	pub body: Vec<Instruction>,
	pub captured: HashMap<String, Variable>,
	pub return_type: Option<TypeConstraint>,
}

#[derive(Debug, Clone)]
pub enum Variable {
	Columns {
		batch: RecordBatch,
	},

	ForIterator {
		batch: RecordBatch,
		index: usize,
	},

	Closure(ClosureValue),
}

impl Variable {
	pub fn scalar(value: Value) -> Self {
		Self::scalar_named("value", value)
	}

	pub fn scalar_named(name: &str, value: Value) -> Self {
		Variable::Columns {
			batch: single_row([(name, value)]).expect("one value always forms a one row batch"),
		}
	}

	pub fn columns(batch: RecordBatch) -> Self {
		Variable::Columns {
			batch,
		}
	}

	pub fn is_scalar(&self) -> bool {
		matches!(
			self,
			Variable::Columns { batch } if is_scalar(batch)
		)
	}

	pub fn into_column(self) -> Result<(FieldRef, ArrayRef), ValueError> {
		let batch = match self {
			Variable::Columns {
				batch,
				..
			}
			| Variable::ForIterator {
				batch,
				..
			} => batch,
			Variable::Closure(_) => single_row([("value", Value::none())])?,
		};
		let user: Vec<(&FieldRef, &ArrayRef)> = user_columns(&batch).collect();
		let actual = user.len();
		if let [(field, array)] = user.as_slice() {
			Ok(((*field).clone(), (*array).clone()))
		} else {
			Err(error::TypeError::Runtime {
				kind: error::RuntimeErrorKind::ExpectedSingleColumn {
					actual,
				},
				message: format!("Expected a single column but got {}", actual),
			}
			.into())
		}
	}
}

#[derive(Debug, Clone)]
pub struct SymbolTable {
	inner: Arc<SymbolTableInner>,
}

#[derive(Debug, Clone)]
struct SymbolTableInner {
	scopes: Vec<Scope>,

	functions: HashMap<String, CompiledFunction>,

	enums: HashMap<SumTypeId, EnumNames>,
}

#[derive(Debug, Clone)]
struct EnumNames {
	name: String,
	variants: HashMap<u8, String>,
}

#[derive(Debug, Clone)]
struct Scope {
	variables: HashMap<String, VariableBinding>,
}

#[derive(Debug, Clone)]
struct VariableBinding {
	variable: Variable,
	mutable: bool,
}

impl SymbolTable {
	pub fn new() -> Self {
		let global_scope = Scope {
			variables: HashMap::new(),
		};

		Self {
			inner: Arc::new(SymbolTableInner {
				scopes: vec![global_scope],
				functions: HashMap::new(),
				enums: HashMap::new(),
			}),
		}
	}

	pub fn enter_scope(&mut self) {
		let new_scope = Scope {
			variables: HashMap::new(),
		};
		Arc::make_mut(&mut self.inner).scopes.push(new_scope);
	}

	pub fn exit_scope(&mut self) -> Result<(), ValueError> {
		if self.inner.scopes.len() <= 1 {
			return Err(error!(internal!("Cannot exit global scope")));
		}
		Arc::make_mut(&mut self.inner).scopes.pop();
		Ok(())
	}

	pub fn set(&mut self, name: String, variable: Variable, mutable: bool) -> Result<(), ValueError> {
		self.set_in_current_scope(name, variable, mutable)
	}

	pub fn reassign(&mut self, name: String, variable: Variable) -> Result<(), ValueError> {
		let inner = Arc::make_mut(&mut self.inner);

		for scope in inner.scopes.iter_mut().rev() {
			if let Some(existing) = scope.variables.get(&name) {
				if !existing.mutable {
					return Err(EvaluateError::VariableIsImmutable {
						name: name.clone(),
					}
					.into());
				}
				let mutable = existing.mutable;
				scope.variables.insert(
					name,
					VariableBinding {
						variable,
						mutable,
					},
				);
				return Ok(());
			}
		}

		Err(EvaluateError::VariableNotFound {
			name: name.clone(),
		}
		.into())
	}

	pub fn set_in_current_scope(
		&mut self,
		name: String,
		variable: Variable,
		mutable: bool,
	) -> Result<(), ValueError> {
		let inner = Arc::make_mut(&mut self.inner);
		let current_scope = inner.scopes.last_mut().unwrap();

		current_scope.variables.insert(
			name,
			VariableBinding {
				variable,
				mutable,
			},
		);
		Ok(())
	}

	pub fn get(&self, name: &str) -> Option<&Variable> {
		for scope in self.inner.scopes.iter().rev() {
			if let Some(binding) = scope.variables.get(name) {
				return Some(&binding.variable);
			}
		}
		None
	}

	pub fn has_enum(&self, id: SumTypeId) -> bool {
		self.inner.enums.contains_key(&id)
	}

	pub fn set_enum(&mut self, id: SumTypeId, name: String, variants: HashMap<u8, String>) {
		Arc::make_mut(&mut self.inner).enums.insert(
			id,
			EnumNames {
				name,
				variants,
			},
		);
	}

	pub fn enum_field(&self, batch: &RecordBatch, field: &str) -> Result<Option<Value>, ValueError> {
		let Some(index) = sumtype_tag_index(batch, field) else {
			return Ok(None);
		};
		self.enum_value(batch.schema_ref().field(index), batch.column(index), 0)
	}

	pub fn enum_value(&self, field: &Field, array: &ArrayRef, row: usize) -> Result<Option<Value>, ValueError> {
		let Some(id) = from_field(field)?.sumtype else {
			return Ok(None);
		};
		let Some(names) = self.inner.enums.get(&id) else {
			return Ok(None);
		};
		let tags = array
			.as_any()
			.downcast_ref::<UInt8Array>()
			.ok_or_else(|| error!(internal!("enum tag column {} is not uint64", field.name())))?;
		if tags.is_null(row) {
			return Ok(Some(Value::None {
				inner: ValueType::Enum(names.name.clone()),
			}));
		}
		let tag = tags.value(row);
		let variant = names
			.variants
			.get(&tag)
			.ok_or_else(|| error!(internal!("tag {} of {} is outside its variants", tag, field.name())))?;
		Ok(Some(Value::Enum(EnumVariant::new(names.name.clone(), variant.clone()))))
	}

	pub fn define_function(&mut self, name: String, func: CompiledFunction) {
		Arc::make_mut(&mut self.inner).functions.insert(name, func);
	}

	pub fn get_function(&self, name: &str) -> Option<&CompiledFunction> {
		self.inner.functions.get(name)
	}

	pub fn resolve_callable(&self, name: &str) -> Option<Callable> {
		if let Some(func) = self.get_function(name) {
			return Some(Callable {
				parameters: func.parameters.clone(),
				body: func.body.clone(),
				captured: HashMap::new(),
				return_type: func.return_type.clone(),
			});
		}
		if let Some(Variable::Closure(closure)) = self.get(strip_dollar_prefix(name)) {
			return Some(Callable {
				parameters: closure.def.parameters.clone(),
				body: closure.def.body.clone(),
				captured: closure.captured.clone(),
				return_type: None,
			});
		}
		None
	}
}

impl Default for SymbolTable {
	fn default() -> Self {
		Self::new()
	}
}

#[cfg(test)]
pub mod tests;
