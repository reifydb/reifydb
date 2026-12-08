// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt8Array};
use arrow_schema::{Field, FieldRef, SchemaRef};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::internal;
use reifydb_rql::{
	instruction::{CompiledClosure, CompiledFunction, Instruction},
	nodes::FunctionParameter,
	query::QueryPlan,
};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::TypeConstraint,
		enum_variant::EnumVariant,
		sumtype::SumTypeId,
		system_columns::sumtype_tag_index,
		value_type::{
			ValueType,
			field::{FieldType, from_field, is_sumtype_tag},
		},
	},
};

use crate::{error::EvaluateError, expression::context::EvalContext, stack::infer::Infer};

mod infer;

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

pub trait BodyTyper {
	fn query(&mut self, plan: &QueryPlan, variables: &[(String, Variable)]) -> Result<SchemaRef, ValueError>;

	fn procedure(&mut self, name: &Fragment, arguments: &[FieldRef]) -> Result<Option<SchemaRef>, ValueError>;

	fn statement(&mut self, instruction: &Instruction) -> ValueError;

	fn subject(&self) -> Fragment {
		Fragment::internal("udf_infer")
	}

	fn widens_integers(&self) -> bool {
		false
	}
}

pub fn widen_integers(left: &ValueType, right: &ValueType) -> Option<ValueType> {
	let optional = left.is_option() || right.is_option();
	let (left, right) = (left.inner_type(), right.inner_type());
	let wider = match (integer_width(left), integer_width(right)) {
		_ if left == right => left.clone(),
		(Some((left_signed, left_width)), Some((right_signed, right_width))) if left_signed == right_signed => {
			match left_width >= right_width {
				true => left.clone(),
				false => right.clone(),
			}
		}
		_ => return None,
	};
	Some(match optional {
		true => ValueType::Option(Box::new(wider)),
		false => wider,
	})
}

fn integer_width(value_type: &ValueType) -> Option<(bool, u8)> {
	match value_type {
		ValueType::Int8 => Some((true, 1)),
		ValueType::Int16 => Some((true, 2)),
		ValueType::Int32 => Some((true, 4)),
		ValueType::Int64 => Some((true, 8)),
		ValueType::Int128 => Some((true, 16)),
		ValueType::Uint8 => Some((false, 1)),
		ValueType::Uint16 => Some((false, 2)),
		ValueType::Uint32 => Some((false, 4)),
		ValueType::Uint64 => Some((false, 8)),
		ValueType::Uint128 => Some((false, 16)),
		_ => None,
	}
}

pub fn infer_return_type(
	callable: &Callable,
	arguments: &[ValueType],
	ctx: &EvalContext,
	typer: &mut dyn BodyTyper,
) -> Result<ValueType, ValueError> {
	Infer::new(ctx, typer).return_type(callable, arguments)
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
	Scalar {
		value: Value,
		field_type: FieldType,
	},

	Rows {
		layout: Arc<RowLayout>,
		rows: Arc<Vec<Row>>,
	},

	ForIterator {
		layout: Arc<RowLayout>,
		rows: Arc<Vec<Row>>,
		index: usize,
	},

	Closure(ClosureValue),
}

impl Variable {
	pub fn scalar(value: Value) -> Self {
		let field_type = own_type(&value);
		Variable::Scalar {
			value,
			field_type,
		}
	}

	pub fn typed_scalar(value: Value, field_type: FieldType) -> Self {
		Variable::Scalar {
			value,
			field_type,
		}
	}

	pub fn rows(layout: Arc<RowLayout>, rows: Arc<Vec<Row>>) -> Self {
		Variable::Rows {
			layout,
			rows,
		}
	}

	pub fn as_scalar(&self) -> Option<(&Value, &FieldType)> {
		match self {
			Variable::Scalar {
				value,
				field_type,
			} => Some((value, field_type)),
			_ => None,
		}
	}

	pub fn as_rows(&self) -> Option<(&Arc<RowLayout>, &Arc<Vec<Row>>)> {
		match self {
			Variable::Rows {
				layout,
				rows,
			} => Some((layout, rows)),
			_ => None,
		}
	}
}

fn own_type(value: &Value) -> FieldType {
	match value {
		Value::None {
			inner: ValueType::Any,
		} => FieldType::default(),
		Value::None {
			inner: ValueType::Option(inner),
		} => FieldType::from(ValueType::Option(inner.clone())),
		other => FieldType::from(other.get_type()),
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

impl EnumNames {
	fn variant(&self, tag: Option<u8>, column: &str) -> Result<Value, ValueError> {
		let Some(tag) = tag else {
			return Ok(Value::None {
				inner: ValueType::Enum(self.name.clone()),
			});
		};
		let variant = self
			.variants
			.get(&tag)
			.ok_or_else(|| error!(internal!("tag {} of {} is outside its variants", tag, column)))?;
		Ok(Value::Enum(EnumVariant::new(self.name.clone(), variant.clone())))
	}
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
		let tag = match tags.is_null(row) {
			true => None,
			false => Some(tags.value(row)),
		};
		names.variant(tag, field.name()).map(Some)
	}

	pub fn enum_variant(&self, id: SumTypeId, tag: &Value, column: &str) -> Result<Option<Value>, ValueError> {
		let Some(names) = self.inner.enums.get(&id) else {
			return Ok(None);
		};
		let tag = match tag {
			Value::Uint8(tag) => Some(*tag),
			Value::None {
				..
			} => None,
			other => return Err(error!(internal!("enum tag {:?} of {} is not uint8", other, column))),
		};
		names.variant(tag, column).map(Some)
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
