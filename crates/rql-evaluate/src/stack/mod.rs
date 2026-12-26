// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, value_heap_size},
};
use reifydb_model::{internal, internal_error};
use reifydb_rql_plan::{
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
		value_type::{
			ValueType,
			field::{FieldType, is_sumtype_tag_type},
			interned::{TypeEntry, TypeRef},
			type_spec::TypeSpec,
		},
	},
};

use crate::{
	error::EvaluateError,
	expression::context::EvalContext,
	memory::{Held, HeldMemory},
	stack::infer::Infer,
};

mod infer;

pub fn field_label(name: &str, field_type: &FieldType) -> String {
	match is_sumtype_tag_type(field_type) {
		true => name.strip_suffix("_tag").unwrap_or(name).to_string(),
		false => name.to_string(),
	}
}

pub fn strip_dollar_prefix(name: &str) -> &str {
	name.strip_prefix('$').unwrap_or(name)
}

pub fn is_untyped_scalar(value: &Value, field_type: &FieldType) -> bool {
	matches!(
		value,
		Value::None {
			inner: ValueType::Any
		}
	) && field_type.is_optional_any()
}

#[derive(Debug, Clone)]
pub struct ClosureValue {
	pub def: CompiledClosure,
	pub captured: HashMap<String, Variable>,
}

pub trait BodyTyper {
	fn query(&mut self, plan: &QueryPlan, variables: &[(String, Variable)]) -> Result<RowLayout, ValueError>;

	fn procedure(&mut self, name: &Fragment) -> Result<Option<RowLayout>, ValueError>;

	fn statement(&mut self, instruction: &Instruction) -> ValueError;

	fn untyped_result(&self) -> ValueError {
		internal_error!("the body returns none on every path, so it has no type")
	}

	fn subject(&self) -> Fragment {
		Fragment::internal("udf_infer")
	}

	fn widens_integers(&self) -> bool {
		false
	}
}

pub fn widen_integers(left: &TypeSpec, right: &TypeSpec) -> Option<TypeSpec> {
	let optional = left.optional || right.optional;
	let (left, right) = (&left.value_type, &right.value_type);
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
	Some(TypeSpec {
		value_type: wider,
		optional,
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
	arguments: &[TypeSpec],
	ctx: &EvalContext,
	typer: &mut dyn BodyTyper,
) -> Result<TypeSpec, ValueError> {
	Infer::new(ctx, typer).return_type(callable, arguments)
}

#[derive(Debug, Clone)]
pub struct Callable {
	pub parameters: Vec<FunctionParameter>,
	pub body: Arc<[Instruction]>,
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

	pub fn heap_size(&self) -> usize {
		match self {
			Variable::Scalar {
				value,
				..
			} => value_heap_size(value),
			Variable::Rows {
				rows,
				..
			}
			| Variable::ForIterator {
				rows,
				..
			} => rows_heap_size(rows),
			Variable::Closure(closure) => closure.captured.values().map(Variable::heap_size).sum(),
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

pub fn rows_heap_size(rows: &[Row]) -> usize {
	rows.iter().map(Row::charge_size).sum()
}

pub(crate) fn own_type(value: &Value) -> FieldType {
	FieldType {
		optional: value.is_none(),
		..FieldType::from(value.get_type())
	}
}

#[derive(Debug, Clone)]
pub struct SymbolTable {
	inner: Arc<SymbolTableInner>,
	memory: HeldMemory,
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
	r#enum: TypeRef,
	variants: HashMap<u8, String>,
}

impl EnumNames {
	fn variant(&self, tag: Option<u8>, column: &str) -> Result<Value, ValueError> {
		let Some(tag) = tag else {
			return Ok(Value::None {
				inner: ValueType::Enum(self.r#enum),
			});
		};
		let variant = self
			.variants
			.get(&tag)
			.ok_or_else(|| error!(internal!("tag {} of {} is outside its variants", tag, column)))?;
		Ok(Value::Enum(EnumVariant::new(self.name.clone(), variant.clone()), self.r#enum))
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
	_held: Held,
}

impl SymbolTable {
	pub fn new() -> Self {
		Self::limited(HeldMemory::default())
	}

	pub fn limited(memory: HeldMemory) -> Self {
		let global_scope = Scope {
			variables: HashMap::new(),
		};

		Self {
			inner: Arc::new(SymbolTableInner {
				scopes: vec![global_scope],
				functions: HashMap::new(),
				enums: HashMap::new(),
			}),
			memory,
		}
	}

	pub fn memory(&self) -> &HeldMemory {
		&self.memory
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

	pub fn exit_scope_keeping_new_names(&mut self) -> Result<(), ValueError> {
		let inner = Arc::make_mut(&mut self.inner);
		let [.., _, left] = inner.scopes.as_slice() else {
			return Err(error!(internal!("Cannot exit global scope")));
		};
		let new_names: Vec<_> = left
			.variables
			.iter()
			.filter(|(_, binding)| !matches!(binding.variable, Variable::ForIterator { .. }))
			.map(|(name, _)| name.clone())
			.filter(|name| {
				!inner.scopes.iter().rev().skip(1).any(|scope| scope.variables.contains_key(name))
			})
			.collect();
		if let Some(mut left) = inner.scopes.pop()
			&& let Some(outer) = inner.scopes.last_mut()
		{
			outer.variables.extend(new_names.iter().filter_map(|name| left.variables.remove_entry(name)));
		}
		Ok(())
	}

	pub fn scope_depth(&self) -> usize {
		self.inner.scopes.len()
	}

	pub fn truncate_scopes(&mut self, depth: usize) {
		if self.inner.scopes.len() > depth.max(1) {
			Arc::make_mut(&mut self.inner).scopes.truncate(depth.max(1));
		}
	}

	pub fn set(&mut self, name: String, variable: Variable, mutable: bool) -> Result<(), ValueError> {
		self.set_in_current_scope(name, variable, mutable)
	}

	pub fn reassign(&mut self, name: String, variable: Variable) -> Result<(), ValueError> {
		let held = self.memory.hold(variable.heap_size());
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
						_held: held,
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
		let held = self.memory.hold(variable.heap_size());
		let inner = Arc::make_mut(&mut self.inner);
		let current_scope = inner.scopes.last_mut().unwrap();

		current_scope.variables.insert(
			name,
			VariableBinding {
				variable,
				mutable,
				_held: held,
			},
		);
		Ok(())
	}

	pub fn advance_iterator(&mut self, name: &str) {
		let scopes = &mut Arc::make_mut(&mut self.inner).scopes;
		let binding = scopes.iter_mut().rev().find_map(|scope| scope.variables.get_mut(name));
		if let Some(Variable::ForIterator {
			index,
			..
		}) = binding.map(|binding| &mut binding.variable)
		{
			*index += 1;
		}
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
				r#enum: TypeRef::of(TypeEntry::Name(name.clone())),
				name,
				variants,
			},
		);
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
