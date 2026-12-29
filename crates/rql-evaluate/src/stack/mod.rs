// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem::size_of, sync::Arc};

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
	memory::HeldMemory,
	stack::{
		callee::{Callee, FunctionId},
		captured::{Captured, CapturedVariable},
		infer::Infer,
		own::{own_typed, type_as_any},
		scope::{ScopeKind, Scopes, VariableBinding},
		self_call::refuse_self_call,
	},
};

pub mod callee;
pub mod captured;
mod infer;
pub(crate) mod own;
mod scope;
mod self_call;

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
	pub captured: Captured,
}

pub trait BodyTyper {
	fn query(
		&mut self,
		plan: &QueryPlan,
		variables: &[(String, Variable)],
		functions: &[CompiledFunction],
	) -> Result<RowLayout, ValueError>;

	fn procedure(&mut self, name: &Fragment) -> Result<Option<RowLayout>, ValueError>;

	fn statement(&mut self, instruction: &Instruction) -> ValueError;

	fn untyped_result(&self) -> ValueError {
		internal_error!("the body returns none on every path, so it has no type")
	}

	fn subject(&self) -> Fragment {
		Fragment::internal("udf_infer")
	}

	fn enter(&mut self, _callee: Callee, _call: &Fragment) -> Result<(), ValueError> {
		Ok(())
	}

	fn exit(&mut self) -> Result<(), ValueError> {
		Ok(())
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
	pub captured: Captured,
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
		let (value, field_type) = own_typed(value);
		Variable::Scalar {
			value,
			field_type,
		}
	}

	pub fn typed_scalar(value: Value, field_type: FieldType) -> Self {
		Variable::Scalar {
			value: type_as_any(value),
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
			Variable::Closure(closure) => {
				closure.captured.len() * size_of::<(String, Arc<CapturedVariable>)>()
			}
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

#[derive(Debug, Clone)]
pub struct SymbolTable {
	inner: Arc<SymbolTableInner>,
	memory: HeldMemory,
}

#[derive(Debug, Clone)]
struct SymbolTableInner {
	scopes: Scopes,

	system: HashMap<String, Variable>,

	functions: HashMap<String, DefinedFunction>,
	next_function: usize,

	enums: HashMap<SumTypeId, EnumNames>,
}

#[derive(Debug, Clone)]
struct DefinedFunction {
	id: FunctionId,
	function: CompiledFunction,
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
				inner: ValueType::Enum(self.r#enum.clone()),
			});
		};
		let variant = self
			.variants
			.get(&tag)
			.ok_or_else(|| error!(internal!("tag {} of {} is outside its variants", tag, column)))?;
		Ok(Value::Enum(EnumVariant::new(self.name.clone(), variant.clone()), self.r#enum.clone()))
	}
}

impl SymbolTable {
	pub fn new() -> Self {
		Self::limited(HeldMemory::default())
	}

	pub fn limited(memory: HeldMemory) -> Self {
		Self {
			inner: Arc::new(SymbolTableInner {
				scopes: Scopes::new(),
				system: HashMap::new(),
				functions: HashMap::new(),
				next_function: 0,
				enums: HashMap::new(),
			}),
			memory,
		}
	}

	pub fn memory(&self) -> &HeldMemory {
		&self.memory
	}

	pub fn enter_scope(&mut self) {
		Arc::make_mut(&mut self.inner).scopes.enter(ScopeKind::Block);
	}

	pub fn enter_call_scope(&mut self) {
		Arc::make_mut(&mut self.inner).scopes.enter(ScopeKind::Call(None));
	}

	pub fn enter_call(&mut self, callee: Callee, call: &Fragment) -> Result<(), ValueError> {
		Arc::make_mut(&mut self.inner).scopes.enter_call(callee, call)
	}

	pub fn enter_query_call(&mut self, callee: Callee, call: &Fragment) -> Result<(), ValueError> {
		Arc::make_mut(&mut self.inner).scopes.enter_query_call(callee, call)
	}

	pub fn enter_handler(&mut self, handler: Callee) {
		Arc::make_mut(&mut self.inner).scopes.enter(ScopeKind::Call(Some(handler)));
	}

	pub fn query_depth(&self) -> usize {
		self.inner.scopes.query_depth()
	}

	pub fn callee(&self, name: &Fragment) -> Callee {
		match self.inner.functions.get(name.text()) {
			Some(defined) => Callee::Function {
				id: defined.id,
				name: name.clone(),
			},
			None => Callee::Local(name.clone()),
		}
	}

	pub fn exit_scope(&mut self) -> Result<(), ValueError> {
		match Arc::make_mut(&mut self.inner).scopes.exit() {
			true => Ok(()),
			false => Err(error!(internal!("Cannot exit global scope"))),
		}
	}

	pub fn exit_scope_keeping_new_names(&mut self) -> Result<(), ValueError> {
		match Arc::make_mut(&mut self.inner).scopes.exit_keeping_new_names() {
			true => Ok(()),
			false => Err(error!(internal!("Cannot exit global scope"))),
		}
	}

	pub fn scope_depth(&self) -> usize {
		self.inner.scopes.depth()
	}

	pub fn truncate_scopes(&mut self, depth: usize) {
		if self.inner.scopes.depth() > depth.max(1) {
			Arc::make_mut(&mut self.inner).scopes.truncate(depth.max(1));
		}
	}

	pub fn set(&mut self, name: String, variable: Variable, mutable: bool) -> Result<(), ValueError> {
		self.set_in_current_scope(name, variable, mutable)
	}

	pub fn reassign(&mut self, name: String, variable: Variable) -> Result<(), ValueError> {
		if self.system(&name).is_some() {
			return Err(EvaluateError::VariableIsImmutable {
				name,
			}
			.into());
		}
		let held = self.memory.hold(variable.heap_size());
		match Arc::make_mut(&mut self.inner).scopes.get_mut(&name) {
			Some(binding) if binding.mutable => {
				*binding = VariableBinding {
					variable,
					mutable: true,
					_held: held,
				};
				Ok(())
			}
			Some(_) => Err(EvaluateError::VariableIsImmutable {
				name,
			}
			.into()),
			None => Err(EvaluateError::VariableNotFound {
				name,
			}
			.into()),
		}
	}

	pub fn set_in_current_scope(
		&mut self,
		name: String,
		variable: Variable,
		mutable: bool,
	) -> Result<(), ValueError> {
		let held = self.memory.hold(variable.heap_size());
		Arc::make_mut(&mut self.inner).scopes.declare(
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
		let binding = Arc::make_mut(&mut self.inner).scopes.get_mut(name);
		if let Some(Variable::ForIterator {
			index,
			..
		}) = binding.map(|binding| &mut binding.variable)
		{
			*index += 1;
		}
	}

	pub fn get(&self, name: &str) -> Option<&Variable> {
		self.system(name).or_else(|| self.inner.scopes.get(name).map(|binding| &binding.variable))
	}

	pub fn set_system(&mut self, name: String, variable: Variable) {
		Arc::make_mut(&mut self.inner).system.insert(name, variable);
	}

	pub fn system(&self, name: &str) -> Option<&Variable> {
		self.inner.system.get(name)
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

	pub fn define_function(&mut self, name: String, func: CompiledFunction) -> Result<(), ValueError> {
		self.refuse_self_call(&func)?;
		let inner = Arc::make_mut(&mut self.inner);
		let defined = DefinedFunction {
			id: FunctionId(inner.next_function),
			function: func,
		};
		inner.next_function += 1;
		inner.functions.insert(name, defined);
		Ok(())
	}

	pub(crate) fn refuse_self_call(&self, func: &CompiledFunction) -> Result<(), ValueError> {
		refuse_self_call(func, |name| self.get_function(name))
	}

	pub fn get_function(&self, name: &str) -> Option<&CompiledFunction> {
		self.inner.functions.get(name).map(|defined| &defined.function)
	}

	pub fn function_callable(&self, name: &str) -> Option<Callable> {
		self.get_function(name).map(|func| Callable {
			parameters: func.parameters.clone(),
			body: func.body.clone(),
			captured: HashMap::new(),
			return_type: func.return_type.clone(),
		})
	}

	pub fn resolve_callable(&self, name: &str) -> Option<Callable> {
		if let Some(function) = self.function_callable(name) {
			return Some(function);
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
