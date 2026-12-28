// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod bind;
pub(crate) mod cell;
mod eval;
pub mod row;
pub mod typed;

use std::{collections::HashSet, sync::Arc};

use ethnum::I256;
use reifydb_codec::row::{layout::RowLayout, view::RowSlot};
use reifydb_model::{
	error::diagnostic::query::column_not_found, interface::evaluate::TargetColumn,
	value::arith::context::ArithContext,
};
use reifydb_routine_abi::{Function, Prepared};
use reifydb_rql_expression::{
	Expression, compound::PrefixOperator, constant::AccessObjectExpression, identifier::ColumnObject,
};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error,
	error::{BinaryOp, ValueError},
	fragment::Fragment,
	value::{
		Value,
		constraint::{Constraint, precision::Precision, scale::Scale},
		decimal::arith::ArithOp,
		identity::IdentityId,
		value_type::{
			ValueType,
			field::{FieldType, enum_position, is_sumtype_tag_type},
			type_spec::TypeSpec,
		},
	},
};

use crate::{
	expression::context::EvalContext,
	memory::{Held, HeldMemory},
	tree::{bind::bind, cell::Shape, eval::arith::Arith},
};

pub enum Layout<'a> {
	Row(&'a RowLayout),
	Operands(Vec<(String, FieldType, bool)>),
}

impl<'a> Layout<'a> {
	pub fn of(layout: &'a RowLayout) -> Self {
		Layout::Row(layout)
	}

	pub fn of_operands(operands: Vec<(String, FieldType, bool)>) -> Self {
		Layout::Operands(operands)
	}

	pub(crate) fn is_untyped(&self, index: usize) -> bool {
		match self {
			Layout::Row(layout) => {
				layout.columns().get(index).is_some_and(|column| column.field_type.none_only)
			}
			Layout::Operands(columns) => columns.get(index).is_some_and(|(_, _, untyped)| *untyped),
		}
	}

	fn column(&self, index: usize) -> (&str, &FieldType) {
		match self {
			Layout::Row(layout) => (&layout.columns()[index].name, &layout.columns()[index].field_type),
			Layout::Operands(columns) => (&columns[index].0, &columns[index].1),
		}
	}

	fn position(&self, wanted: &str) -> Option<usize> {
		match self {
			Layout::Row(layout) => layout.position(wanted),
			Layout::Operands(columns) => columns.iter().position(|(name, _, _)| name == wanted),
		}
	}

	pub(crate) fn field(&self, index: usize) -> (String, FieldType) {
		let (name, field_type) = self.column(index);
		(name.to_string(), field_type.clone())
	}

	fn tag_position(&self, wanted: &str) -> Option<usize> {
		match self {
			Layout::Row(layout) => layout.tag_position(wanted),
			Layout::Operands(columns) => enum_position(
				columns.iter().map(|(name, field_type, _)| (name.as_str(), field_type)),
				|name| name == wanted,
			),
		}
	}

	pub fn resolve(&self, name: &str) -> Option<usize> {
		self.position(name).or_else(|| self.tag_position(name))
	}

	pub(crate) fn is_sumtype_tag(&self, index: usize) -> bool {
		is_sumtype_tag_type(self.column(index).1)
	}

	pub(crate) fn access(&self, expr: &AccessObjectExpression) -> Result<usize, ValueError> {
		let source = match &expr.column.object {
			ColumnObject::Qualified {
				name,
				..
			} => name,
			ColumnObject::Alias(alias) => alias,
		};
		let column = expr.column.name.text();
		let qualified_name = format!("{}.{}", source.text(), column);
		let qualified = matches!(&expr.column.object, ColumnObject::Qualified { .. });
		let is_plain = qualified && !column.starts_with('#') && !column.contains('.');
		let wanted = [
			(!qualified_name.starts_with('#')).then_some(qualified_name.as_str()),
			is_plain.then_some(column),
		];
		let first = |find: &dyn Fn(&str) -> Option<usize>| {
			wanted.iter().flatten().filter_map(|name| find(name)).min()
		};
		first(&|name| self.position(name)).or_else(|| first(&|name| self.tag_position(name))).ok_or_else(|| {
			error!(column_not_found(Fragment::derived(qualified_name.as_str(), &expr.column.name)))
		})
	}
}

pub struct Tree {
	pub(crate) root: Node,
	pub(crate) reads: Vec<usize>,
	pub(crate) memory: HeldMemory,
	pub(crate) _held: Vec<Held>,
}

impl Tree {
	pub fn resolve(expression: &Expression, layout: &Layout, ctx: &EvalContext) -> Result<Self, ValueError> {
		bind(expression, layout, ctx)
	}

	pub fn name(&self) -> &str {
		&self.root.field.0
	}

	pub fn field_type(&self) -> Result<FieldType, ValueError> {
		Ok(self.root.field.1.clone())
	}

	pub(crate) fn is_untyped(&self) -> bool {
		self.root.is_untyped()
	}

	pub fn reads(&self) -> &[usize] {
		&self.reads
	}
}

pub(crate) struct Node {
	pub(crate) kind: Kind,
	pub(crate) field: (String, FieldType),
	pub(crate) shape: Shape,
	pub(crate) none: Value,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Logic {
	And,
	Or,
}

pub(crate) enum Compare {
	EnumText,
	Direct,
	Widen(ValueType),
}

pub(crate) enum Members {
	Never,
	EnumText(Vec<String>),
	Target {
		precision: Precision,
		scale: Scale,
		items: Vec<I256>,
	},
	Values {
		target: ValueType,
		items: HashSet<Value>,
	},
}

pub(crate) struct Call {
	pub(crate) function: Arc<dyn Function>,
	pub(crate) args: Vec<Node>,
	pub(crate) fragment: Fragment,
	pub(crate) identity: IdentityId,
	pub(crate) runtime_context: RuntimeContext,
	pub(crate) prepared: Option<Prepared>,
	pub(crate) input_types: Vec<TypeSpec>,
	pub(crate) declared: TypeSpec,
}

pub(crate) enum Kind {
	Slot(RowSlot),
	Constant(Value),
	Arith {
		op: ArithOp,
		how: Arith,
		left: Box<Node>,
		right: Box<Node>,
		arith: ArithContext,
		fragment: Fragment,
	},
	Prefix {
		operator: PrefixOperator,
		inner: Box<Node>,
		fragment: Fragment,
	},
	Not(Box<Node>),
	Logic {
		op: Logic,
		left: Box<Node>,
		right: Box<Node>,
	},
	Xor {
		left: Box<Node>,
		right: Box<Node>,
	},
	Compare {
		op: BinaryOp,
		how: Compare,
		left: Box<Node>,
		right: Box<Node>,
	},
	Between {
		value: Box<Node>,
		lower: Box<Node>,
		upper: Box<Node>,
		targets: (Option<ValueType>, Option<ValueType>),
	},
	Cast {
		inner: Box<Node>,
		to: ValueType,
		constraint: Option<Constraint>,
		target: Option<TargetColumn>,
		fragment: Fragment,
	},
	Widen {
		inner: Box<Node>,
		target: ValueType,
	},
	If {
		arms: Vec<(Node, Node)>,
		otherwise: Option<Box<Node>>,
	},
	AnyOf {
		tests: Vec<Node>,
		negated: bool,
	},
	Member {
		value: Box<Node>,
		members: Members,
		has_none: bool,
		negated: bool,
	},
	Contains {
		value: Box<Node>,
		items: Vec<Node>,
	},
	Construct {
		shape: Construct,
		items: Vec<Item>,
		built: ValueType,
	},
	Projection(Vec<Node>),
	FieldAccess {
		object: Box<Node>,
		field: String,
	},
	IsVariant {
		slot: RowSlot,
		tag: u8,
	},
	Call(Call),
}

pub(crate) enum Item {
	Value(Value),
	Node(Box<Node>),
}

pub(crate) enum Construct {
	Tuple,
	List,
	Record(Vec<String>),
}

#[cfg(test)]
mod tests;
