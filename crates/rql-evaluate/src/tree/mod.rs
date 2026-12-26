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
		system_columns::SystemColumn,
		value_type::{
			ValueType,
			field::{FieldType, is_sumtype_tag_type},
			type_spec::TypeSpec,
		},
	},
};

use crate::{
	expression::context::EvalContext,
	memory::{Held, HeldMemory},
	tree::{bind::bind, cell::Shape, eval::arith::Arith},
};

pub struct Layout {
	columns: Vec<(String, FieldType)>,
	untyped: Vec<bool>,
}

impl Layout {
	pub fn of(layout: &RowLayout) -> Self {
		Self::of_columns(
			layout.columns()
				.iter()
				.map(|column| (column.name.clone(), column.field_type.clone()))
				.collect(),
		)
	}

	pub(crate) fn of_columns(columns: Vec<(String, FieldType)>) -> Self {
		Self {
			untyped: columns.iter().map(|(_, field_type)| field_type.none_only).collect(),
			columns,
		}
	}

	pub fn of_operands(operands: Vec<(String, FieldType, bool)>) -> Self {
		let (columns, untyped) =
			operands.into_iter().map(|(name, field_type, untyped)| ((name, field_type), untyped)).unzip();
		Self {
			columns,
			untyped,
		}
	}

	pub(crate) fn is_untyped(&self, index: usize) -> bool {
		self.untyped.get(index).copied().unwrap_or(false)
	}

	pub(crate) fn field(&self, index: usize) -> (String, FieldType) {
		self.columns[index].clone()
	}

	pub fn resolve(&self, name: &str) -> Option<usize> {
		let bare = name.strip_prefix('#').unwrap_or(name);
		SystemColumn::ALL
			.into_iter()
			.find(|column| &column.name()[1..] == bare)
			.and_then(|column| self.index_of(column.name()))
			.or_else(|| self.index_of(name))
			.or_else(|| self.sumtype_tag_index(name))
	}

	pub(crate) fn is_sumtype_tag(&self, index: usize) -> bool {
		is_sumtype_tag_type(&self.columns[index].1)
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
		self.columns
			.iter()
			.position(|(name, _)| {
				!name.starts_with('#')
					&& (*name == qualified_name
						|| (qualified && name == column && !name.contains('.')))
			})
			.ok_or_else(|| {
				error!(column_not_found(Fragment::derived(qualified_name.as_str(), &expr.column.name)))
			})
	}

	fn index_of(&self, name: &str) -> Option<usize> {
		self.columns.iter().position(|(column, _)| column == name)
	}

	fn sumtype_tag_index(&self, name: &str) -> Option<usize> {
		let tag = format!("{name}_tag");
		self.columns.iter().position(|(column, _)| *column == tag).filter(|index| self.is_sumtype_tag(*index))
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
		items: Vec<Node>,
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

pub(crate) enum Construct {
	Tuple,
	List,
	Record(Vec<String>),
}
