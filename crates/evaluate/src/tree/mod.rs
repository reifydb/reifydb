// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod bind;
mod cell;
mod eval;
pub mod row;
pub mod typed;

use std::{collections::HashSet, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{FieldRef, Schema};
use reifydb_codec::row::{layout::RowLayout, view::RowSlot};
use reifydb_core::{
	expression::{Expression, compound::PrefixOperator},
	interface::evaluate::TargetColumn,
	value::column::arith::{ArithOp, context::ArithContext},
};
use reifydb_routine_abi::{Function, Prepared};
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::{BinaryOp, ValueError},
	fragment::Fragment,
	value::{
		Value,
		constraint::Constraint,
		identity::IdentityId,
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};

use crate::{
	expression::context::EvalContext,
	tree::{bind::bind, cell::Shape, eval::arith::Arith},
};

pub struct Layout {
	batch: RecordBatch,
}

impl Layout {
	pub fn of(layout: &RowLayout) -> Self {
		Self::of_fields(
			layout.columns().iter().map(|column| Arc::new(to_field(&column.name, &column.field_type))).collect(),
		)
	}

	pub(crate) fn of_fields(fields: Vec<FieldRef>) -> Self {
		Self {
			batch: RecordBatch::new_empty(Arc::new(Schema::new(fields))),
		}
	}

	pub(crate) fn batch(&self) -> &RecordBatch {
		&self.batch
	}

	pub(crate) fn field(&self, index: usize) -> &FieldRef {
		&self.batch.schema_ref().fields()[index]
	}
}

pub struct Tree {
	pub(crate) root: Node,
	pub(crate) reads: Vec<usize>,
}

impl Tree {
	pub fn resolve(expression: &Expression, layout: &Layout, ctx: &EvalContext) -> Result<Self, ValueError> {
		bind(expression, layout, ctx)
	}

	pub(crate) fn field(&self) -> &FieldRef {
		&self.root.field
	}

	pub fn name(&self) -> &str {
		self.root.field.name()
	}

	pub fn field_type(&self) -> Result<FieldType, ValueError> {
		from_field(&self.root.field)
	}

	pub fn reads(&self) -> &[usize] {
		&self.reads
	}
}

pub(crate) struct Node {
	pub(crate) kind: Kind,
	pub(crate) field: FieldRef,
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
	Kernel,
}

pub(crate) enum Members {
	Never,
	EnumText(Vec<String>),
	Target {
		target: Option<ValueType>,
		items: Vec<ArrayRef>,
	},
	Values {
		target: ValueType,
		items: HashSet<Value>,
		has_none: bool,
	},
}

pub(crate) struct Call {
	pub(crate) function: Arc<dyn Function>,
	pub(crate) args: Vec<Node>,
	pub(crate) fragment: Fragment,
	pub(crate) identity: IdentityId,
	pub(crate) runtime_context: RuntimeContext,
	pub(crate) prepared: Option<Prepared>,
	pub(crate) input_types: Vec<ValueType>,
	pub(crate) declared: ValueType,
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
		fragment: Fragment,
	},
	Between {
		value: Box<Node>,
		lower: Box<Node>,
		upper: Box<Node>,
		fragment: Fragment,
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
		fragment: Fragment,
	},
	Construct {
		shape: Construct,
		items: Vec<Node>,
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
