// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod batch;
mod bind;
mod cell;
mod eval;
mod field;
pub mod typed;

use std::{collections::HashSet, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{FieldRef, SchemaRef};
use reifydb_codec::row::view::RowSlot;
use reifydb_core::{
	expression::{Expression, compound::PrefixOperator},
	interface::evaluate::TargetColumn,
	value::column::arith::{ArithOp, context::ArithContext},
};
use reifydb_routine_abi::{Function, Prepared};
use reifydb_runtime::{context::RuntimeContext, sync::mutex::Mutex};
use reifydb_value::{
	error::{BinaryOp, Diagnostic, ValueError},
	fragment::Fragment,
	value::{Value, constraint::Constraint, identity::IdentityId, value_type::ValueType},
};

use crate::{
	expression::context::EvalContext,
	tree::{
		batch::{Direct, Spliced, nested},
		bind::{Stop, bind},
		cell::Shape,
		eval::arith::Arith,
		field::{direct_field, spliced_field},
	},
};

pub struct Layout {
	batch: RecordBatch,
}

impl Layout {
	pub fn of(schema: SchemaRef) -> Self {
		Self {
			batch: RecordBatch::new_empty(schema),
		}
	}

	pub(crate) fn batch(&self) -> &RecordBatch {
		&self.batch
	}

	pub(crate) fn field(&self, index: usize) -> &FieldRef {
		&self.batch.schema_ref().fields()[index]
	}
}

pub fn field_of(
	expression: &Expression,
	operator: &'static str,
	layout: &Layout,
	ctx: &EvalContext,
) -> Result<FieldRef, ValueError> {
	match bind(expression, layout, ctx) {
		Ok(tree) => Ok(tree.field().clone()),
		Err(Stop::Error(error)) => Err(error),
		Err(Stop::RowChanging {
			..
		}) => match expression {
			Expression::Call(_) => direct_field(expression, operator, layout, ctx),
			Expression::Alias(alias) if matches!(alias.expression.as_ref(), Expression::Call(_)) => {
				direct_field(expression, operator, layout, ctx)
			}
			_ => spliced_field(expression, operator, layout, ctx),
		},
	}
}

pub struct Tree {
	pub(crate) root: Node,
	pub(crate) reads: Vec<usize>,
}

impl Tree {
	pub fn resolve(expression: &Expression, layout: &Layout, ctx: &EvalContext) -> Result<Self, ValueError> {
		match bind(expression, layout, ctx) {
			Ok(tree) => Ok(tree),
			Err(Stop::Error(error)) => Err(error),
			Err(Stop::RowChanging {
				name,
				fragment,
			}) => Err(nested(name, fragment)),
		}
	}

	pub fn field(&self) -> &FieldRef {
		&self.root.field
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

pub struct ResolvedExpr {
	expression: Expression,
	operator: &'static str,
	state: Mutex<Option<Arc<Ready>>>,
}

pub(crate) struct Ready {
	schema: SchemaRef,
	pub(crate) plan: Plan,
}

pub(crate) enum Plan {
	Tree(Tree),
	Direct(Direct),
	Spliced(Spliced),
	Failed(Box<Diagnostic>),
}

impl ResolvedExpr {
	pub fn new(expression: Expression, operator: &'static str) -> Self {
		Self {
			expression,
			operator,
			state: Mutex::new(None),
		}
	}

	pub fn access_column_name(&self) -> Option<&str> {
		match &self.expression {
			Expression::AccessSource(access) => Some(access.column.name.text()),
			_ => None,
		}
	}

	pub fn evaluate(&self, ctx: &EvalContext) -> Result<(FieldRef, ArrayRef), ValueError> {
		let mut columns = Self::evaluate_each(ctx, &[self])?;
		Ok(columns.remove(0))
	}

	pub fn output_field(&self, ctx: &EvalContext) -> Option<FieldRef> {
		match &self.ready(ctx).plan {
			Plan::Tree(tree) => Some(tree.field().clone()),
			Plan::Direct(_) | Plan::Spliced(_) | Plan::Failed(_) => None,
		}
	}

	pub(crate) fn ready(&self, ctx: &EvalContext) -> Arc<Ready> {
		let schema = ctx.batch.schema();
		let mut state = self.state.lock();
		if let Some(ready) = state.as_ref()
			&& (Arc::ptr_eq(&ready.schema, &schema) || ready.schema == schema)
		{
			return ready.clone();
		}
		let ready = Arc::new(Ready {
			plan: self.plan(ctx, &schema),
			schema,
		});
		if !matches!(ready.plan, Plan::Failed(_)) {
			*state = Some(ready.clone());
		}
		ready
	}

	fn plan(&self, ctx: &EvalContext, schema: &SchemaRef) -> Plan {
		match bind(&self.expression, &Layout::of(schema.clone()), ctx) {
			Ok(tree) => Plan::Tree(tree),
			Err(Stop::Error(error)) => Plan::Failed(error.0),
			Err(Stop::RowChanging {
				..
			}) => {
				let planned = match &self.expression {
					Expression::Call(_) => {
						Direct::new(ctx, self.operator, &self.expression).map(Plan::Direct)
					}
					Expression::Alias(alias)
						if matches!(alias.expression.as_ref(), Expression::Call(_)) =>
					{
						Direct::new(ctx, self.operator, &self.expression).map(Plan::Direct)
					}
					_ => Spliced::new(ctx, self.operator, &self.expression).map(Plan::Spliced),
				};
				match planned {
					Ok(plan) => plan,
					Err(error) => Plan::Failed(error.0),
				}
			}
		}
	}
}
