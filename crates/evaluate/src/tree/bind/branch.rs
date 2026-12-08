// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_schema::FieldRef;
use reifydb_core::{
	expression::{Expression, compound::IfExpression, constant::CastExpression, name::display_label},
	interface::catalog::property::ColumnSaturationStrategy,
	internal_error,
	value::column::cast::convert::TargetConvert,
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	value::{
		column_view::ColumnView,
		dictionary::DictionaryId,
		value_type::{
			ValueType,
			field::{FieldType, from_field, to_field},
		},
	},
};

use crate::{
	expression::branch::BranchLayout,
	tree::{
		Kind, Node,
		bind::{Binder, empty_of, typed_field},
	},
};

pub(super) fn shared_dictionary(nodes: &[&Node]) -> Result<Option<DictionaryId>, ValueError> {
	let mut shared = None;
	for node in nodes {
		let Some(dictionary) = from_field(&node.field)?.dictionary_id else {
			return Ok(None);
		};
		if shared.is_some_and(|seen| seen != dictionary) {
			return Ok(None);
		}
		shared = Some(dictionary);
	}
	Ok(shared)
}

pub(super) fn dictionary_field(name: &str, dictionary: DictionaryId, nullable: bool) -> FieldRef {
	let value_type = match nullable {
		true => ValueType::Option(Box::new(ValueType::DictionaryId)),
		false => ValueType::DictionaryId,
	};
	Arc::new(to_field(
		name,
		&FieldType {
			value_type: Some(value_type),
			dictionary_id: Some(dictionary),
			..FieldType::default()
		},
	))
}

type Described = Vec<(String, ValueType, bool)>;

fn branch_layout(
	branches: &[Vec<(FieldRef, bool)>],
	fragment: &Fragment,
) -> Result<(Option<ValueType>, Vec<Option<Diagnostic>>), ValueError> {
	let describe = |(field, untyped): &(FieldRef, bool)| -> Result<(String, ValueType, bool), ValueError> {
		let value_type = match untyped {
			true => ValueType::Any,
			false => match from_field(field)?.value_type {
				Some(value_type) => value_type.inner_type().clone(),
				None => return Err(internal_error!("operand {} has no value type", field.name())),
			},
		};
		Ok((field.name().clone(), value_type, *untyped))
	};
	let described = branches
		.iter()
		.map(|fields| fields.iter().map(describe).collect::<Result<Described, ValueError>>())
		.collect::<Result<Vec<_>, ValueError>>()?;
	let entries =
		|index: usize| described[index].iter().map(|(name, ty, untyped)| (name.as_str(), ty.clone(), *untyped));
	let build = |accepted: &[usize]| -> Result<BranchLayout, ValueError> {
		let mut layout = BranchLayout::new(entries(accepted[0]));
		for &index in &accepted[1..] {
			layout.admit(entries(index), fragment)?;
		}
		Ok(layout)
	};
	let mut accepted = vec![0];
	let mut mismatches = vec![None; described.len()];
	for index in 1..described.len() {
		match build(&accepted)?.admit(entries(index), fragment) {
			Ok(()) => accepted.push(index),
			Err(error) => mismatches[index] = Some(*error.0),
		}
	}
	if accepted.iter().all(|&index| described[index].iter().all(|(_, _, untyped)| *untyped)) {
		return Ok((None, mismatches));
	}
	Ok((Some(build(&accepted)?.types()[0].clone()), mismatches))
}

impl Binder<'_, '_> {
	pub(super) fn cast_field(&self, name: &str, to: &ValueType, input: &Node) -> FieldRef {
		let drops_to_none = matches!(
			TargetConvert {
				target: self.ctx.target.as_ref(),
			}
			.saturation_policy(),
			ColumnSaturationStrategy::None
		);
		typed_field(name, to.inner_type().clone(), input.is_nullable() || to.is_option() || drops_to_none)
	}

	pub(super) fn cast(&mut self, expression: &Expression, cast: &CastExpression) -> Result<Node, ValueError> {
		let inner = self.node(&cast.expression)?;
		let label = display_label(expression);
		let to = cast.to.ty.clone();
		if cast.to.constraint.is_none()
			&& matches!(cast.expression.as_ref(), Expression::Constant(_))
			&& ColumnView::try_from(&empty_of(&inner.field))?.get_type() == to
		{
			return Ok(inner.renamed(label.text())?);
		}
		let field = self.cast_field(label.text(), &to, &inner);
		Ok(Node::new(
			Kind::Cast {
				inner: Box::new(inner),
				to,
				constraint: cast.to.constraint.clone(),
				target: self.ctx.target.clone(),
				fragment: cast.expression.full_fragment_owned(),
			},
			field,
		)?)
	}

	pub(super) fn cast_branch(&self, node: Node, to: &ValueType, fragment: &Fragment) -> Result<Node, ValueError> {
		let field = self.cast_field(node.field.name(), to, &node);
		Node::new(
			Kind::Cast {
				inner: Box::new(node),
				to: to.clone(),
				constraint: None,
				target: self.ctx.target.clone(),
				fragment: fragment.clone(),
			},
			field,
		)
	}

	pub(super) fn conditional(&mut self, e: &IfExpression) -> Result<Node, ValueError> {
		let mut conditions = vec![self.node(&e.condition)?];
		let mut branches = vec![self.node(&e.then_expr)?];
		for else_if in &e.else_ifs {
			conditions.push(self.node(&else_if.condition)?);
			branches.push(self.node(&else_if.then_expr)?);
		}
		let otherwise = match &e.else_expr {
			Some(expr) => Some(self.node(expr)?),
			None => None,
		};

		let name = branches[0].field.name().clone();
		let expressions: Vec<&Expression> = [e.then_expr.as_ref()]
			.into_iter()
			.chain(e.else_ifs.iter().map(|else_if| else_if.then_expr.as_ref()))
			.chain(e.else_expr.as_deref())
			.collect();
		let mut columns = Vec::with_capacity(expressions.len());
		for (node, expression) in branches.iter().chain(otherwise.iter()).zip(&expressions) {
			columns.push(self.branch_columns(expression, node)?);
		}
		let (target, mismatches) = branch_layout(&columns, &e.fragment)?;
		if let Some(diagnostic) = mismatches.iter().flatten().next() {
			return Err(ValueError(Box::new(diagnostic.clone())).into());
		}
		let all: Vec<&Node> = branches.iter().chain(otherwise.iter()).collect();
		let first = all[0].field.clone();
		let dictionary = shared_dictionary(&all)?;

		let Some(target) = target else {
			let field = Arc::new(first.as_ref().clone().with_name(&name));
			return Ok(Node::new(
				Kind::If {
					arms: conditions.into_iter().zip(branches).collect(),
					otherwise: otherwise.map(Box::new),
				},
				field,
			)?);
		};

		let mut shaped = Vec::with_capacity(branches.len());
		for branch in branches {
			shaped.push(self.shape_branch(branch, &target, &e.fragment)?);
		}
		let otherwise = match otherwise {
			Some(node) => Some(Box::new(self.shape_branch(node, &target, &e.fragment)?)),
			None => None,
		};
		let nullable =
			otherwise.is_none() || shaped.iter().chain(otherwise.as_deref()).any(|node| node.is_nullable());
		let field = match dictionary {
			Some(dictionary) if target == ValueType::DictionaryId => {
				dictionary_field(&name, dictionary, nullable)
			}
			_ => typed_field(&name, target, nullable),
		};
		Ok(Node::new(
			Kind::If {
				arms: conditions.into_iter().zip(shaped).collect(),
				otherwise,
			},
			field,
		)?)
	}

	pub(super) fn shape_branch(
		&self,
		node: Node,
		target: &ValueType,
		fragment: &Fragment,
	) -> Result<Node, ValueError> {
		if !node.is_untyped() && node.inner_type()? == *target {
			return Ok(node);
		}
		self.cast_branch(node, target, fragment)
	}

	pub(super) fn branch_columns(
		&mut self,
		expression: &Expression,
		node: &Node,
	) -> Result<Vec<(FieldRef, bool)>, ValueError> {
		let parts = match expression {
			Expression::Map(map) if map.expressions.len() != 1 => &map.expressions,
			Expression::Extend(extend) if extend.expressions.len() != 1 => &extend.expressions,
			_ => return Ok(vec![(node.field.clone(), node.is_untyped())]),
		};
		let mut fields = Vec::with_capacity(parts.len());
		for part in parts {
			let part = self.node(part)?;
			fields.push((part.field.clone(), part.is_untyped()));
		}
		Ok(fields)
	}
}
