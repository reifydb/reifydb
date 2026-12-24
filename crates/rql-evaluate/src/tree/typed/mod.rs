// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod arith;
mod native;

use std::cmp::Ordering;

use reifydb_codec::row::view::{Row, RowSlot};
use reifydb_model::internal_error;
use reifydb_rql_expression::compound::PrefixOperator;
use reifydb_value::{
	error::{BinaryOp, ValueError},
	value::{
		Value,
		blob::Blob,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		duration::Duration,
		identity::IdentityId,
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::ValueType,
	},
};

use crate::tree::{
	Compare, Kind, Logic, Node, Tree,
	cell::Shape,
	eval::arith::Arith,
	typed::{
		arith::{arith, prefix},
		native::{answer, typed_column, typed_constant, typed_direct, whole_of},
	},
};

pub(crate) type Eval<T> = Box<dyn Fn(&Row) -> Result<Option<T>, ValueError> + Send + Sync>;

pub(crate) enum Text {
	Column(RowSlot),
	Constant(Option<String>),
}

impl Text {
	fn get<'a>(&'a self, row: &'a Row) -> Option<&'a str> {
		match self {
			Text::Column(slot) => row.utf8(*slot),
			Text::Constant(text) => text.as_deref(),
		}
	}
}

pub(crate) enum Bytes {
	Column(RowSlot),
	Constant(Option<Blob>),
}

impl Bytes {
	fn get<'a>(&'a self, row: &'a Row) -> Option<&'a [u8]> {
		match self {
			Bytes::Column(slot) => row.blob(*slot),
			Bytes::Constant(blob) => blob.as_ref().map(Blob::as_bytes),
		}
	}
}

pub(crate) enum Typed {
	Bool(Eval<bool>),
	Int8(Eval<i8>),
	Int16(Eval<i16>),
	Int32(Eval<i32>),
	Int64(Eval<i64>),
	Int128(Eval<i128>),
	Uint8(Eval<u8>),
	Uint16(Eval<u16>),
	Uint32(Eval<u32>),
	Uint64(Eval<u64>),
	Uint128(Eval<u128>),
	Float32(Eval<OrderedF32>),
	Float64(Eval<OrderedF64>),
	Decimal(Eval<Decimal>),
	Date(Eval<Date>),
	DateTime(Eval<DateTime>),
	Time(Eval<Time>),
	Duration(Eval<Duration>),
	IdentityId(Eval<IdentityId>),
	Uuid4(Eval<Uuid4>),
	Uuid7(Eval<Uuid7>),
	Utf8(Text),
	Blob(Bytes),
}

pub struct TypedTree {
	root: Typed,
	none: Value,
}

impl TypedTree {
	pub fn eval(&self, row: &Row) -> Result<Value, ValueError> {
		Ok(answer(&self.root, row)?.unwrap_or_else(|| self.none.clone()))
	}
}

impl Tree {
	pub fn typed(&self, slots: &[RowSlot]) -> Option<TypedTree> {
		if slots.len() != self.reads.len() {
			return None;
		}
		Some(TypedTree {
			root: lower(&self.root, slots)?,
			none: self.root.none.clone(),
		})
	}
}

fn declared(node: &Node) -> Option<&ValueType> {
	match &node.shape {
		Shape::Typed(value_type) => Some(value_type),
		Shape::Untyped | Shape::Enum(_) | Shape::Any(_) => None,
	}
}

fn lower(node: &Node, slots: &[RowSlot]) -> Option<Typed> {
	let value_type = declared(node)?;
	match &node.kind {
		Kind::Slot(RowSlot::Overlay(position)) => column(value_type, *slots.get(usize::from(*position))?),
		Kind::Constant(value) => constant(value_type, value),
		Kind::Arith {
			op,
			how: Arith::Scalar(scalar),
			left,
			right,
			arith: context,
			fragment,
		} => arith(*op, scalar, (left, right), context, fragment, slots),
		Kind::Prefix {
			operator: operator @ (PrefixOperator::Minus(_) | PrefixOperator::Plus(_)),
			inner,
			fragment,
		} => prefix(operator, inner, value_type, fragment, slots),
		Kind::Not(inner) => {
			let inner = bool_of(inner, slots)?;
			Some(Typed::Bool(Box::new(move |row: &Row| Ok(inner(row)?.map(|value| !value)))))
		}
		Kind::Logic {
			op,
			left,
			right,
		} => Some(logic(*op, bool_of(left, slots)?, bool_of(right, slots)?)),
		Kind::Xor {
			left,
			right,
		} => {
			let (left, right) = (bool_of(left, slots)?, bool_of(right, slots)?);
			Some(Typed::Bool(Box::new(move |row: &Row| {
				let left = left(row)?;
				let right = right(row)?;
				Ok(match (left, right) {
					(Some(left), Some(right)) => Some(left ^ right),
					_ => None,
				})
			})))
		}
		Kind::Compare {
			op,
			how: Compare::Direct,
			left,
			right,
			..
		} => direct(op.clone(), lower(left, slots)?, lower(right, slots)?),
		Kind::Compare {
			op,
			how: Compare::Widen(_),
			left,
			right,
			..
		} => whole(op.clone(), lower(left, slots)?, lower(right, slots)?),
		_ => None,
	}
}

fn column(value_type: &ValueType, slot: RowSlot) -> Option<Typed> {
	match value_type {
		ValueType::Utf8 => Some(Typed::Utf8(Text::Column(slot))),
		ValueType::Blob => Some(Typed::Blob(Bytes::Column(slot))),
		value_type => typed_column(value_type, slot),
	}
}

fn constant(value_type: &ValueType, value: &Value) -> Option<Typed> {
	match (value_type, value) {
		(ValueType::Utf8, Value::Utf8(text)) => Some(Typed::Utf8(Text::Constant(Some(text.clone())))),
		(
			ValueType::Utf8,
			Value::None {
				..
			},
		) => Some(Typed::Utf8(Text::Constant(None))),
		(ValueType::Utf8, _) => None,
		(ValueType::Blob, Value::Blob(blob)) => Some(Typed::Blob(Bytes::Constant(Some(blob.clone())))),
		(
			ValueType::Blob,
			Value::None {
				..
			},
		) => Some(Typed::Blob(Bytes::Constant(None))),
		(ValueType::Blob, _) => None,
		(value_type, value) => typed_constant(value_type, value),
	}
}

fn bool_of(node: &Node, slots: &[RowSlot]) -> Option<Eval<bool>> {
	match lower(node, slots)? {
		Typed::Bool(eval) => Some(eval),
		_ => None,
	}
}

fn logic(op: Logic, left: Eval<bool>, right: Eval<bool>) -> Typed {
	let decides = matches!(op, Logic::Or);
	Typed::Bool(Box::new(move |row: &Row| {
		let left = left(row)?;
		if left == Some(decides) {
			return Ok(Some(decides));
		}
		let right = right(row)?;
		Ok(match (left, right) {
			(_, Some(right)) if right == decides => Some(decides),
			(Some(_), Some(_)) => Some(!decides),
			_ => None,
		})
	}))
}

fn ordered(op: &BinaryOp, order: Ordering) -> Result<bool, ValueError> {
	Ok(match op {
		BinaryOp::Equal => order.is_eq(),
		BinaryOp::NotEqual => order.is_ne(),
		BinaryOp::LessThan => order.is_lt(),
		BinaryOp::LessThanEqual => order.is_le(),
		BinaryOp::GreaterThan => order.is_gt(),
		BinaryOp::GreaterThanEqual => order.is_ge(),
		other => return Err(internal_error!("{:?} is not a comparison", other)),
	})
}

fn compared<T: PartialEq + Ord + ?Sized>(op: &BinaryOp, left: &T, right: &T) -> Result<bool, ValueError> {
	match op {
		BinaryOp::Equal => Ok(left == right),
		BinaryOp::NotEqual => Ok(left != right),
		op => ordered(op, left.cmp(right)),
	}
}

fn direct(op: BinaryOp, left: Typed, right: Typed) -> Option<Typed> {
	match (left, right) {
		(Typed::Utf8(left), Typed::Utf8(right)) => {
			Some(Typed::Bool(Box::new(move |row: &Row| match (left.get(row), right.get(row)) {
				(Some(left), Some(right)) => Ok(Some(compared(&op, left, right)?)),
				_ => Ok(None),
			})))
		}
		(Typed::Blob(left), Typed::Blob(right)) => {
			Some(Typed::Bool(Box::new(move |row: &Row| match (left.get(row), right.get(row)) {
				(Some(left), Some(right)) => Ok(Some(compared(&op, left, right)?)),
				_ => Ok(None),
			})))
		}
		(left, right) => typed_direct(op, left, right),
	}
}

fn whole(op: BinaryOp, left: Typed, right: Typed) -> Option<Typed> {
	let left = whole_of(left)?;
	let right = whole_of(right)?;
	Some(Typed::Bool(Box::new(move |row: &Row| {
		let left = left(row)?;
		let right = right(row)?;
		match (left, right) {
			(Some(left), Some(right)) => Ok(Some(ordered(&op, left.order(&right))?)),
			_ => Ok(None),
		}
	})))
}

#[cfg(test)]
mod tests;
