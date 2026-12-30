// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_rql_expression::{
	AliasExpression, Expression,
	compound::{IfExpression, PrefixExpression, PrefixOperator},
	constant::ConstantExpression,
	reference::IdentExpression,
};
use reifydb_rql_syntax::print::expression::display_label;
use reifydb_value::{fragment::Fragment, value::Value};

pub fn fold(expr: &mut Expression) {
	fold_children(expr);
	if let Some(folded) = try_fold(expr) {
		*expr = folded;
	}
}

pub fn fold_projection(expr: &mut Expression) {
	let original = display_label(expr).text().to_string();
	let was_aliased = matches!(expr, Expression::Alias(_));
	fold(expr);
	if was_aliased {
		return;
	}
	let new_label = display_label(expr).text().to_string();
	if new_label == original {
		return;
	}
	let placeholder = Expression::Constant(ConstantExpression::None {
		fragment: Fragment::internal("none"),
	});
	let inner = mem::replace(expr, placeholder);
	*expr = Expression::Alias(AliasExpression {
		alias: IdentExpression(Fragment::internal(original)),
		expression: Box::new(inner),
		fragment: Fragment::internal(""),
	});
}

fn fold_children(expr: &mut Expression) {
	match expr {
		Expression::Add(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::Sub(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::Mul(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::Div(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::Rem(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::Equal(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::NotEqual(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::GreaterThan(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::GreaterThanEqual(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::LessThan(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::LessThanEqual(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::And(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::Or(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::Xor(e) => {
			fold(&mut e.left);
			fold(&mut e.right);
		}
		Expression::Prefix(e) => fold(&mut e.expression),
		Expression::Alias(e) => fold(&mut e.expression),
		Expression::Cast(e) => fold(&mut e.expression),
		Expression::Between(e) => {
			fold(&mut e.value);
			fold(&mut e.lower);
			fold(&mut e.upper);
		}
		Expression::In(e) => {
			fold(&mut e.value);
			fold(&mut e.list);
		}
		Expression::Contains(e) => {
			fold(&mut e.value);
			fold(&mut e.list);
		}
		Expression::Tuple(e) => {
			for child in &mut e.expressions {
				fold(child);
			}
		}
		Expression::List(e) => {
			for child in e.expressions.items_mut() {
				fold(child);
			}
		}
		Expression::Map(e) => {
			for child in &mut e.expressions {
				fold(child);
			}
		}
		Expression::Extend(e) => {
			for child in &mut e.expressions {
				fold(child);
			}
		}
		Expression::Call(e) => {
			for arg in &mut e.args {
				fold(arg);
			}
		}
		Expression::If(e) => {
			fold(&mut e.condition);
			fold(&mut e.then_expr);
			for elif in &mut e.else_ifs {
				fold(&mut elif.condition);
				fold(&mut elif.then_expr);
			}
			if let Some(else_expr) = e.else_expr.as_mut() {
				fold(else_expr);
			}
		}
		Expression::FieldAccess(e) => fold(&mut e.object),
		Expression::IsVariant(e) => fold(&mut e.expression),
		Expression::Record(e) => {
			for (_, value) in &mut e.fields {
				fold(value);
			}
		}
		Expression::Constant(_)
		| Expression::LiftedLiteral(_)
		| Expression::Column(_)
		| Expression::AccessSource(_)
		| Expression::Variable(_)
		| Expression::Parameter(_) => {}
	}
}

fn try_fold(expr: &Expression) -> Option<Expression> {
	match expr {
		Expression::Add(e) => fold_arith(&e.left, &e.right, ArithOp::Add),
		Expression::Sub(e) => fold_arith(&e.left, &e.right, ArithOp::Sub),
		Expression::Mul(e) => fold_arith(&e.left, &e.right, ArithOp::Mul),
		Expression::Div(e) => fold_arith(&e.left, &e.right, ArithOp::Div),
		Expression::Rem(e) => fold_arith(&e.left, &e.right, ArithOp::Rem),
		Expression::Equal(e) => fold_compare(&e.left, &e.right, CmpOp::Eq),
		Expression::NotEqual(e) => fold_compare(&e.left, &e.right, CmpOp::Ne),
		Expression::GreaterThan(e) => fold_compare(&e.left, &e.right, CmpOp::Gt),
		Expression::GreaterThanEqual(e) => fold_compare(&e.left, &e.right, CmpOp::Ge),
		Expression::LessThan(e) => fold_compare(&e.left, &e.right, CmpOp::Lt),
		Expression::LessThanEqual(e) => fold_compare(&e.left, &e.right, CmpOp::Le),
		Expression::And(e) => fold_logic(&e.left, &e.right, LogicOp::And),
		Expression::Or(e) => fold_logic(&e.left, &e.right, LogicOp::Or),
		Expression::Xor(e) => fold_logic(&e.left, &e.right, LogicOp::Xor),
		Expression::Prefix(e) => fold_prefix(e),
		Expression::If(e) => fold_if(e),
		_ => None,
	}
}

#[derive(Copy, Clone)]
enum ArithOp {
	Add,
	Sub,
	Mul,
	Div,
	Rem,
}

#[derive(Copy, Clone)]
enum CmpOp {
	Eq,
	Ne,
	Gt,
	Ge,
	Lt,
	Le,
}

#[derive(Copy, Clone)]
enum LogicOp {
	And,
	Or,
	Xor,
}

fn fold_arith(left: &Expression, right: &Expression, op: ArithOp) -> Option<Expression> {
	let lv = as_constant(left)?.to_value().ok()?;
	let rv = as_constant(right)?.to_value().ok()?;
	let li = value_as_i128(&lv)?;
	let ri = value_as_i128(&rv)?;
	let result = match op {
		ArithOp::Add => li.checked_add(ri)?,
		ArithOp::Sub => li.checked_sub(ri)?,
		ArithOp::Mul => li.checked_mul(ri)?,
		ArithOp::Div => {
			if ri == 0 {
				return None;
			}
			li.checked_div(ri)?
		}
		ArithOp::Rem => {
			if ri == 0 {
				return None;
			}
			li.checked_rem(ri)?
		}
	};
	Some(int_constant(result))
}

fn fold_compare(left: &Expression, right: &Expression, op: CmpOp) -> Option<Expression> {
	let lc = as_constant(left)?;
	let rc = as_constant(right)?;
	if matches!(lc, ConstantExpression::Temporal { .. } | ConstantExpression::Duration { .. })
		|| matches!(rc, ConstantExpression::Temporal { .. } | ConstantExpression::Duration { .. })
	{
		return None;
	}
	let lv = lc.to_value().ok()?;
	let rv = rc.to_value().ok()?;
	let ord = match (&lv, &rv) {
		(Value::Bool(a), Value::Bool(b)) => (*a as u8).cmp(&(*b as u8)),
		(Value::Utf8(a), Value::Utf8(b)) => a.cmp(b),
		_ => {
			let li = value_as_i128(&lv)?;
			let ri = value_as_i128(&rv)?;
			li.cmp(&ri)
		}
	};
	let result = match op {
		CmpOp::Eq => ord.is_eq(),
		CmpOp::Ne => ord.is_ne(),
		CmpOp::Gt => ord.is_gt(),
		CmpOp::Ge => ord.is_ge(),
		CmpOp::Lt => ord.is_lt(),
		CmpOp::Le => ord.is_le(),
	};
	Some(bool_constant(result))
}

fn fold_logic(left: &Expression, right: &Expression, op: LogicOp) -> Option<Expression> {
	let lb = as_bool_constant(left);
	let rb = as_bool_constant(right);
	match (lb, rb, op) {
		(Some(a), Some(b), LogicOp::And) => Some(bool_constant(a && b)),
		(Some(a), Some(b), LogicOp::Or) => Some(bool_constant(a || b)),
		(Some(a), Some(b), LogicOp::Xor) => Some(bool_constant(a != b)),

		(Some(true), _, LogicOp::And) | (Some(false), _, LogicOp::Or) if is_boolean_shape(right) => {
			Some(right.clone())
		}
		(_, Some(true), LogicOp::And) | (_, Some(false), LogicOp::Or) if is_boolean_shape(left) => {
			Some(left.clone())
		}
		_ => None,
	}
}

fn is_boolean_shape(expr: &Expression) -> bool {
	match expr {
		Expression::Equal(_)
		| Expression::NotEqual(_)
		| Expression::LessThan(_)
		| Expression::LessThanEqual(_)
		| Expression::GreaterThan(_)
		| Expression::GreaterThanEqual(_)
		| Expression::And(_)
		| Expression::Or(_)
		| Expression::Xor(_)
		| Expression::Between(_)
		| Expression::In(_) => true,
		Expression::Prefix(prefix) => matches!(prefix.operator, PrefixOperator::Not(_)),
		_ => as_bool_constant(expr).is_some(),
	}
}

fn fold_prefix(e: &PrefixExpression) -> Option<Expression> {
	let v = as_constant(&e.expression)?.to_value().ok()?;
	match (&e.operator, v) {
		(PrefixOperator::Not(_), Value::Bool(b)) => Some(bool_constant(!b)),
		(PrefixOperator::Minus(_), val) => {
			let i = value_as_i128(&val)?;
			let neg = i.checked_neg()?;
			Some(int_constant(neg))
		}
		(PrefixOperator::Plus(_), val) => {
			let i = value_as_i128(&val)?;
			Some(int_constant(i))
		}
		_ => None,
	}
}

fn fold_if(e: &IfExpression) -> Option<Expression> {
	let arms: Vec<bool> = [e.then_expr.as_ref()]
		.into_iter()
		.chain(e.else_ifs.iter().map(|elif| elif.then_expr.as_ref()))
		.map(is_none_literal)
		.chain([e.else_expr.as_deref().is_none_or(is_none_literal)])
		.collect();
	let all_none = arms.iter().all(|none| *none);
	if !all_none && arms.iter().any(|none| *none) {
		return None;
	}
	match as_bool_constant(&e.condition) {
		Some(true) => return Some((*e.then_expr).clone()),
		None => return None,
		Some(false) => {}
	}
	for elif in &e.else_ifs {
		match as_bool_constant(&elif.condition) {
			Some(true) => return Some((*elif.then_expr).clone()),
			Some(false) => continue,
			None => return None,
		}
	}
	Some(match &e.else_expr {
		Some(else_expr) => (**else_expr).clone(),
		None => Expression::Constant(ConstantExpression::None {
			fragment: Fragment::internal("none"),
		}),
	})
}

fn is_none_literal(expr: &Expression) -> bool {
	matches!(as_constant(expr), Some(ConstantExpression::None { .. }))
}

fn as_constant(expr: &Expression) -> Option<&ConstantExpression> {
	match expr {
		Expression::Constant(c) => Some(c),
		Expression::Alias(a) => as_constant(&a.expression),
		_ => None,
	}
}

fn as_bool_constant(expr: &Expression) -> Option<bool> {
	match as_constant(expr)?.to_value().ok()? {
		Value::Bool(b) => Some(b),
		_ => None,
	}
}

fn value_as_i128(v: &Value) -> Option<i128> {
	match v {
		Value::Int8(x) => Some(*x as i128),
		Value::Int16(x) => Some(*x as i128),
		Value::Int32(x) => Some(*x as i128),
		Value::Int64(x) => Some(*x as i128),
		Value::Int128(x) => Some(*x),
		Value::Uint8(x) => Some(*x as i128),
		Value::Uint16(x) => Some(*x as i128),
		Value::Uint32(x) => Some(*x as i128),
		Value::Uint64(x) => Some(*x as i128),
		Value::Uint128(x) if *x <= i128::MAX as u128 => Some(*x as i128),
		_ => None,
	}
}

fn int_constant(v: i128) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(v.to_string()),
	})
}

fn bool_constant(b: bool) -> Expression {
	Expression::Constant(ConstantExpression::Bool {
		fragment: Fragment::internal(if b {
			"true"
		} else {
			"false"
		}),
	})
}

#[cfg(test)]
mod tests;
