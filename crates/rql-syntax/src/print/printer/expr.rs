// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use reifydb_value::fragment::{Fragment, StatementColumn};

use super::Printer;
use crate::{
	ast::ast::{
		Ast, AstCast, AstInline,
		column::{AstType, AstTypeParameter},
		control::{AstBlock, AstIf},
		expression::{AstBetween, AstInfix, AstPrefix, AstPrefixOperator, InfixOperator},
		query::AstLiteral,
		token::AstToken,
	},
	print::{BinaryOp, PrefixOp, Side, error::PrintError, precedence::Precedence},
	token::token::{Literal, TokenKind},
};

impl Printer<'_> {
	pub(crate) fn token(&mut self, token: &AstToken) -> Result<(), PrintError> {
		match token.kind {
			TokenKind::Literal(Literal::Text) => self.text(token.fragment.text())?,
			TokenKind::Literal(Literal::Temporal) => {
				self.out.push('@');
				self.out.push_str(token.fragment.text());
			}
			_ => self.out.push_str(token.fragment.text()),
		}
		Ok(())
	}

	pub(crate) fn value<'a>(&self, literal: &'a AstLiteral) -> Result<Cow<'a, Fragment>, PrintError> {
		let own = match literal {
			AstLiteral::Bool(literal) => &literal.fragment,
			AstLiteral::Number(literal) => &literal.fragment,
			AstLiteral::Text(literal) => &literal.fragment,
			AstLiteral::Temporal(literal) => &literal.fragment,
			AstLiteral::Duration(literal) => &literal.fragment,
			AstLiteral::None(literal) => &literal.fragment,
		};
		let Some(index) = literal.lifted() else {
			return Ok(Cow::Borrowed(own));
		};
		let Some(current) = self.lifted.and_then(|lifted| lifted.get(index as usize)) else {
			return Err(PrintError::Unsupported {
				construct: "shared literal without its value",
			});
		};
		Ok(Cow::Owned(match own.text().starts_with('-') {
			true if matches!(literal, AstLiteral::Number(_)) => {
				Fragment::derived(format!("-{}", current.text()), &minus_before(current))
			}
			_ => current.clone(),
		}))
	}

	pub(crate) fn literal(&mut self, literal: &AstLiteral) -> Result<(), PrintError> {
		let value = self.value(literal)?;
		match literal {
			AstLiteral::Bool(_) => self.out.push_str(if value.text().eq_ignore_ascii_case("true") {
				"true"
			} else {
				"false"
			}),
			AstLiteral::Number(_) | AstLiteral::Duration(_) => self.out.push_str(value.text()),
			AstLiteral::Temporal(_) => {
				self.out.push('@');
				self.out.push_str(value.text());
			}
			AstLiteral::Text(_) => self.text(value.text())?,
			AstLiteral::None(_) => self.out.push_str("none"),
		}
		Ok(())
	}

	pub(crate) fn between(&mut self, between: &AstBetween) -> Result<(), PrintError> {
		self.node(&between.value, Precedence::Comparison, Side::Left)?;
		self.out.push_str(" between ");
		self.node(&between.lower, Precedence::Comparison, Side::Right)?;
		self.out.push_str(" and ");
		self.node(&between.upper, Precedence::Comparison, Side::Right)
	}

	pub(crate) fn cast(&mut self, cast: &AstCast) -> Result<(), PrintError> {
		self.out.push_str("cast(");
		self.node(&cast.expression, Precedence::None, Side::Left)?;
		self.out.push_str(", ");
		self.ty(&cast.ty)?;
		self.out.push(')');
		Ok(())
	}

	fn ty(&mut self, ty: &AstType) -> Result<(), PrintError> {
		match ty {
			AstType::Named(name) => self.word(name.text())?,
			AstType::Parameterized {
				name,
				params,
			} => {
				self.word(name.text())?;
				self.out.push('(');
				for (i, param) in params.iter().enumerate() {
					if i > 0 {
						self.out.push_str(", ");
					}
					match param {
						AstTypeParameter::Type(inner) => self.ty(inner)?,
						AstTypeParameter::Literal(literal) => self.literal(literal)?,
					}
				}
				self.out.push(')');
			}
			AstType::Optional(inner) => {
				self.out.push_str("option(");
				self.ty(inner)?;
				self.out.push(')');
			}
			AstType::Qualified {
				namespace,
				name,
			} => {
				self.word(namespace.text())?;
				self.out.push_str("::");
				self.word(name.text())?;
			}
		}
		Ok(())
	}

	pub(crate) fn inline(&mut self, inline: &AstInline) -> Result<(), PrintError> {
		if inline.keyed_values.is_empty() {
			self.out.push_str("{}");
			return Ok(());
		}
		self.out.push_str("{ ");
		for (i, entry) in inline.keyed_values.iter().enumerate() {
			if i > 0 {
				self.out.push_str(", ");
			}
			self.name(entry.key.token.text())?;
			self.out.push_str(": ");
			self.node(&entry.value, Precedence::None, Side::Left)?;
		}
		self.out.push_str(" }");
		Ok(())
	}

	pub(crate) fn if_node(&mut self, if_node: &AstIf) -> Result<(), PrintError> {
		self.out.push_str("if ");
		self.node(&if_node.condition, Precedence::None, Side::Left)?;
		self.out.push(' ');
		self.block(&if_node.then_block)?;
		for else_if in &if_node.else_ifs {
			self.out.push_str(" else if ");
			self.node(&else_if.condition, Precedence::None, Side::Left)?;
			self.out.push(' ');
			self.block(&else_if.then_block)?;
		}
		if let Some(else_block) = &if_node.else_block {
			self.out.push_str(" else ");
			self.block(else_block)?;
		}
		Ok(())
	}

	fn block(&mut self, block: &AstBlock) -> Result<(), PrintError> {
		self.out.push_str("{ ");
		for (i, statement) in block.statements.iter().enumerate() {
			if i > 0 {
				self.out.push_str("; ");
			}
			self.statement(statement)?;
		}
		self.out.push_str(" }");
		Ok(())
	}

	pub(crate) fn prefix(&mut self, prefix: &AstPrefix, parent: Precedence, side: Side) -> Result<(), PrintError> {
		let op = match prefix.operator {
			AstPrefixOperator::Plus(_) => PrefixOp::Plus,
			AstPrefixOperator::Negate(_) => PrefixOp::Minus,
			AstPrefixOperator::Not(_) => PrefixOp::Not,
		};
		self.grouped(parent, side, op.precedence(), |p| {
			p.out.push_str(op.as_str());
			if op == PrefixOp::Not {
				p.out.push(' ');
			}
			p.node(&prefix.node, op.precedence(), Side::Right)
		})
	}

	pub(crate) fn infix(&mut self, infix: &AstInfix, parent: Precedence, side: Side) -> Result<(), PrintError> {
		let binary = match infix.operator {
			InfixOperator::Add(_) => BinaryOp::Add,
			InfixOperator::Subtract(_) => BinaryOp::Sub,
			InfixOperator::Multiply(_) => BinaryOp::Mul,
			InfixOperator::Divide(_) => BinaryOp::Div,
			InfixOperator::Rem(_) => BinaryOp::Rem,
			InfixOperator::Equal(_) => BinaryOp::Equal,
			InfixOperator::NotEqual(_) => BinaryOp::NotEqual,
			InfixOperator::LessThan(_) => BinaryOp::LessThan,
			InfixOperator::LessThanEqual(_) => BinaryOp::LessThanEqual,
			InfixOperator::GreaterThan(_) => BinaryOp::GreaterThan,
			InfixOperator::GreaterThanEqual(_) => BinaryOp::GreaterThanEqual,
			InfixOperator::And(_) => BinaryOp::And,
			InfixOperator::Or(_) => BinaryOp::Or,
			InfixOperator::Xor(_) => BinaryOp::Xor,
			InfixOperator::As(_) => {
				return self.grouped(parent, side, Precedence::Assignment, |p| {
					p.node(&infix.right, Precedence::Assignment, Side::Left)?;
					p.out.push_str(": ");
					p.node(&infix.left, Precedence::Assignment, Side::Right)
				});
			}
			InfixOperator::AccessNamespace(_) => {
				return self.access(infix, "::");
			}
			InfixOperator::AccessTable(_) => {
				return self.access(infix, ".");
			}
			InfixOperator::In(_) => {
				return self.keyword_infix(infix, " in ", parent, side);
			}
			InfixOperator::NotIn(_) => {
				return self.keyword_infix(infix, " not in ", parent, side);
			}
			InfixOperator::Contains(_) => {
				return self.keyword_infix(infix, " contains ", parent, side);
			}
			InfixOperator::Assign(_) => {
				return Err(PrintError::Unsupported {
					construct: "assign",
				});
			}
			InfixOperator::Call(_) => {
				return Err(PrintError::Unsupported {
					construct: "call infix",
				});
			}
			InfixOperator::TypeAscription(_) => {
				return Err(PrintError::Unsupported {
					construct: "type ascription",
				});
			}
		};
		let own = binary.precedence();
		self.grouped(parent, side, own, |p| {
			p.node(&infix.left, own, Side::Left)?;
			p.out.push(' ');
			p.out.push_str(binary.as_str());
			p.out.push(' ');
			p.node(&infix.right, own, Side::Right)
		})
	}

	fn access(&mut self, infix: &AstInfix, separator: &str) -> Result<(), PrintError> {
		let bare_keyword = self.starts_call_argument(&infix.left);
		self.node(&infix.left, Precedence::Primary, Side::Left)?;
		if bare_keyword || ends_in_temporal(&infix.left) {
			self.out.push(' ');
		}
		self.out.push_str(separator);
		if matches!(*infix.right, Ast::Literal(AstLiteral::Number(_) | AstLiteral::Duration(_))) {
			self.out.push(' ');
		}
		self.node(&infix.right, Precedence::Primary, Side::Right)
	}

	fn keyword_infix(
		&mut self,
		infix: &AstInfix,
		keyword: &str,
		parent: Precedence,
		side: Side,
	) -> Result<(), PrintError> {
		self.grouped(parent, side, Precedence::Comparison, |p| {
			p.node(&infix.left, Precedence::Comparison, Side::Left)?;
			p.out.push_str(keyword);
			p.node(&infix.right, Precedence::Comparison, Side::Right)
		})
	}
}

fn ends_in_temporal(node: &Ast) -> bool {
	match node {
		Ast::Literal(AstLiteral::Temporal(_)) => true,
		Ast::Infix(AstInfix {
			operator: InfixOperator::AccessNamespace(_) | InfixOperator::AccessTable(_),
			right,
			..
		}) => ends_in_temporal(right),
		_ => false,
	}
}

fn minus_before(number: &Fragment) -> Fragment {
	if let Fragment::Statement {
		source,
		range,
		line,
		column,
	} = number && let Some(minus) = source[..range.start as usize].rfind('-')
		&& let between = &source[minus..range.start as usize]
		&& !between.contains('\n')
	{
		return Fragment::Statement {
			source: source.clone(),
			range: minus as u32..minus as u32 + 1,
			line: *line,
			column: StatementColumn(column.0.saturating_sub(between.chars().count() as u32)),
		};
	}
	number.clone()
}
