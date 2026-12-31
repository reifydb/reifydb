// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, fmt::Display, sync::Arc};

use reifydb_rql_syntax::{
	ast::{
		ast::{
			Ast, AstCallFunction,
			control::{AstBlock, AstIf},
			expression::{AstInfix, InfixOperator},
		},
		parse_tokens,
	},
	print::printer::print_node,
	token::{operator::Operator, tokenize},
};

use crate::describe::error::DescribeFault;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Expression {
	rql: String,
	reads: BTreeSet<String>,
	tested: BTreeSet<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExpressionPlace {
	View,
	Policy,
}

impl Expression {
	pub(crate) fn parse(text: &str, place: ExpressionPlace) -> Result<Self, DescribeFault> {
		let node = parse_single(text)?;
		let mut check = Check {
			place,
			in_test: false,
			reads: BTreeSet::new(),
			tested: BTreeSet::new(),
		};
		check.node(&node)?;
		Ok(Self {
			rql: print_node(&node).map_err(wrong)?,
			reads: check.reads,
			tested: check.tested,
		})
	}

	pub(crate) fn rql(&self) -> &str {
		&self.rql
	}

	pub(crate) fn untested(&self) -> impl Iterator<Item = &str> {
		self.reads.difference(&self.tested).map(String::as_str)
	}
}

struct Check {
	place: ExpressionPlace,
	in_test: bool,
	reads: BTreeSet<String>,
	tested: BTreeSet<String>,
}

impl Check {
	fn node(&mut self, node: &Ast) -> Result<(), DescribeFault> {
		match node {
			Ast::Literal(_) | Ast::SystemColumn(_) => Ok(()),
			Ast::Identifier(column) => {
				self.column(column.text());
				Ok(())
			}
			Ast::Identity(_) if self.place == ExpressionPlace::Policy => Ok(()),
			Ast::Infix(infix) => self.infix(infix),
			Ast::Prefix(prefix) => self.node(&prefix.node),
			Ast::Between(between) => self.all([&*between.value, &*between.lower, &*between.upper]),
			Ast::Cast(cast) => self.node(&cast.expression),
			Ast::Call(call) => self.all(&call.arguments.nodes),
			Ast::CallFunction(call) => self.function(call),
			Ast::Tuple(tuple) => self.all(&tuple.nodes),
			Ast::List(list) => self.all(&list.nodes),
			Ast::If(choice) => self.choice(choice),
			Ast::SubQuery(_) | Ast::From(_) => Err(DescribeFault::ReadsObject),
			_ => Err(wrong(format!("'{}' is not allowed here", node.token().text()))),
		}
	}

	fn column(&mut self, name: &str) {
		self.reads.insert(name.to_string());
		if self.in_test {
			self.tested.insert(name.to_string());
		}
	}

	fn function(&mut self, call: &AstCallFunction) -> Result<(), DescribeFault> {
		let outer = self.in_test;
		self.in_test = outer || is_test(call);
		let result = self.all(&call.arguments.nodes);
		self.in_test = outer;
		result
	}

	fn all<'a>(&mut self, nodes: impl IntoIterator<Item = &'a Ast>) -> Result<(), DescribeFault> {
		nodes.into_iter().try_for_each(|node| self.node(node))
	}

	fn infix(&mut self, infix: &AstInfix) -> Result<(), DescribeFault> {
		match infix.operator {
			InfixOperator::Add(_)
			| InfixOperator::Subtract(_)
			| InfixOperator::Multiply(_)
			| InfixOperator::Divide(_)
			| InfixOperator::Rem(_)
			| InfixOperator::Equal(_)
			| InfixOperator::NotEqual(_)
			| InfixOperator::LessThan(_)
			| InfixOperator::LessThanEqual(_)
			| InfixOperator::GreaterThan(_)
			| InfixOperator::GreaterThanEqual(_)
			| InfixOperator::And(_)
			| InfixOperator::Or(_)
			| InfixOperator::Xor(_)
			| InfixOperator::In(_)
			| InfixOperator::NotIn(_)
			| InfixOperator::Contains(_)
			| InfixOperator::AccessTable(_) => self.all([&*infix.left, &*infix.right]),
			InfixOperator::As(_)
			| InfixOperator::AccessNamespace(_)
			| InfixOperator::Assign(_)
			| InfixOperator::Call(_)
			| InfixOperator::TypeAscription(_) => Err(wrong(format!("'{}' is not allowed here", infix.token.text()))),
		}
	}

	fn choice(&mut self, choice: &AstIf) -> Result<(), DescribeFault> {
		self.node(&choice.condition)?;
		self.block(&choice.then_block)?;
		for branch in &choice.else_ifs {
			self.node(&branch.condition)?;
			self.block(&branch.then_block)?;
		}
		choice.else_block.iter().try_for_each(|block| self.block(block))
	}

	fn block(&mut self, block: &AstBlock) -> Result<(), DescribeFault> {
		self.all(block.statements.iter().flat_map(|statement| &statement.nodes))
	}
}

fn is_test(call: &AstCallFunction) -> bool {
	let [namespace] = call.function.namespaces.as_slice() else {
		return false;
	};
	namespace.text() == "is" && matches!(call.function.name.text(), "none" | "some")
}

fn parse_single(text: &str) -> Result<Ast, DescribeFault> {
	let source = format!("map {{ value: {text} }}");
	let tokens = tokenize(Arc::from(source.as_str())).map_err(wrong)?;
	let is_closed = tokens.as_slice().last().is_some_and(|token| {
		token.is_operator(Operator::CloseCurly) && token.span.outer_end as usize == source.len()
	});
	if !is_closed {
		return Err(wrong("a comment or a text has no end"));
	}
	let mut statements = parse_tokens(tokens).map_err(wrong)?;
	let (Some(mut statement), true) = (statements.pop(), statements.is_empty()) else {
		return Err(wrong("expected exactly one expression"));
	};
	let (Some(Ast::Map(mut map)), true) = (statement.nodes.pop(), statement.nodes.is_empty()) else {
		return Err(wrong("expected exactly one expression"));
	};
	match (map.nodes.pop(), map.nodes.is_empty()) {
		(Some(Ast::Infix(infix)), true) if matches!(infix.operator, InfixOperator::As(_)) => Ok(*infix.left),
		_ => Err(wrong("expected exactly one expression")),
	}
}

fn wrong(message: impl Display) -> DescribeFault {
	DescribeFault::WrongExpression {
		message: message.to_string(),
	}
}
