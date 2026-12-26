// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod call;
mod expr;
mod step;

use std::ops::Range;

use reifydb_value::fragment::Fragment;

use crate::{
	ast::{
		ast::{Ast, AstStatement, query::AstTakeValue},
		identifier::{
			MaybeQualifiedColumnIdentifier, MaybeQualifiedColumnObject, MaybeQualifiedFunctionIdentifier,
			UnresolvedObjectIdentifier,
		},
	},
	print::{
		Side, error::PrintError, map::SourceMap, needs_parens, precedence::Precedence, quote_ident, quote_text,
	},
	token::{
		identifier::{is_identifier_char, is_identifier_start},
		keyword::is_keyword,
	},
};

pub fn print(statement: &AstStatement) -> Result<String, PrintError> {
	let mut printer = Printer {
		out: String::new(),
		label: false,
		spans: None,
		lifted: None,
		call_argument: None,
	};
	printer.statement(statement)?;
	Ok(printer.out)
}

pub fn print_mapped(statement: &AstStatement) -> Result<(String, SourceMap), PrintError> {
	mapped(statement, None)
}

pub fn print_node(node: &Ast) -> Result<String, PrintError> {
	plain(node, None)
}

pub fn print_mapped_lifted(statement: &AstStatement, lifted: &[Fragment]) -> Result<(String, SourceMap), PrintError> {
	mapped(statement, Some(lifted))
}

pub fn print_node_lifted(node: &Ast, lifted: &[Fragment]) -> Result<String, PrintError> {
	plain(node, Some(lifted))
}

fn mapped(statement: &AstStatement, lifted: Option<&[Fragment]>) -> Result<(String, SourceMap), PrintError> {
	let mut printer = Printer {
		out: String::new(),
		label: false,
		spans: Some(Vec::new()),
		lifted,
		call_argument: None,
	};
	printer.statement(statement)?;
	let spans = printer.spans.unwrap_or_default();
	Ok((
		printer.out,
		SourceMap {
			spans,
		},
	))
}

fn plain(node: &Ast, lifted: Option<&[Fragment]>) -> Result<String, PrintError> {
	let mut printer = Printer {
		out: String::new(),
		label: false,
		spans: None,
		lifted,
		call_argument: None,
	};
	printer.node(node, Precedence::None, Side::Left)?;
	Ok(printer.out)
}

pub fn print_label(node: &Ast) -> Result<String, PrintError> {
	let mut printer = Printer {
		out: String::new(),
		label: true,
		spans: None,
		lifted: None,
		call_argument: None,
	};
	printer.node(node, Precedence::None, Side::Left)?;
	Ok(printer.out)
}

struct Printer<'a> {
	out: String,
	label: bool,
	spans: Option<Vec<(Range<u32>, Fragment)>>,
	lifted: Option<&'a [Fragment]>,
	call_argument: Option<usize>,
}

impl Printer<'_> {
	fn statement(&mut self, statement: &AstStatement) -> Result<(), PrintError> {
		if statement.nodes.is_empty() {
			return Err(PrintError::Unsupported {
				construct: "empty statement",
			});
		}
		for (i, node) in statement.nodes.iter().enumerate() {
			if i > 0 {
				self.out.push_str(" | ");
			}
			self.node(node, Precedence::None, Side::Left)?;
		}
		Ok(())
	}

	fn node(&mut self, node: &Ast, parent: Precedence, side: Side) -> Result<(), PrintError> {
		if self.spans.is_none() {
			return self.node_text(node, parent, side);
		}
		let origin = self.origin(node)?;
		let spans = self.spans.get_or_insert_default();
		let start = self.out.len() as u32;
		let index = spans.len();
		spans.push((start..start, origin));
		self.node_text(node, parent, side)?;
		let end = self.out.len() as u32;
		if let Some(spans) = self.spans.as_mut() {
			spans[index].0.end = end;
		}
		Ok(())
	}

	fn origin(&self, node: &Ast) -> Result<Fragment, PrintError> {
		match node {
			Ast::Literal(literal) => Ok(self.value(literal)?.into_owned()),
			node => Ok(node.token().clone()),
		}
	}

	fn node_text(&mut self, node: &Ast, parent: Precedence, side: Side) -> Result<(), PrintError> {
		match node {
			Ast::Aggregate(aggregate) => self.aggregate(aggregate),
			Ast::Append(_) => Err(PrintError::Unsupported {
				construct: "append",
			}),
			Ast::Assert(assert) => self.assert(assert),
			Ast::Apply(apply) => self.apply(apply),
			Ast::Between(between) => {
				self.grouped(parent, side, Precedence::Comparison, |p| p.between(between))
			}
			Ast::Block(_) => Err(PrintError::Unsupported {
				construct: "block",
			}),
			Ast::Break(_) => Err(PrintError::Unsupported {
				construct: "break",
			}),
			Ast::Call(call) => {
				self.out.push_str("call ");
				self.function_name(&call.function)?;
				self.call_arguments("(", &call.arguments.nodes, ")")
			}
			Ast::CallFunction(call) => {
				self.function_name(&call.function)?;
				self.delimited("(", &call.arguments.nodes, ")")
			}
			Ast::Cast(cast) => self.cast(cast),
			Ast::Continue(_) => Err(PrintError::Unsupported {
				construct: "continue",
			}),
			Ast::Create(_) => Err(PrintError::Unsupported {
				construct: "create",
			}),
			Ast::Alter(_) => Err(PrintError::Unsupported {
				construct: "alter",
			}),
			Ast::Drop(_) => Err(PrintError::Unsupported {
				construct: "drop",
			}),
			Ast::Describe(_) => Err(PrintError::Unsupported {
				construct: "describe",
			}),
			Ast::Distinct(distinct) => self.distinct(distinct),
			Ast::Changes(_) => Err(PrintError::Unsupported {
				construct: "changes",
			}),
			Ast::Filter(filter) => self.braced_step("filter", &filter.node),
			Ast::Gate(gate) => self.braced_step("gate", &gate.node),
			Ast::For(_) => Err(PrintError::Unsupported {
				construct: "for",
			}),
			Ast::From(from) => self.from(from),
			Ast::Identifier(identifier) if self.starts_call_argument(node) => {
				self.out.push_str(identifier.token.text());
				Ok(())
			}
			Ast::Identifier(identifier) => self.name(identifier.token.text()),
			Ast::If(if_node) => self.if_node(if_node),
			Ast::Infix(infix) => self.infix(infix, parent, side),
			Ast::Inline(inline) => self.inline(inline),
			Ast::Assign(_) => Err(PrintError::Unsupported {
				construct: "assign",
			}),
			Ast::Let(_) => Err(PrintError::Unsupported {
				construct: "let",
			}),
			Ast::Loop(_) => Err(PrintError::Unsupported {
				construct: "loop",
			}),
			Ast::Delete(_) => Err(PrintError::Unsupported {
				construct: "delete",
			}),
			Ast::Insert(_) => Err(PrintError::Unsupported {
				construct: "insert",
			}),
			Ast::Update(_) => Err(PrintError::Unsupported {
				construct: "update",
			}),
			Ast::Join(join) => self.join(join),
			Ast::Lookup(_) => Err(PrintError::Unsupported {
				construct: "lookup",
			}),
			Ast::Take(take) => {
				let count = match &take.take {
					AstTakeValue::Literal(count) => count.to_string(),
					AstTakeValue::Variable(variable) => variable.text().to_string(),
				};
				self.out.push_str(&match parent {
					Precedence::None => format!("take {count}"),
					_ => format!("take {{ {count} }}"),
				});
				Ok(())
			}
			Ast::Skip(_) => Err(PrintError::Unsupported {
				construct: "skip",
			}),
			Ast::List(list) if self.call_argument == Some(self.out.len()) => {
				self.call_arguments("[", &list.nodes, "]")
			}
			Ast::List(list) => self.delimited("[", &list.nodes, "]"),
			Ast::Literal(literal) => self.literal(literal),
			Ast::Nop => Err(PrintError::Unsupported {
				construct: "nop",
			}),
			Ast::Variable(variable) => {
				self.out.push_str(variable.token.text());
				Ok(())
			}
			Ast::Environment(_) => Err(PrintError::Unsupported {
				construct: "environment",
			}),
			Ast::Sort(sort) => self.sort(sort),
			Ast::SubQuery(sub_query) => self.sub_query(&sub_query.statement),
			Ast::Prefix(prefix) => self.prefix(prefix, parent, side),
			Ast::Map(map) => self.braced_list("map", &map.nodes),
			Ast::Generator(_) => Err(PrintError::Unsupported {
				construct: "generator",
			}),
			Ast::Extend(extend) => self.braced_list("extend", &extend.nodes),
			Ast::Patch(patch) => self.braced_list("patch", &patch.assignments),
			Ast::Tuple(tuple) => self.delimited("(", &tuple.nodes, ")"),
			Ast::While(_) => Err(PrintError::Unsupported {
				construct: "while",
			}),
			Ast::Wildcard(_) => Err(PrintError::Unsupported {
				construct: "wildcard",
			}),
			Ast::Window(_) => Err(PrintError::Unsupported {
				construct: "window",
			}),
			Ast::StatementExpression(_) => Err(PrintError::Unsupported {
				construct: "statement expression",
			}),
			Ast::Rownum(_) => Err(PrintError::Unsupported {
				construct: "rownum",
			}),
			Ast::SystemColumn(column) => {
				self.out.push_str(column.token.text());
				Ok(())
			}
			Ast::DefFunction(_) => Err(PrintError::Unsupported {
				construct: "def function",
			}),
			Ast::Return(_) => Err(PrintError::Unsupported {
				construct: "return",
			}),
			Ast::Match(_) => Err(PrintError::Unsupported {
				construct: "match",
			}),
			Ast::Closure(_) => Err(PrintError::Unsupported {
				construct: "closure",
			}),
			Ast::Dispatch(_) => Err(PrintError::Unsupported {
				construct: "dispatch",
			}),
			Ast::Grant(_) => Err(PrintError::Unsupported {
				construct: "grant",
			}),
			Ast::Revoke(_) => Err(PrintError::Unsupported {
				construct: "revoke",
			}),
			Ast::Identity(identity) => {
				self.out.push_str(identity.token.text());
				Ok(())
			}
			Ast::Require(_) => Err(PrintError::Unsupported {
				construct: "require",
			}),
			Ast::Migrate(_) => Err(PrintError::Unsupported {
				construct: "migrate",
			}),
			Ast::RollbackMigration(_) => Err(PrintError::Unsupported {
				construct: "rollback migration",
			}),
			Ast::RunTests(_) => Err(PrintError::Unsupported {
				construct: "run tests",
			}),
		}
	}

	fn grouped(
		&mut self,
		parent: Precedence,
		side: Side,
		own: Precedence,
		body: impl FnOnce(&mut Self) -> Result<(), PrintError>,
	) -> Result<(), PrintError> {
		let parens = needs_parens(parent, own, side);
		if parens {
			self.out.push('(');
		}
		body(self)?;
		if parens {
			self.out.push(')');
		}
		Ok(())
	}

	fn name(&mut self, name: &str) -> Result<(), PrintError> {
		match quote_ident(name) {
			Ok(quoted) => self.out.push_str(&quoted),
			Err(PrintError::Unrepresentable {
				..
			}) if self.label => {
				self.out.push('`');
				self.out.push_str(name);
				self.out.push('`');
			}
			Err(error) => return Err(error),
		}
		Ok(())
	}

	fn word(&mut self, word: &str) -> Result<(), PrintError> {
		if is_keyword(word) {
			self.out.push_str(word);
			return Ok(());
		}
		self.name(word)
	}

	fn text(&mut self, text: &str) -> Result<(), PrintError> {
		match quote_text(text) {
			Ok(quoted) => self.out.push_str(&quoted),
			Err(PrintError::Unrepresentable {
				..
			}) if self.label => {
				self.out.push('\'');
				self.out.push_str(text);
				self.out.push('\'');
			}
			Err(error) => return Err(error),
		}
		Ok(())
	}

	fn path(&mut self, segments: &[&str]) -> Result<(), PrintError> {
		for (i, segment) in segments.iter().enumerate() {
			if i > 0 {
				self.out.push_str("::");
			}
			self.name(segment)?;
		}
		Ok(())
	}

	fn function_name(&mut self, function: &MaybeQualifiedFunctionIdentifier) -> Result<(), PrintError> {
		let mut segments: Vec<&str> = function.namespaces.iter().map(|n| n.text()).collect();
		segments.push(function.name.text());
		for (i, segment) in segments.iter().enumerate() {
			if i == 0 {
				self.name(segment)?;
				continue;
			}
			self.out.push_str("::");
			let mut chars = segment.chars();
			let plain = chars.next().is_some_and(is_identifier_start) && chars.all(is_identifier_char);
			if self.label && plain {
				self.out.push_str(segment);
			} else {
				self.word(segment)?;
			}
		}
		Ok(())
	}

	fn object(&mut self, object: &UnresolvedObjectIdentifier) -> Result<(), PrintError> {
		if object.alias.is_some() {
			return Err(PrintError::Unsupported {
				construct: "from alias",
			});
		}
		let mut segments: Vec<&str> = object.namespace.iter().map(|n| n.text()).collect();
		segments.push(object.name.text());
		self.path(&segments)
	}

	fn column(&mut self, column: &MaybeQualifiedColumnIdentifier) -> Result<(), PrintError> {
		match &column.object {
			MaybeQualifiedColumnObject::Qualified {
				namespace,
				name,
			} => {
				let mut segments: Vec<&str> = namespace.iter().map(|n| n.text()).collect();
				segments.push(name.text());
				self.path(&segments)?;
				self.out.push('.');
			}
			MaybeQualifiedColumnObject::Alias(alias) => {
				self.name(alias.text())?;
				self.out.push('.');
			}
			MaybeQualifiedColumnObject::Unqualified => {}
		}
		self.name(column.name.text())
	}

	fn list(&mut self, nodes: &[Ast]) -> Result<(), PrintError> {
		for (i, node) in nodes.iter().enumerate() {
			if i > 0 {
				self.out.push_str(", ");
			}
			self.node(node, Precedence::None, Side::Left)?;
		}
		Ok(())
	}

	fn delimited(&mut self, open: &str, nodes: &[Ast], close: &str) -> Result<(), PrintError> {
		self.out.push_str(open);
		self.list(nodes)?;
		self.out.push_str(close);
		Ok(())
	}

	fn braces(&mut self, nodes: &[Ast]) -> Result<(), PrintError> {
		if nodes.is_empty() {
			self.out.push_str("{}");
			return Ok(());
		}
		self.delimited("{ ", nodes, " }")
	}

	fn braced_list(&mut self, keyword: &str, nodes: &[Ast]) -> Result<(), PrintError> {
		self.out.push_str(keyword);
		self.out.push(' ');
		self.braces(nodes)
	}

	fn braced_step(&mut self, keyword: &str, node: &Ast) -> Result<(), PrintError> {
		self.out.push_str(keyword);
		self.out.push_str(" { ");
		self.node(node, Precedence::None, Side::Left)?;
		self.out.push_str(" }");
		Ok(())
	}

	fn sub_query(&mut self, statement: &AstStatement) -> Result<(), PrintError> {
		self.out.push_str("{ ");
		self.statement(statement)?;
		self.out.push_str(" }");
		Ok(())
	}
}
