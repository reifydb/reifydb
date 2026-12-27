// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::replace;

use crate::{
	document::{
		Argument, Definition, Directive, Document, SelectionId, Type, ValueId,
		executable::Selection,
		position::{Pos, Positioned},
		value::{Name, Value},
	},
	parse::{
		ParseLimits,
		error::ParseError,
		string::{block_string_value, string_value},
		token::{Token, TokenKind, Tokens},
	},
};

mod executable;
mod service;

pub(crate) struct Parser<'a> {
	tokens: Tokens<'a>,
	current: Token<'a>,
	document: Document,
	depth: usize,
	limits: ParseLimits,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variables {
	Allowed,
	Refused,
}

enum OpenValue {
	List(Vec<ValueId>),
	Object {
		entries: Vec<(Positioned<Name>, ValueId)>,
		key: Positioned<Name>,
	},
}

impl<'a> Parser<'a> {
	pub(crate) fn new(text: &'a str, limits: ParseLimits) -> Result<Self, ParseError> {
		let mut tokens = Tokens::new(text);
		Ok(Self {
			current: tokens.next()?,
			tokens,
			document: Document {
				definitions: Vec::new(),
				selections: Vec::new(),
				values: Vec::new(),
			},
			depth: 0,
			limits,
		})
	}

	pub(crate) fn document(mut self) -> Result<Document, ParseError> {
		loop {
			let definition = self.definition()?;
			self.document.definitions.push(definition);
			if self.current.kind == TokenKind::End {
				return Ok(self.document);
			}
		}
	}

	fn definition(&mut self) -> Result<Definition, ParseError> {
		let pos = self.current.pos;
		let description = self.description()?;
		let extend = description.is_none() && self.skip_word("extend")?;
		let mut definition = match (self.current.kind, self.current.text) {
			(TokenKind::BraceOpen, _) if description.is_none() && !extend => self.operation(None)?,
			(TokenKind::Name, "query" | "mutation" | "subscription") if !extend => {
				self.operation(description)?
			}
			(TokenKind::Name, "fragment") if !extend => self.fragment(description)?,
			(TokenKind::Name, "schema") => self.schema(description, extend)?,
			(TokenKind::Name, "directive") => self.directive_definition(description, extend)?,
			(TokenKind::Name, "scalar" | "type" | "interface" | "union" | "enum" | "input") => {
				self.type_definition(description, extend)?
			}
			_ => return Err(self.unexpected("a definition")),
		};
		*match &mut definition {
			Definition::Operation(operation) => &mut operation.pos,
			Definition::Fragment(fragment) => &mut fragment.pos,
			Definition::Schema(schema) => &mut schema.pos,
			Definition::Type(ty) => &mut ty.pos,
			Definition::Directive(directive) => &mut directive.pos,
		} = pos;
		Ok(definition)
	}

	fn value(&mut self, variables: Variables) -> Result<ValueId, ParseError> {
		let mut open: Vec<(Pos, OpenValue)> = Vec::new();
		loop {
			let pos = self.current.pos;
			let node = match self.current.kind {
				TokenKind::BracketOpen => {
					self.advance()?;
					self.enter(pos)?;
					if !self.skip(TokenKind::BracketClose)? {
						open.push((pos, OpenValue::List(Vec::new())));
						continue;
					}
					self.depth -= 1;
					Value::List(Vec::new())
				}
				TokenKind::BraceOpen => {
					self.advance()?;
					self.enter(pos)?;
					if !self.skip(TokenKind::BraceClose)? {
						let key = self.key()?;
						open.push((
							pos,
							OpenValue::Object {
								entries: Vec::new(),
								key,
							},
						));
						continue;
					}
					self.depth -= 1;
					Value::Object(Vec::new())
				}
				_ => self.scalar(variables)?,
			};
			let mut closed = self.push_value(pos, node);
			loop {
				let Some((pos, parent)) = open.pop() else {
					return Ok(closed);
				};
				let node = match parent {
					OpenValue::List(mut items) => {
						items.push(closed);
						if !self.skip(TokenKind::BracketClose)? {
							open.push((pos, OpenValue::List(items)));
							break;
						}
						Value::List(items)
					}
					OpenValue::Object {
						mut entries,
						key,
					} => {
						entries.push((key, closed));
						if !self.skip(TokenKind::BraceClose)? {
							let key = self.key()?;
							open.push((
								pos,
								OpenValue::Object {
									entries,
									key,
								},
							));
							break;
						}
						Value::Object(entries)
					}
				};
				self.depth -= 1;
				closed = self.push_value(pos, node);
			}
		}
	}

	fn key(&mut self) -> Result<Positioned<Name>, ParseError> {
		let key = self.name()?;
		self.expect(TokenKind::Colon)?;
		Ok(key)
	}

	fn scalar(&mut self, variables: Variables) -> Result<Value, ParseError> {
		match (self.current.kind, self.current.text) {
			(TokenKind::Dollar, _) if variables == Variables::Allowed => {
				self.advance()?;
				Ok(Value::Variable(self.name()?.node))
			}
			(TokenKind::Number, _) => Ok(Value::Number(self.advance()?.text.to_string())),
			(TokenKind::String | TokenKind::BlockString, _) => Ok(Value::String(self.string()?.node)),
			(TokenKind::Name, "true") => self.advance().map(|_| Value::Boolean(true)),
			(TokenKind::Name, "false") => self.advance().map(|_| Value::Boolean(false)),
			(TokenKind::Name, "null") => self.advance().map(|_| Value::Null),
			(TokenKind::Name, _) => Ok(Value::Enum(self.name()?.node)),
			_ => Err(self.unexpected("a value")),
		}
	}

	fn string(&mut self) -> Result<Positioned<String>, ParseError> {
		let token = self.advance()?;
		let node = if token.kind == TokenKind::BlockString {
			block_string_value(token.text)
		} else {
			string_value(token.text)
				.ok_or_else(|| ParseError::at("invalid escape in the string", token.pos))?
		};
		Ok(Positioned {
			pos: token.pos,
			node,
		})
	}

	fn type_reference(&mut self) -> Result<Positioned<Type>, ParseError> {
		let pos = self.current.pos;
		let mut lists = 0;
		while self.skip(TokenKind::BracketOpen)? {
			lists += 1;
		}
		let name = self.name()?.node;
		let nullable = !self.skip(TokenKind::Exclamation)?;
		let mut lists_nullable = Vec::new();
		for _ in 0..lists {
			self.expect(TokenKind::BracketClose)?;
			lists_nullable.push(!self.skip(TokenKind::Exclamation)?);
		}
		lists_nullable.reverse();
		Ok(Positioned {
			pos,
			node: Type {
				name,
				nullable,
				lists_nullable,
			},
		})
	}

	fn arguments(&mut self, variables: Variables) -> Result<Vec<Argument>, ParseError> {
		self.group(TokenKind::ParenOpen, TokenKind::ParenClose, |parser| {
			Ok(Argument {
				name: parser.key()?,
				value: parser.value(variables)?,
			})
		})
	}

	fn directives(&mut self, variables: Variables) -> Result<Vec<Positioned<Directive>>, ParseError> {
		let mut directives = Vec::new();
		while self.current.kind == TokenKind::At {
			directives.push(Positioned {
				pos: self.advance()?.pos,
				node: Directive {
					name: self.name()?,
					arguments: self.arguments(variables)?,
				},
			});
		}
		Ok(directives)
	}

	fn value_by_default(&mut self) -> Result<Option<ValueId>, ParseError> {
		if self.skip(TokenKind::Equals)? {
			self.value(Variables::Refused).map(Some)
		} else {
			Ok(None)
		}
	}

	fn names(&mut self, separator: TokenKind) -> Result<Vec<Positioned<Name>>, ParseError> {
		self.skip(separator)?;
		let mut names = vec![self.name()?];
		while self.skip(separator)? {
			names.push(self.name()?);
		}
		Ok(names)
	}

	fn group<T>(
		&mut self,
		open: TokenKind,
		close: TokenKind,
		mut item: impl FnMut(&mut Self) -> Result<T, ParseError>,
	) -> Result<Vec<T>, ParseError> {
		let mut items = Vec::new();
		if self.skip(open)? {
			while items.is_empty() || self.current.kind != close {
				items.push(item(self)?);
			}
			self.advance()?;
		}
		Ok(items)
	}

	fn description(&mut self) -> Result<Option<Positioned<String>>, ParseError> {
		if matches!(self.current.kind, TokenKind::String | TokenKind::BlockString) {
			self.string().map(Some)
		} else {
			Ok(None)
		}
	}

	fn name(&mut self) -> Result<Positioned<Name>, ParseError> {
		let token = self.expect(TokenKind::Name)?;
		Ok(Positioned {
			pos: token.pos,
			node: Name(token.text.to_string()),
		})
	}

	fn expect(&mut self, kind: TokenKind) -> Result<Token<'a>, ParseError> {
		if self.current.kind == kind {
			self.advance()
		} else {
			Err(self.unexpected(kind.describe()))
		}
	}

	fn expect_word(&mut self, word: &str) -> Result<Pos, ParseError> {
		if self.at_word(word) {
			Ok(self.advance()?.pos)
		} else {
			Err(self.unexpected(&format!("`{word}`")))
		}
	}

	fn at_word(&self, word: &str) -> bool {
		self.current.kind == TokenKind::Name && self.current.text == word
	}

	fn skip_word(&mut self, word: &str) -> Result<bool, ParseError> {
		if self.at_word(word) {
			self.advance()?;
			return Ok(true);
		}
		Ok(false)
	}

	fn skip(&mut self, kind: TokenKind) -> Result<bool, ParseError> {
		if self.current.kind == kind {
			self.advance()?;
			return Ok(true);
		}
		Ok(false)
	}

	fn advance(&mut self) -> Result<Token<'a>, ParseError> {
		let next = self.tokens.next()?;
		Ok(replace(&mut self.current, next))
	}

	fn unexpected(&self, expected: &str) -> ParseError {
		let found = match self.current.kind {
			TokenKind::Name | TokenKind::Number => format!("`{}`", self.current.text),
			kind => kind.describe().to_string(),
		};
		ParseError::at(format!("expected {expected}, found {found}"), self.current.pos)
	}

	fn enter(&mut self, pos: Pos) -> Result<(), ParseError> {
		if self.depth == self.limits.depth_max {
			return Err(ParseError::TooDeep {
				max: self.limits.depth_max,
				pos,
			});
		}
		self.depth += 1;
		Ok(())
	}

	fn push_selection(&mut self, selection: Selection) -> SelectionId {
		let id = SelectionId(index(self.document.selections.len()));
		self.document.selections.push(selection);
		id
	}

	fn push_value(&mut self, pos: Pos, node: Value) -> ValueId {
		let id = ValueId(index(self.document.values.len()));
		self.document.values.push(Positioned {
			pos,
			node,
		});
		id
	}
}

fn index(length: usize) -> u32 {
	u32::try_from(length).expect("a document must have fewer than 2^32 selections and values")
}
