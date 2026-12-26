// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::replace;

use crate::{
	document::{
		Argument, Definition, Directive, Document, SelectionId, Type, ValueId,
		executable::{
			Field, FragmentDefinition, FragmentSpread, InlineFragment, OperationDefinition, OperationType,
			Selection, SelectionSet, VariableDefinition,
		},
		position::{Pos, Positioned},
		service::{
			DirectiveDefinition, DirectiveLocation, EnumValueDefinition, FieldDefinition,
			InputValueDefinition, SchemaDefinition, TypeDefinition, TypeKind,
		},
		value::{Name, Value},
	},
	parse::{
		error::ParseError,
		string::{block_string_value, string_value},
		token::{Token, TokenKind, Tokens},
	},
};

const DEPTH_MAX: u16 = 128;

pub(crate) struct Parser<'a> {
	tokens: Tokens<'a>,
	current: Token<'a>,
	document: Document,
	depth: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Variables {
	Allowed,
	Refused,
}

enum OpenSelection {
	Field(Positioned<Field>),
	InlineFragment(SelectionId),
}

enum OpenValue {
	List(Vec<ValueId>),
	Object {
		entries: Vec<(Positioned<Name>, ValueId)>,
		key: Positioned<Name>,
	},
}

impl<'a> Parser<'a> {
	pub(crate) fn new(text: &'a str) -> Result<Self, ParseError> {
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

	fn operation(&mut self, description: Option<Positioned<String>>) -> Result<Definition, ParseError> {
		let pos = self.current.pos;
		if self.current.kind == TokenKind::BraceOpen {
			return Ok(Definition::Operation(Positioned {
				pos,
				node: OperationDefinition {
					description,
					ty: OperationType::Query,
					name: None,
					variable_definitions: Vec::new(),
					directives: Vec::new(),
					selection_set: self.selection_set()?,
				},
			}));
		}
		Ok(Definition::Operation(Positioned {
			pos,
			node: OperationDefinition {
				description,
				ty: self.operation_type()?.node,
				name: if self.current.kind == TokenKind::Name {
					Some(self.name()?)
				} else {
					None
				},
				variable_definitions: self.variable_definitions()?,
				directives: self.directives(Variables::Allowed)?,
				selection_set: self.selection_set()?,
			},
		}))
	}

	fn operation_type(&mut self) -> Result<Positioned<OperationType>, ParseError> {
		let ty = match (self.current.kind, self.current.text) {
			(TokenKind::Name, "query") => OperationType::Query,
			(TokenKind::Name, "mutation") => OperationType::Mutation,
			(TokenKind::Name, "subscription") => OperationType::Subscription,
			_ => return Err(self.unexpected("`query`, `mutation` or `subscription`")),
		};
		Ok(Positioned {
			pos: self.advance()?.pos,
			node: ty,
		})
	}

	fn fragment(&mut self, description: Option<Positioned<String>>) -> Result<Definition, ParseError> {
		let pos = self.expect_word("fragment")?;
		Ok(Definition::Fragment(Positioned {
			pos,
			node: FragmentDefinition {
				description,
				name: self.fragment_name()?,
				type_condition: {
					self.expect_word("on")?;
					self.name()?
				},
				directives: self.directives(Variables::Allowed)?,
				selection_set: self.selection_set()?,
			},
		}))
	}

	fn fragment_name(&mut self) -> Result<Positioned<Name>, ParseError> {
		if self.at_word("on") {
			return Err(self.unexpected("a fragment name"));
		}
		self.name()
	}

	fn schema(&mut self, description: Option<Positioned<String>>, extend: bool) -> Result<Definition, ParseError> {
		let pos = self.expect_word("schema")?;
		let directives = self.directives(Variables::Refused)?;
		let mut roots = Vec::new();
		if self.current.kind == TokenKind::BraceOpen || !extend || directives.is_empty() {
			self.expect(TokenKind::BraceOpen)?;
			while roots.is_empty() || self.current.kind != TokenKind::BraceClose {
				let ty = self.operation_type()?;
				self.expect(TokenKind::Colon)?;
				roots.push((ty, self.name()?));
			}
			self.advance()?;
		}
		Ok(Definition::Schema(Positioned {
			pos,
			node: SchemaDefinition {
				extend,
				description,
				directives,
				roots,
			},
		}))
	}

	fn type_definition(
		&mut self,
		description: Option<Positioned<String>>,
		extend: bool,
	) -> Result<Definition, ParseError> {
		let keyword = self.advance()?;
		let name = self.name()?;
		let implements = if matches!(keyword.text, "type" | "interface") && self.skip_word("implements")? {
			self.names(TokenKind::Ampersand)?
		} else {
			Vec::new()
		};
		let directives = self.directives(Variables::Refused)?;
		let mut empty = implements.is_empty() && directives.is_empty();
		let kind = match keyword.text {
			"scalar" => TypeKind::Scalar,
			"type" | "interface" => {
				let fields = self.field_definitions()?;
				empty &= fields.is_empty();
				if keyword.text == "type" {
					TypeKind::Object {
						implements,
						fields,
					}
				} else {
					TypeKind::Interface {
						implements,
						fields,
					}
				}
			}
			"union" => {
				let members = if self.skip(TokenKind::Equals)? {
					self.names(TokenKind::Pipe)?
				} else {
					Vec::new()
				};
				empty &= members.is_empty();
				TypeKind::Union {
					members,
				}
			}
			"enum" => {
				let values = self.enum_values()?;
				empty &= values.is_empty();
				TypeKind::Enum {
					values,
				}
			}
			_ => {
				let fields = self.input_values(TokenKind::BraceOpen, TokenKind::BraceClose)?;
				empty &= fields.is_empty();
				TypeKind::InputObject {
					fields,
				}
			}
		};
		if extend && empty {
			return Err(self.unexpected("something to extend the type with"));
		}
		Ok(Definition::Type(Positioned {
			pos: keyword.pos,
			node: TypeDefinition {
				extend,
				description,
				name,
				directives,
				kind,
			},
		}))
	}

	fn directive_definition(
		&mut self,
		description: Option<Positioned<String>>,
		extend: bool,
	) -> Result<Definition, ParseError> {
		let pos = self.expect_word("directive")?;
		self.expect(TokenKind::At)?;
		let name = self.name()?;
		let mut definition = DirectiveDefinition {
			extend,
			description,
			name,
			arguments: Vec::new(),
			directives: Vec::new(),
			repeatable: false,
			locations: Vec::new(),
		};
		if extend {
			definition.directives = self.directives(Variables::Refused)?;
			if definition.directives.is_empty() {
				return Err(self.unexpected("a directive"));
			}
		} else {
			definition.arguments = self.input_values(TokenKind::ParenOpen, TokenKind::ParenClose)?;
			definition.directives = self.directives(Variables::Refused)?;
			definition.repeatable = self.skip_word("repeatable")?;
			self.expect_word("on")?;
			self.skip(TokenKind::Pipe)?;
			loop {
				definition.locations.push(self.directive_location()?);
				if !self.skip(TokenKind::Pipe)? {
					break;
				}
			}
		}
		Ok(Definition::Directive(Positioned {
			pos,
			node: definition,
		}))
	}

	fn directive_location(&mut self) -> Result<Positioned<DirectiveLocation>, ParseError> {
		let node = match self.current.text {
			"QUERY" => DirectiveLocation::Query,
			"MUTATION" => DirectiveLocation::Mutation,
			"SUBSCRIPTION" => DirectiveLocation::Subscription,
			"FIELD" => DirectiveLocation::Field,
			"FRAGMENT_DEFINITION" => DirectiveLocation::FragmentDefinition,
			"FRAGMENT_SPREAD" => DirectiveLocation::FragmentSpread,
			"INLINE_FRAGMENT" => DirectiveLocation::InlineFragment,
			"VARIABLE_DEFINITION" => DirectiveLocation::VariableDefinition,
			"SCHEMA" => DirectiveLocation::Schema,
			"SCALAR" => DirectiveLocation::Scalar,
			"OBJECT" => DirectiveLocation::Object,
			"FIELD_DEFINITION" => DirectiveLocation::FieldDefinition,
			"ARGUMENT_DEFINITION" => DirectiveLocation::ArgumentDefinition,
			"INTERFACE" => DirectiveLocation::Interface,
			"UNION" => DirectiveLocation::Union,
			"ENUM" => DirectiveLocation::Enum,
			"ENUM_VALUE" => DirectiveLocation::EnumValue,
			"INPUT_OBJECT" => DirectiveLocation::InputObject,
			"INPUT_FIELD_DEFINITION" => DirectiveLocation::InputFieldDefinition,
			"DIRECTIVE_DEFINITION" => DirectiveLocation::DirectiveDefinition,
			_ => return Err(self.unexpected("a directive location")),
		};
		Ok(Positioned {
			pos: self.expect(TokenKind::Name)?.pos,
			node,
		})
	}

	fn selection_set(&mut self) -> Result<Positioned<SelectionSet>, ParseError> {
		let mut current = self.open_selection_set()?;
		let mut open: Vec<(OpenSelection, Positioned<SelectionSet>)> = Vec::new();
		loop {
			let pos = self.current.pos;
			match self.current.kind {
				TokenKind::BraceClose => {
					self.advance()?;
					self.depth -= 1;
					let Some((owner, parent)) = open.pop() else {
						return Ok(current);
					};
					let closed = replace(&mut current, parent);
					let id = self.close_selection(owner, closed);
					current.node.items.push(id);
				}
				TokenKind::Spread => {
					self.advance()?;
					if self.current.kind == TokenKind::Name && !self.at_word("on") {
						let spread = FragmentSpread {
							name: self.name()?,
							directives: self.directives(Variables::Allowed)?,
						};
						current.node.items.push(self.push_selection(
							Selection::FragmentSpread(Positioned {
								pos,
								node: spread,
							}),
						));
						continue;
					}
					let type_condition = if self.skip_word("on")? {
						Some(self.name()?)
					} else {
						None
					};
					let directives = self.directives(Variables::Allowed)?;
					let selection_set = self.open_selection_set()?;
					let id = self.push_selection(Selection::InlineFragment(Positioned {
						pos,
						node: InlineFragment {
							type_condition,
							directives,
							selection_set: selection_set.clone(),
						},
					}));
					open.push((
						OpenSelection::InlineFragment(id),
						replace(&mut current, selection_set),
					));
				}
				TokenKind::Name => {
					let field = Positioned {
						pos,
						node: self.field()?,
					};
					if self.current.kind == TokenKind::BraceOpen {
						let selection_set = self.open_selection_set()?;
						open.push((
							OpenSelection::Field(field),
							replace(&mut current, selection_set),
						));
					} else {
						current.node.items.push(self.push_selection(Selection::Field(field)));
					}
				}
				_ => return Err(self.unexpected("a field, `...` or `}`")),
			}
		}
	}

	fn open_selection_set(&mut self) -> Result<Positioned<SelectionSet>, ParseError> {
		let pos = self.expect(TokenKind::BraceOpen)?.pos;
		self.enter(pos)?;
		Ok(Positioned {
			pos,
			node: SelectionSet {
				items: Vec::new(),
			},
		})
	}

	fn close_selection(&mut self, owner: OpenSelection, closed: Positioned<SelectionSet>) -> SelectionId {
		match owner {
			OpenSelection::Field(mut field) => {
				field.node.selection_set = Some(closed);
				self.push_selection(Selection::Field(field))
			}
			OpenSelection::InlineFragment(id) => {
				let Selection::InlineFragment(fragment) = &mut self.document.selections[id.0 as usize]
				else {
					unreachable!("an open inline fragment is stored as one");
				};
				fragment.node.selection_set = closed;
				id
			}
		}
	}

	fn field(&mut self) -> Result<Field, ParseError> {
		let first = self.name()?;
		let (alias, name) = if self.skip(TokenKind::Colon)? {
			(Some(first), self.name()?)
		} else {
			(None, first)
		};
		Ok(Field {
			alias,
			name,
			arguments: self.arguments(Variables::Allowed)?,
			directives: self.directives(Variables::Allowed)?,
			selection_set: None,
		})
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

	fn variable_definitions(&mut self) -> Result<Vec<Positioned<VariableDefinition>>, ParseError> {
		self.group(TokenKind::ParenOpen, TokenKind::ParenClose, |parser| {
			let pos = parser.current.pos;
			let description = parser.description()?;
			let dollar = parser.expect(TokenKind::Dollar)?.pos;
			let name = Positioned {
				pos: dollar,
				node: parser.key()?.node,
			};
			Ok(Positioned {
				pos,
				node: VariableDefinition {
					description,
					name,
					ty: parser.type_reference()?,
					default_value: parser.default_value()?,
					directives: parser.directives(Variables::Refused)?,
				},
			})
		})
	}

	fn default_value(&mut self) -> Result<Option<ValueId>, ParseError> {
		if self.skip(TokenKind::Equals)? {
			self.value(Variables::Refused).map(Some)
		} else {
			Ok(None)
		}
	}

	fn field_definitions(&mut self) -> Result<Vec<Positioned<FieldDefinition>>, ParseError> {
		self.group(TokenKind::BraceOpen, TokenKind::BraceClose, |parser| {
			let pos = parser.current.pos;
			let description = parser.description()?;
			let name = parser.name()?;
			let arguments = parser.input_values(TokenKind::ParenOpen, TokenKind::ParenClose)?;
			parser.expect(TokenKind::Colon)?;
			Ok(Positioned {
				pos,
				node: FieldDefinition {
					description,
					name,
					arguments,
					ty: parser.type_reference()?,
					directives: parser.directives(Variables::Refused)?,
				},
			})
		})
	}

	fn input_values(
		&mut self,
		open: TokenKind,
		close: TokenKind,
	) -> Result<Vec<Positioned<InputValueDefinition>>, ParseError> {
		self.group(open, close, |parser| {
			let pos = parser.current.pos;
			Ok(Positioned {
				pos,
				node: InputValueDefinition {
					description: parser.description()?,
					name: parser.key()?,
					ty: parser.type_reference()?,
					default_value: parser.default_value()?,
					directives: parser.directives(Variables::Refused)?,
				},
			})
		})
	}

	fn enum_values(&mut self) -> Result<Vec<Positioned<EnumValueDefinition>>, ParseError> {
		self.group(TokenKind::BraceOpen, TokenKind::BraceClose, |parser| {
			let pos = parser.current.pos;
			let description = parser.description()?;
			if ["true", "false", "null"].iter().any(|word| parser.at_word(word)) {
				return Err(parser.unexpected("an enum value"));
			}
			Ok(Positioned {
				pos,
				node: EnumValueDefinition {
					description,
					value: parser.name()?,
					directives: parser.directives(Variables::Refused)?,
				},
			})
		})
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
		if self.depth == DEPTH_MAX {
			return Err(ParseError::TooDeep {
				max: DEPTH_MAX,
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
