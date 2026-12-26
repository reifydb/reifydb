// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	document::{
		Definition,
		position::Positioned,
		service::{
			DirectiveDefinition, DirectiveLocation, EnumValueDefinition, FieldDefinition,
			InputValueDefinition, SchemaDefinition, TypeDefinition, TypeKind,
		},
	},
	parse::{
		error::ParseError,
		parser::{Parser, Variables},
		token::TokenKind,
	},
};

impl Parser<'_> {
	pub(crate) fn schema(
		&mut self,
		description: Option<Positioned<String>>,
		extend: bool,
	) -> Result<Definition, ParseError> {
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

	pub(crate) fn type_definition(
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

	pub(crate) fn directive_definition(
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
					value_by_default: parser.value_by_default()?,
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
}
