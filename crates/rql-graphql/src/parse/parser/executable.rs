// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::replace;

use crate::{
	document::{
		Definition, SelectionId,
		executable::{
			Field, FragmentDefinition, FragmentSpread, InlineFragment, OperationDefinition, OperationType,
			Selection, SelectionSet, VariableDefinition,
		},
		position::Positioned,
		value::Name,
	},
	parse::{
		error::ParseError,
		parser::{Parser, Variables},
		token::TokenKind,
	},
};

enum OpenSelection {
	Field(Positioned<Field>),
	InlineFragment(SelectionId),
}

impl Parser<'_> {
	pub(crate) fn operation(&mut self, description: Option<Positioned<String>>) -> Result<Definition, ParseError> {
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

	pub(crate) fn operation_type(&mut self) -> Result<Positioned<OperationType>, ParseError> {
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

	pub(crate) fn fragment(&mut self, description: Option<Positioned<String>>) -> Result<Definition, ParseError> {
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
					value_by_default: parser.value_by_default()?,
					directives: parser.directives(Variables::Refused)?,
				},
			})
		})
	}
}
