// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use crate::{
	ast::{
		ast::{
			column::{
				AstColumnProperty, AstColumnPropertyEntry, AstColumnPropertyKind, AstColumnToCreate,
				AstCreateColumnProperty, AstCreatePrimaryKey, AstIndexColumn, AstPrimaryKey,
				AstSortDirection, AstType, AstTypeParameter,
			},
			create::AstCreate,
		},
		identifier::{MaybeQualifiedDictionaryIdentifier, MaybeQualifiedTableIdentifier},
		parse::{Parser, create::unexpected_option},
	},
	print::precedence::Precedence,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	fn parse_primary_keyinition(&mut self) -> Result<AstPrimaryKey, ValueError> {
		let mut columns = Vec::new();

		self.consume_operator(Operator::OpenCurly)?;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let column = self.parse_column_identifier()?;

			let sort_direction = if self.current()?.is_operator(Operator::Colon) {
				self.consume_operator(Operator::Colon)?;

				if self.current()?.is_keyword(Keyword::Asc) {
					self.consume_keyword(Keyword::Asc)?;
					AstSortDirection::Asc
				} else if self.current()?.is_keyword(Keyword::Desc) {
					self.consume_keyword(Keyword::Desc)?;
					AstSortDirection::Desc
				} else {
					let token = self.current()?;
					return Err(unexpected_option(&self.tokens, &token, "'asc' or 'desc'"));
				}
			} else {
				AstSortDirection::Desc
			};

			columns.push(AstIndexColumn {
				column,
				order: Some(sort_direction),
			});

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let token = self.current()?;
			return Err(unexpected_option(&self.tokens, &token, "',' or '}'"));
		}

		self.consume_operator(Operator::CloseCurly)?;

		if columns.is_empty() {
			let fragment = self.current().map(|t| self.tokens.fragment(&t))?;
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "at least one column in primary key".to_string(),
				},
				message: format!(
					"Unexpected token: expected {}, got {}",
					"at least one column in primary key",
					fragment.text()
				),
				fragment,
			}));
		}

		Ok(AstPrimaryKey {
			columns,
		})
	}

	pub(crate) fn parse_create_primary_key(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		self.consume_keyword(Keyword::On)?;

		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let table = MaybeQualifiedTableIdentifier::new(name).with_namespace(namespace);

		let pk_def = self.parse_primary_keyinition()?;

		Ok(AstCreate::PrimaryKey(AstCreatePrimaryKey {
			token: self.tokens.fragment(&token),
			table,
			columns: pk_def.columns,
		}))
	}

	pub(crate) fn parse_create_column_property(
		&mut self,
		token: Token<TokenKind>,
	) -> Result<AstCreate, ValueError> {
		self.consume_keyword(Keyword::On)?;

		let column = self.parse_column_identifier()?;

		self.consume_operator(Operator::OpenCurly)?;

		let mut properties = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let kind_token = self.consume_identifier()?;
			let kind = match self.tokens.text(&kind_token) {
				"saturation" => AstColumnPropertyKind::Saturation,
				"default" => AstColumnPropertyKind::Default,
				_ => {
					let fragment = self.tokens.fragment(&kind_token);
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::InvalidPolicy,
						message: format!("Invalid property token: {}", fragment.text()),
						fragment,
					}));
				}
			};

			self.consume_operator(Operator::Colon)?;

			let value = Box::new(self.parse_node(Precedence::None)?);

			properties.push(AstColumnPropertyEntry {
				kind,
				value,
			});

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::ColumnProperty(AstCreateColumnProperty {
			token: self.tokens.fragment(&token),
			column,
			properties,
		}))
	}

	pub(crate) fn parse_type(&mut self) -> Result<AstType, ValueError> {
		self.parse_nested(Self::parse_type_inner)
	}

	fn parse_type_inner(&mut self) -> Result<AstType, ValueError> {
		let ty_token = self.consume_identifier()?;

		if self.tokens.text(&ty_token).eq_ignore_ascii_case("option") {
			self.consume_operator(Operator::OpenParen)?;
			let inner = self.parse_type()?;
			self.consume_operator(Operator::CloseParen)?;
			return Ok(AstType::Optional(Box::new(inner)));
		}

		if !self.is_eof() && self.current()?.is_operator(Operator::DoubleColon) {
			self.consume_operator(Operator::DoubleColon)?;
			let name_token = self.consume_identifier()?;
			return Ok(AstType::Qualified {
				namespace: self.tokens.fragment(&ty_token),
				name: self.tokens.fragment(&name_token),
			});
		}

		if !self.is_eof() && self.current()?.is_operator(Operator::OpenParen) {
			Ok(AstType::Parameterized {
				name: self.tokens.fragment(&ty_token),
				params: self.parse_type_parameters()?,
			})
		} else {
			Ok(AstType::Named(self.tokens.fragment(&ty_token)))
		}
	}

	pub(crate) fn parse_type_parameters(&mut self) -> Result<Vec<AstTypeParameter>, ValueError> {
		self.consume_operator(Operator::OpenParen)?;
		let mut params = vec![self.parse_type_parameter()?];
		while self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
			params.push(self.parse_type_parameter()?);
		}
		self.consume_operator(Operator::CloseParen)?;
		Ok(params)
	}

	fn parse_type_parameter(&mut self) -> Result<AstTypeParameter, ValueError> {
		match self.current()?.kind {
			TokenKind::Identifier | TokenKind::Keyword(_) => Ok(AstTypeParameter::Type(self.parse_type()?)),
			TokenKind::Literal(kind) => Ok(AstTypeParameter::Literal(self.parse_literal(kind)?)),
			_ => Ok(AstTypeParameter::Literal(self.parse_literal_number()?)),
		}
	}

	pub(crate) fn parse_columns(&mut self) -> Result<Vec<AstColumnToCreate>, ValueError> {
		let mut result = Vec::new();

		self.consume_operator(Operator::OpenCurly)?;
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
			self.refuse_too_many_columns(result.len())?;
			result.push(self.parse_column()?);

			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
				break;
			};
		}
		self.consume_operator(Operator::CloseCurly)?;
		Ok(result)
	}

	pub(crate) fn parse_column(&mut self) -> Result<AstColumnToCreate, ValueError> {
		let name_identifier = self.parse_identifier_with_hyphens()?;
		self.consume_operator(Operator::Colon)?;
		let ty_token = self.consume_identifier()?;

		let name = name_identifier.into_fragment();

		let ty = if self.tokens.text(&ty_token).eq_ignore_ascii_case("option") {
			self.consume_operator(Operator::OpenParen)?;
			let inner = self.parse_type()?;
			self.consume_operator(Operator::CloseParen)?;
			AstType::Optional(Box::new(inner))
		} else if !self.is_eof() && self.current()?.is_operator(Operator::DoubleColon) {
			self.consume_operator(Operator::DoubleColon)?;
			let name_token = self.consume_identifier()?;
			AstType::Qualified {
				namespace: self.tokens.fragment(&ty_token),
				name: self.tokens.fragment(&name_token),
			}
		} else if !self.is_eof() && self.current()?.is_operator(Operator::OpenParen) {
			AstType::Parameterized {
				name: self.tokens.fragment(&ty_token),
				params: self.parse_type_parameters()?,
			}
		} else {
			AstType::Named(self.tokens.fragment(&ty_token))
		};

		let properties = if !self.is_eof() && self.current()?.is_keyword(Keyword::With) {
			self.parse_column_properties()?
		} else {
			vec![]
		};

		Ok(AstColumnToCreate {
			name,
			ty,
			properties,
		})
	}

	fn parse_column_properties(&mut self) -> Result<Vec<AstColumnProperty>, ValueError> {
		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut properties = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key_token = {
				let current = self.current()?;
				match current.kind {
					TokenKind::Identifier => self.consume_identifier()?,
					TokenKind::Keyword(Keyword::Dictionary) => {
						let token = self.advance()?;
						Token {
							kind: TokenKind::Identifier,
							..token
						}
					}
					_ => {
						let fragment = self.tokens.fragment(&current);
						return Err(ValueError::from(TypeError::Ast {
							kind: AstErrorKind::InvalidColumnProperty,
							message: format!(
								"Invalid column property: {}",
								fragment.text()
							),
							fragment,
						}));
					}
				}
			};

			let key = self.tokens.text(&key_token);

			let property = match key {
				"auto_increment" => AstColumnProperty::AutoIncrement,
				"dictionary" => {
					self.consume_operator(Operator::Colon)?;
					let mut segments = self.parse_double_colon_separated_identifiers()?;
					let name = segments.pop().unwrap().into_fragment();
					let namespace: Vec<_> =
						segments.into_iter().map(|s| s.into_fragment()).collect();
					let dict_ident = if namespace.is_empty() {
						MaybeQualifiedDictionaryIdentifier::new(name)
					} else {
						MaybeQualifiedDictionaryIdentifier::new(name).with_namespace(namespace)
					};
					AstColumnProperty::Dictionary(dict_ident)
				}
				"saturation" => {
					self.consume_operator(Operator::Colon)?;
					let value = Box::new(self.parse_node(Precedence::None)?);
					AstColumnProperty::Saturation(value)
				}
				"default" => {
					self.consume_operator(Operator::Colon)?;
					let value = Box::new(self.parse_node(Precedence::None)?);
					AstColumnProperty::Default(value)
				}
				_ => {
					let fragment = self.tokens.fragment(&key_token);
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::InvalidColumnProperty,
						message: format!("Invalid column property: {}", fragment.text()),
						fragment,
					}));
				}
			};

			properties.push(property);

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(properties)
	}
}
