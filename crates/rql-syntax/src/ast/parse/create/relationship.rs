// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

use crate::{
	ast::{
		ast::create::{AstCreate, AstCreateRelationship, AstRelationshipCardinality, AstRelationshipJunction},
		identifier::MaybeQualifiedTableIdentifier,
		parse::{Parser, create::reject_repeated_key},
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_create_relationship(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let name_token = self.consume_identifier()?;
		let name = self.tokens.fragment(&name_token);

		self.consume_keyword(Keyword::On)?;
		let (source, source_column) = self.parse_relationship_table_with_column(1)?;

		let junction = if self.consume_if(TokenKind::Keyword(Keyword::Through))?.is_some() {
			let (jtable, jcols) = self.parse_relationship_table_with_columns(2)?;
			let mut iter = jcols.into_iter();
			let first = iter.next().unwrap();
			let second = iter.next().unwrap();
			Some(AstRelationshipJunction {
				table: jtable,
				source_column: first,
				target_column: second,
			})
		} else {
			None
		};

		self.consume_keyword(Keyword::References)?;
		let (target, target_column) = self.parse_relationship_table_with_column(1)?;

		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut cardinality: Option<AstRelationshipCardinality> = None;

		let mut seen = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key_token = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			reject_repeated_key(&self.tokens, &mut seen, &key_token)?;
			match self.tokens.text(&key_token) {
				"cardinality" => {
					let value = self.consume_literal(Literal::Text)?;
					let text = self.tokens.text(&value);
					let parsed = AstRelationshipCardinality::parse(text);
					match parsed {
						Some(c) => cardinality = Some(c),
						None => {
							let fragment = self.tokens.fragment(&value);
							return Err(ValueError::from(TypeError::Ast {
								kind: AstErrorKind::UnexpectedToken {
									expected: "'1:1', 'N:1', '1:N', or 'N:M'"
										.to_string(),
								},
								message: format!(
									"unknown relationship cardinality `{}`: expected '1:1', 'N:1', '1:N', or 'N:M'",
									text
								),
								fragment,
							}));
						}
					}
				}
				_other => {
					let fragment = self.tokens.fragment(&key_token);
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "'cardinality'".to_string(),
						},
						message: format!(
							"unexpected key `{}`: relationship WITH block accepts only 'cardinality'",
							fragment.text()
						),
						fragment,
					}));
				}
			}

			self.skip_new_line()?;
			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		let cardinality = cardinality.ok_or_else(|| {
			ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "WITH { cardinality: '<value>' }".to_string(),
				},
				message: "CREATE RELATIONSHIP requires 'cardinality' in WITH block".to_string(),
				fragment: self.tokens.fragment(&token),
			})
		})?;

		if cardinality.requires_junction() && junction.is_none() {
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "THROUGH <table>(<src>, <tgt>)".to_string(),
				},
				message: "N:M relationship requires a THROUGH junction table".to_string(),
				fragment: name.to_owned(),
			}));
		}
		if !cardinality.requires_junction() && junction.is_some() {
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "no THROUGH clause".to_string(),
				},
				message: "THROUGH junction is only allowed for N:M cardinality".to_string(),
				fragment: name.to_owned(),
			}));
		}

		Ok(AstCreate::Relationship(AstCreateRelationship {
			token: self.tokens.fragment(&token),
			name,
			source,
			source_column,
			target,
			target_column,
			junction,
			cardinality,
		}))
	}

	fn parse_relationship_table_with_column(
		&mut self,
		_count: usize,
	) -> Result<(MaybeQualifiedTableIdentifier, Fragment), ValueError> {
		let (table, mut cols) = self.parse_relationship_table_with_columns(1)?;
		Ok((table, cols.pop().unwrap()))
	}

	fn parse_relationship_table_with_columns(
		&mut self,
		count: usize,
	) -> Result<(MaybeQualifiedTableIdentifier, Vec<Fragment>), ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let table_name = segments.pop().unwrap().into_fragment();
		let table_namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let table = MaybeQualifiedTableIdentifier::new(table_name).with_namespace(table_namespace);

		self.consume_operator(Operator::OpenParen)?;
		let mut cols = Vec::with_capacity(count);
		loop {
			let col_token = self.consume_identifier()?;
			cols.push(self.tokens.fragment(&col_token));
			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_some() {
				continue;
			}
			break;
		}
		self.consume_operator(Operator::CloseParen)?;

		if cols.len() != count {
			let fragment = table.name.to_owned();
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: format!("{} column name(s)", count),
				},
				message: format!(
					"expected {} column name(s) in parentheses, found {}",
					count,
					cols.len()
				),
				fragment,
			}));
		}
		Ok((table, cols))
	}
}
