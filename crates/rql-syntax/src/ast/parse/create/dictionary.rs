// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::{AstCreateDictionary, AstCreateSumType, AstVariant},
		},
		identifier::{MaybeQualifiedDictionaryIdentifier, MaybeQualifiedSumTypeIdentifier},
		parse::Parser,
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_dictionary(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let if_not_exists = if (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			true
		} else {
			false
		};

		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let dictionary = if namespace.is_empty() {
			MaybeQualifiedDictionaryIdentifier::new(name)
		} else {
			MaybeQualifiedDictionaryIdentifier::new(name).with_namespace(namespace)
		};

		self.consume_keyword(Keyword::For)?;
		let value_type = self.parse_type()?;

		self.consume_operator(Operator::As)?;
		let id_type = self.parse_type()?;

		Ok(AstCreate::Dictionary(AstCreateDictionary {
			token: self.tokens.fragment(&token),
			if_not_exists,
			dictionary,
			value_type,
			id_type,
		}))
	}

	pub(crate) fn parse_enum(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let if_not_exists = if (self.consume_if(TokenKind::Keyword(Keyword::If))?).is_some() {
			self.consume_operator(Operator::Not)?;
			self.consume_keyword(Keyword::Exists)?;
			true
		} else {
			false
		};

		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name_frag = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let sumtype_ident = if namespace.is_empty() {
			MaybeQualifiedSumTypeIdentifier::new(name_frag)
		} else {
			MaybeQualifiedSumTypeIdentifier::new(name_frag).with_namespace(namespace)
		};

		self.consume_operator(Operator::OpenCurly)?;
		let mut variants = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let variant_name = self.parse_identifier_with_hyphens()?.into_fragment();

			let columns = if !self.is_eof() && self.current()?.is_operator(Operator::OpenCurly) {
				self.parse_columns()?
			} else {
				Vec::new()
			};

			variants.push(AstVariant {
				name: variant_name,
				columns,
			});

			self.skip_new_line()?;
			if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
				self.skip_new_line()?;
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Enum(AstCreateSumType {
			token: self.tokens.fragment(&token),
			if_not_exists,
			name: sumtype_ident,
			variants,
		}))
	}
}
