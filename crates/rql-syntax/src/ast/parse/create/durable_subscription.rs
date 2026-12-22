// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_view::{AstCreateDurableSubscription, AstQueueOptions},
		},
		identifier::MaybeQualifiedDeferredViewIdentifier,
		parse::{
			Parser,
			create::{
				DURABLE_SUBSCRIPTION_OPTION_KEYS, duplicate_key, unexpected_option,
				unexpected_queue_option,
			},
		},
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_durable_subscription(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let subscription = MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace);
		let columns = self.parse_columns()?;

		let queue = if !self.is_eof() && self.current()?.is_keyword(Keyword::With) {
			self.advance()?;
			self.parse_durable_subscription_with_clause()?
		} else {
			AstQueueOptions::default()
		};

		let Some(as_clause) = self.parse_view_as_clause()? else {
			return Err(unexpected_option(&self.tokens, &self.current()?, "'as'"));
		};

		Ok(AstCreate::DurableSubscription(AstCreateDurableSubscription {
			token: self.tokens.fragment(&token),
			subscription,
			columns,
			queue,
			as_clause,
		}))
	}

	fn parse_durable_subscription_with_clause(&mut self) -> Result<AstQueueOptions, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut queue = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.current()?;
			if self.tokens.text(&key) != "queue" {
				return Err(unexpected_queue_option(
					&self.tokens,
					&key,
					DURABLE_SUBSCRIPTION_OPTION_KEYS,
				));
			}
			if queue.is_some() {
				return Err(duplicate_key(&self.tokens, &key));
			}
			self.advance()?;
			self.consume_operator(Operator::Colon)?;
			queue = Some(self.parse_queue_options()?);

			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(queue.unwrap_or_default())
	}
}
