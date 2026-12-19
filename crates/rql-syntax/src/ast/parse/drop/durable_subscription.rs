// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::drop::{AstDrop, AstDropDurableSubscription},
		identifier::MaybeQualifiedDeferredViewIdentifier,
		parse::Parser,
	},
	token::token::{Token, TokenKind},
};

impl Parser {
	pub(crate) fn parse_drop_durable_subscription(
		&mut self,
		token: Token<TokenKind>,
	) -> Result<AstDrop, ValueError> {
		let if_exists = self.parse_if_exists()?;
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		Ok(AstDrop::DurableSubscription(AstDropDurableSubscription {
			token: self.tokens.fragment(&token),
			if_exists,
			subscription: MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace),
		}))
	}
}
