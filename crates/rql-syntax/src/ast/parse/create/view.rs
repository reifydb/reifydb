// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	ast::{
		ast::{
			AstStatement,
			create::AstCreate,
			create_object::{AstPartitionColumn, AstQueueDispatch, AstViewWithClause},
			create_view::{
				AstCreateDeferredView, AstCreateTransactionalView, AstQueueOptions,
				AstQueueViewOptions, AstViewStorageKind,
			},
		},
		identifier::{MaybeQualifiedDeferredViewIdentifier, MaybeQualifiedTransactionalViewIdentifier},
		parse::{
			Parser,
			create::{
				QUEUE_VIEW_OPTION_KEYS, ViewStorageKindHint, duplicate_queue_dispatch,
				missing_queue_view_dispatch, reject_repeated_key, unexpected_option,
				unexpected_queue_option, unsupported_queue_view_option,
			},
		},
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
	pub(crate) fn parse_deferred_view(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let view = MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace);

		let clause = if !self.is_eof() && self.current()?.is_keyword(Keyword::With) {
			self.advance()?;
			self.parse_view_with_clause()?
		} else {
			AstViewWithClause::default()
		};
		let AstViewWithClause {
			settings,
			partition_by,
		} = clause;

		let as_clause = if self.consume_if(TokenKind::Operator(Operator::As))?.is_some() {
			self.consume_operator(Operator::OpenCurly)?;

			let mut query_nodes = Vec::new();
			let mut has_pipes = false;

			loop {
				if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
					break;
				}

				let node = self.parse_node(Precedence::None)?;
				query_nodes.push(node);

				if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
					self.advance()?;
					has_pipes = true;
				} else {
					self.consume_if(TokenKind::Separator(Separator::NewLine))?;
				}
			}

			self.consume_operator(Operator::CloseCurly)?;

			Some(AstStatement {
				nodes: query_nodes,
				has_pipes,
				is_output: false,
				rql: Fragment::None,
			})
		} else {
			None
		};

		Ok(AstCreate::DeferredView(AstCreateDeferredView {
			token: self.tokens.fragment(&token),
			view,
			columns,
			as_clause,
			storage_kind: AstViewStorageKind::Table {
				partition_by,
			},
			settings,
			queue: None,
		}))
	}

	pub(crate) fn consume_word(&mut self, word: &str) -> Result<bool, ValueError> {
		if self.is_eof() {
			return Ok(false);
		}
		let current = self.current()?;
		if current.kind == TokenKind::Identifier && self.tokens.text(&current).eq_ignore_ascii_case(word) {
			self.advance()?;
			return Ok(true);
		}
		Ok(false)
	}

	pub(crate) fn expect_word(&mut self, word: &str) -> Result<(), ValueError> {
		if self.consume_word(word)? {
			return Ok(());
		}
		Err(unexpected_option(&self.tokens, &self.current()?, &format!("'{}'", word)))
	}

	pub(crate) fn parse_deferred_view_with_storage(
		&mut self,
		token: Token<TokenKind>,
		hint: ViewStorageKindHint,
	) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let view = MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace);

		let (storage_kind, settings) = self.parse_view_storage_with_clause(hint)?;

		let as_clause = self.parse_view_as_clause()?;

		Ok(AstCreate::DeferredView(AstCreateDeferredView {
			token: self.tokens.fragment(&token),
			view,
			columns,
			as_clause,
			storage_kind,
			settings,
			queue: None,
		}))
	}

	pub(crate) fn parse_deferred_queue_view(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;
		let view = MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace);

		self.consume_keyword(Keyword::With)?;
		let AstQueueOptions {
			partition_by,
			dispatch,
			done,
			retry,
		} = self.parse_queue_options()?;

		let Some(dispatch) = dispatch else {
			return Err(missing_queue_view_dispatch(&self.tokens, &token));
		};

		let as_clause = self.parse_view_as_clause()?;

		Ok(AstCreate::DeferredView(AstCreateDeferredView {
			token: self.tokens.fragment(&token),
			view,
			columns,
			as_clause,
			storage_kind: AstViewStorageKind::Queue {
				partition_by,
			},
			settings: None,
			queue: Some(AstQueueViewOptions {
				dispatch,
				done,
				retry,
			}),
		}))
	}

	pub(crate) fn parse_queue_options(&mut self) -> Result<AstQueueOptions, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
		let mut dispatch = None;
		let mut done = None;
		let mut retry = None;

		let mut seen = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_VIEW_OPTION_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			if !matches!(self.tokens.text(&key), "fifo" | "deduplicate") {
				reject_repeated_key(&self.tokens, &mut seen, &key)?;
			}
			match self.tokens.text(&key) {
				"partition" => partition_by = self.parse_partition_config()?,
				"fifo" => {
					if dispatch.is_some() {
						return Err(duplicate_queue_dispatch(&self.tokens, &key));
					}
					dispatch = Some(AstQueueDispatch::Fifo(self.parse_queue_fifo(key)?));
				}
				"retention" => done = Some(self.parse_queue_done()?),
				"retry" => retry = Some(self.parse_queue_retry()?),
				"deduplicate" => {
					return Err(unsupported_queue_view_option(
						&self.tokens,
						&key,
						"every upstream change must become a new item",
					));
				}
				"time" => {
					return Err(unsupported_queue_view_option(
						&self.tokens,
						&key,
						"a queue view item takes its time from the source row",
					));
				}
				"row" | "eviction" => {
					return Err(unsupported_queue_view_option(
						&self.tokens,
						&key,
						"queue items leave by ack and retention, not by row ttl or eviction",
					));
				}
				_ => return Err(unexpected_queue_option(&self.tokens, &key, QUEUE_VIEW_OPTION_KEYS)),
			}

			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstQueueOptions {
			partition_by,
			dispatch,
			done,
			retry,
		})
	}

	pub(crate) fn parse_transactional_view(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let view = MaybeQualifiedTransactionalViewIdentifier::new(name).with_namespace(namespace);

		let AstViewWithClause {
			settings,
			partition_by,
		} = if !self.is_eof() && self.current()?.is_keyword(Keyword::With) {
			self.advance()?;
			self.parse_view_with_clause()?
		} else {
			AstViewWithClause::default()
		};

		let as_clause = if self.consume_if(TokenKind::Operator(Operator::As))?.is_some() {
			self.consume_operator(Operator::OpenCurly)?;

			let mut query_nodes = Vec::new();
			let mut has_pipes = false;

			loop {
				if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
					break;
				}

				let node = self.parse_node(Precedence::None)?;
				query_nodes.push(node);

				if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
					self.advance()?;
					has_pipes = true;
				} else {
					self.consume_if(TokenKind::Separator(Separator::NewLine))?;
				}
			}

			self.consume_operator(Operator::CloseCurly)?;

			Some(AstStatement {
				nodes: query_nodes,
				has_pipes,
				is_output: false,
				rql: Fragment::None,
			})
		} else {
			None
		};

		Ok(AstCreate::TransactionalView(AstCreateTransactionalView {
			token: self.tokens.fragment(&token),
			view,
			columns,
			as_clause,
			storage_kind: AstViewStorageKind::Table {
				partition_by,
			},
			settings,
		}))
	}

	pub(crate) fn parse_transactional_view_with_storage(
		&mut self,
		token: Token<TokenKind>,
		hint: ViewStorageKindHint,
	) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let view = MaybeQualifiedTransactionalViewIdentifier::new(name).with_namespace(namespace);

		let (storage_kind, settings) = self.parse_view_storage_with_clause(hint)?;

		let as_clause = self.parse_view_as_clause()?;

		Ok(AstCreate::TransactionalView(AstCreateTransactionalView {
			token: self.tokens.fragment(&token),
			view,
			columns,
			as_clause,
			storage_kind,
			settings,
		}))
	}
}
