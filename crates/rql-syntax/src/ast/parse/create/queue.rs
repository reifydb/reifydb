// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::{
				AstCreateQueue, AstPartitionColumn, AstPartitionForm, AstQueueDeduplicate,
				AstQueueDispatch, AstQueueDone, AstQueueFifo, AstQueueRetry, AstTimeDeclaration,
			},
			token::AstToken,
		},
		identifier::MaybeQualifiedQueueIdentifier,
		parse::{
			Parser,
			create::{
				PARTITION_KEY_FORMS, QUEUE_DEDUPLICATE_KEYS, QUEUE_DONE_KEYS, QUEUE_FIFO_KEYS,
				QUEUE_OPTION_KEYS, QUEUE_RETRY_KEYS, TIME_VALUES, duplicate_queue_dispatch,
				missing_queue_dispatch, reject_repeated_key, unexpected_queue_option,
			},
		},
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind, Tokens},
	},
};

impl Parser {
	pub(crate) fn parse_queue(&mut self, token: Token<TokenKind>) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
		let mut dispatch = None;
		let mut deduplicate = None;
		let mut done = None;
		let mut retry = None;
		let mut time_declaration = AstTimeDeclaration::default();

		if (self.consume_if(TokenKind::Keyword(Keyword::With))?).is_some() {
			self.consume_operator(Operator::OpenCurly)?;

			let mut seen = Vec::new();
			loop {
				self.skip_new_line()?;

				if self.current()?.is_operator(Operator::CloseCurly) {
					break;
				}

				let key = self.consume_queue_option_key(QUEUE_OPTION_KEYS)?;
				self.consume_operator(Operator::Colon)?;

				if !matches!(self.tokens.text(&key), "fifo") {
					reject_repeated_key(&self.tokens, &mut seen, &key)?;
				}
				match self.tokens.text(&key) {
					"partition" => {
						partition_by = self.parse_partition_config()?;
					}
					"fifo" => {
						if dispatch.is_some() {
							return Err(duplicate_queue_dispatch(&self.tokens, &key));
						}
						dispatch = Some(AstQueueDispatch::Fifo(self.parse_queue_fifo(key)?));
					}
					"deduplicate" => {
						deduplicate = Some(self.parse_queue_deduplicate(key)?);
					}
					"retention" => {
						done = Some(self.parse_queue_done()?);
					}
					"retry" => {
						retry = Some(self.parse_queue_retry()?);
					}
					"time" => {
						time_declaration = self.parse_time_declaration()?;
					}
					_other => {
						return Err(unexpected_queue_option(
							&self.tokens,
							&key,
							QUEUE_OPTION_KEYS,
						));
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
		}

		let queue = MaybeQualifiedQueueIdentifier::new(name).with_namespace(namespace);

		let Some(dispatch) = dispatch else {
			return Err(missing_queue_dispatch(&self.tokens, &token));
		};

		Ok(AstCreate::Queue(AstCreateQueue {
			token: self.tokens.fragment(&token),
			queue,
			columns,
			partition_by,
			dispatch,
			deduplicate,
			done,
			retry,
			time_declaration,
		}))
	}

	pub(crate) fn parse_queue_fifo(&mut self, token: Token<TokenKind>) -> Result<AstQueueFifo, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut ordered_by = None;

		let mut seen = Vec::new();
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_FIFO_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			reject_repeated_key(&self.tokens, &mut seen, &key)?;
			match self.tokens.text(&key) {
				"ordered_by" => {
					ordered_by = Some(self.consume_identifier()?);
				}
				_other => return Err(unexpected_queue_option(&self.tokens, &key, QUEUE_FIFO_KEYS)),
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

		Ok(AstQueueFifo {
			token: self.tokens.fragment(&token),
			ordered_by: ordered_by.map(|t| self.tokens.fragment(&t)),
		})
	}

	fn parse_queue_deduplicate(&mut self, token: Token<TokenKind>) -> Result<AstQueueDeduplicate, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut by = Vec::new();
		let mut ttl = None;

		let mut seen = Vec::new();
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_DEDUPLICATE_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			reject_repeated_key(&self.tokens, &mut seen, &key)?;
			match self.tokens.text(&key) {
				"by" => {
					self.consume_operator(Operator::OpenCurly)?;
					loop {
						self.skip_new_line()?;
						if self.current()?.is_operator(Operator::CloseCurly) {
							break;
						}
						by.push(self.consume_identifier()?);
						if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
							break;
						}
					}
					self.skip_new_line()?;
					self.consume_operator(Operator::CloseCurly)?;
				}
				"ttl" => {
					ttl = Some(self.consume_duration_or_forever()?);
				}
				_other => {
					return Err(unexpected_queue_option(
						&self.tokens,
						&key,
						QUEUE_DEDUPLICATE_KEYS,
					));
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

		Ok(AstQueueDeduplicate {
			token: self.tokens.fragment(&token),
			by: by.iter().map(|t| self.tokens.fragment(t)).collect(),
			ttl: ttl.map(|t| AstToken {
				kind: t.kind,
				fragment: self.tokens.fragment(&t),
			}),
		})
	}

	pub(crate) fn parse_queue_done(&mut self) -> Result<AstQueueDone, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut done = None;

		let mut seen = Vec::new();
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_DONE_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			reject_repeated_key(&self.tokens, &mut seen, &key)?;
			match self.tokens.text(&key) {
				"done" => {
					done = Some(self.consume_duration("'done'")?);
				}
				_other => return Err(unexpected_queue_option(&self.tokens, &key, QUEUE_DONE_KEYS)),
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

		Ok(AstQueueDone {
			ttl: done.map(|t| AstToken {
				kind: t.kind,
				fragment: self.tokens.fragment(&t),
			}),
		})
	}

	pub(crate) fn parse_queue_retry(&mut self) -> Result<AstQueueRetry, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut attempts = None;
		let mut backoff = None;

		let mut seen = Vec::new();
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_RETRY_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			reject_repeated_key(&self.tokens, &mut seen, &key)?;
			match self.tokens.text(&key) {
				"attempts" => {
					attempts = Some(self.consume(TokenKind::Literal(Literal::Number))?);
				}
				"backoff" => {
					backoff = Some(self.consume_duration("'backoff'")?);
				}
				_other => return Err(unexpected_queue_option(&self.tokens, &key, QUEUE_RETRY_KEYS)),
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

		Ok(AstQueueRetry {
			attempts: attempts.map(|t| self.tokens.fragment(&t)),
			backoff: backoff.map(|t| AstToken {
				kind: t.kind,
				fragment: self.tokens.fragment(&t),
			}),
		})
	}

	pub(crate) fn consume_queue_option_key(&mut self, expected: &str) -> Result<Token<TokenKind>, ValueError> {
		let current = self.current()?;
		match current.kind {
			TokenKind::Identifier => self.consume_identifier(),
			_ => Err(unexpected_queue_option(&self.tokens, &current, expected)),
		}
	}

	pub(crate) fn parse_time_declaration(&mut self) -> Result<AstTimeDeclaration, ValueError> {
		let keyword = self.consume_identifier()?;

		match self.tokens.text(&keyword).to_ascii_lowercase().as_str() {
			"processing" => Ok(AstTimeDeclaration::Processing(self.tokens.fragment(&keyword))),
			"event" => {
				self.consume_operator(Operator::OpenParen)?;
				let column = self.consume_identifier()?;
				self.consume_operator(Operator::CloseParen)?;
				Ok(AstTimeDeclaration::Event {
					keyword: self.tokens.fragment(&keyword),
					column: self.tokens.fragment(&column),
				})
			}
			_ => {
				let fragment = self.tokens.fragment(&keyword);
				Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: TIME_VALUES.to_string(),
					},
					message: format!("expected {}, found `{}`", TIME_VALUES, fragment.text()),
					fragment,
				}))
			}
		}
	}

	pub(crate) fn parse_partition_config(&mut self) -> Result<Vec<AstPartitionColumn>, ValueError> {
		let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
		self.consume_operator(Operator::OpenCurly)?;
		let mut seen = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let inner_key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			reject_repeated_key(&self.tokens, &mut seen, &inner_key)?;
			match self.tokens.text(&inner_key) {
				"by" => {
					self.consume_operator(Operator::OpenCurly)?;
					loop {
						self.skip_new_line()?;
						if self.current()?.is_operator(Operator::CloseCurly) {
							break;
						}
						partition_by.push(self.parse_partition_column()?);
						if self.consume_if(TokenKind::Separator(Separator::Comma))?.is_none() {
							break;
						}
					}
					self.consume_operator(Operator::CloseCurly)?;
				}
				_other => {
					let fragment = self.tokens.fragment(&inner_key);
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "'by'".to_string(),
						},
						message: format!(
							"Unexpected token: expected {}, got {}",
							"'by'",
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
		Ok(partition_by)
	}

	fn parse_partition_column(&mut self) -> Result<AstPartitionColumn, ValueError> {
		let mut path = vec![self.consume_identifier()?];
		while self.consume_if(TokenKind::Operator(Operator::DoubleColon))?.is_some() {
			path.push(self.consume_identifier()?);
		}
		let texts: Vec<String> = path.iter().map(|token| self.tokens.text(token).to_string()).collect();
		if self.consume_if(TokenKind::Operator(Operator::OpenParen))?.is_none() {
			if let [name] = texts.as_slice() {
				if self.current()?.is_operator(Operator::Colon) {
					return Err(old_partition_marker(&self.tokens, self.current()?, name));
				}
				return Ok(AstPartitionColumn {
					name: name.to_string(),
					form: AstPartitionForm::Bare,
				});
			}
			return Err(unknown_partition_function(&self.tokens, &path));
		}
		let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
		let form = match texts.as_slice() {
			["dictionary", "id"] => AstPartitionForm::Id,
			["dictionary", "value"] => AstPartitionForm::Value,
			_ => return Err(unknown_partition_function(&self.tokens, &path)),
		};
		let name = self.consume_identifier().map(|t| self.tokens.text(&t).to_string())?;
		self.consume_operator(Operator::CloseParen)?;
		Ok(AstPartitionColumn {
			name,
			form,
		})
	}
}

fn unknown_partition_function(tokens: &Tokens<TokenKind>, path: &[Token<TokenKind>]) -> ValueError {
	let fragment = Fragment::merge_all(path.iter().map(|token| tokens.fragment(token)));
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: PARTITION_KEY_FORMS.to_string(),
		},
		message: format!("expected {} in a partition, found `{}`", PARTITION_KEY_FORMS, fragment.text()),
		fragment,
	})
}

fn old_partition_marker(tokens: &Tokens<TokenKind>, colon: Token<TokenKind>, name: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "',' or '}'".to_string(),
		},
		message: format!(
			"unexpected `:` after partition column `{}`: key a dictionary column with dictionary::id({}) or dictionary::value({})",
			name, name, name
		),
		fragment: tokens.fragment(&colon),
	})
}
