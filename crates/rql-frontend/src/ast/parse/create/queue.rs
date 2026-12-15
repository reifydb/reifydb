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
		},
		identifier::MaybeQualifiedQueueIdentifier,
		parse::{
			Parser,
			create::{
				PARTITION_KEY_FORMS, QUEUE_DEDUPLICATE_KEYS, QUEUE_DONE_KEYS, QUEUE_FIFO_KEYS,
				QUEUE_OPTION_KEYS, QUEUE_RETRY_KEYS, TIME_VALUES, duplicate_queue_dispatch,
				missing_queue_dispatch, unexpected_queue_option,
			},
		},
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Literal, Token, TokenKind},
	},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_queue(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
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

			loop {
				self.skip_new_line()?;

				if self.current()?.is_operator(Operator::CloseCurly) {
					break;
				}

				let key = self.consume_queue_option_key(QUEUE_OPTION_KEYS)?;
				self.consume_operator(Operator::Colon)?;

				match key.fragment.text() {
					"partition" => {
						partition_by = self.parse_partition_config()?;
					}
					"fifo" => {
						if dispatch.is_some() {
							return Err(duplicate_queue_dispatch(&key));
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
					_other => return Err(unexpected_queue_option(&key, QUEUE_OPTION_KEYS)),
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
			return Err(missing_queue_dispatch(&token));
		};

		Ok(AstCreate::Queue(AstCreateQueue {
			token,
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

	pub(crate) fn parse_queue_fifo(&mut self, token: Token<'bump>) -> Result<AstQueueFifo<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut ordered_by = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_FIFO_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"ordered_by" => {
					ordered_by = Some(self.consume_identifier()?);
				}
				_other => return Err(unexpected_queue_option(&key, QUEUE_FIFO_KEYS)),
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
			token,
			ordered_by,
		})
	}

	fn parse_queue_deduplicate(&mut self, token: Token<'bump>) -> Result<AstQueueDeduplicate<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut by = Vec::new();
		let mut ttl = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_DEDUPLICATE_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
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
				_other => return Err(unexpected_queue_option(&key, QUEUE_DEDUPLICATE_KEYS)),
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
			token,
			by,
			ttl,
		})
	}

	pub(crate) fn parse_queue_done(&mut self) -> Result<AstQueueDone<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut done = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_DONE_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"done" => {
					done = Some(self.consume_duration("'done'")?);
				}
				_other => return Err(unexpected_queue_option(&key, QUEUE_DONE_KEYS)),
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
			ttl: done,
		})
	}

	pub(crate) fn parse_queue_retry(&mut self) -> Result<AstQueueRetry<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut attempts = None;
		let mut backoff = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_RETRY_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"attempts" => {
					attempts = Some(self.consume(TokenKind::Literal(Literal::Number))?);
				}
				"backoff" => {
					backoff = Some(self.consume_duration("'backoff'")?);
				}
				_other => return Err(unexpected_queue_option(&key, QUEUE_RETRY_KEYS)),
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
			attempts,
			backoff,
		})
	}

	pub(crate) fn consume_queue_option_key(&mut self, expected: &str) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		match current.kind {
			TokenKind::Identifier => self.consume_identifier(),
			_ => Err(unexpected_queue_option(&current, expected)),
		}
	}

	pub(crate) fn parse_time_declaration(&mut self) -> Result<AstTimeDeclaration<'bump>, ValueError> {
		if let Some(token) = self.consume_if(TokenKind::Literal(Literal::None))? {
			return Ok(AstTimeDeclaration::None(token));
		}

		let keyword = self.consume_identifier()?;

		match keyword.fragment.text().to_ascii_lowercase().as_str() {
			"processing" => Ok(AstTimeDeclaration::Processing(keyword)),
			"event" => {
				self.consume_operator(Operator::OpenParen)?;
				let column = self.consume_identifier()?;
				self.consume_operator(Operator::CloseParen)?;
				Ok(AstTimeDeclaration::Event {
					keyword,
					column,
				})
			}
			_ => {
				let fragment = keyword.fragment.to_owned();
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
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let inner_key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match inner_key.fragment.text() {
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
					let fragment = inner_key.fragment.to_owned();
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
		let texts: Vec<&str> = path.iter().map(|token| token.fragment.text()).collect();
		if self.consume_if(TokenKind::Operator(Operator::OpenParen))?.is_none() {
			if let [name] = texts.as_slice() {
				if self.current()?.is_operator(Operator::Colon) {
					return Err(old_partition_marker(self.current()?, name));
				}
				return Ok(AstPartitionColumn {
					name: name.to_string(),
					form: AstPartitionForm::Bare,
				});
			}
			return Err(unknown_partition_function(&path));
		}
		let form = match texts.as_slice() {
			["dictionary", "id"] => AstPartitionForm::Id,
			["dictionary", "value"] => AstPartitionForm::Value,
			_ => return Err(unknown_partition_function(&path)),
		};
		let name = self.consume_identifier()?.fragment.text().to_string();
		self.consume_operator(Operator::CloseParen)?;
		Ok(AstPartitionColumn {
			name,
			form,
		})
	}
}

fn unknown_partition_function(path: &[Token<'_>]) -> ValueError {
	let fragment = Fragment::merge_all(path.iter().map(|token| token.fragment.to_owned()));
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: PARTITION_KEY_FORMS.to_string(),
		},
		message: format!("expected {} in a partition, found `{}`", PARTITION_KEY_FORMS, fragment.text()),
		fragment,
	})
}

fn old_partition_marker(colon: Token<'_>, name: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "',' or '}'".to_string(),
		},
		message: format!(
			"unexpected `:` after partition column `{}`: key a dictionary column with dictionary::id({}) or dictionary::value({})",
			name, name, name
		),
		fragment: colon.fragment.to_owned(),
	})
}
