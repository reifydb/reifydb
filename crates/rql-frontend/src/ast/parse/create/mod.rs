// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::{
		procedure::RunAs,
		queue::{QueueDispatch, QueueDone, QueueRetry},
		ringbuffer::EvictionVisibility,
	},
	sort::SortDirection,
};
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::identity::IdentityKind,
};

use crate::{
	ast::{
		ast::{
			AstBindingProtocolKind, AstColumnProperty, AstColumnPropertyEntry, AstColumnPropertyKind,
			AstColumnSettings, AstColumnToCreate, AstCreate, AstCreateColumnProperty,
			AstCreateDeferredView, AstCreateDeferredWindowedViewGroup, AstCreateDictionary, AstCreateEvent,
			AstCreateHandler, AstCreateMigration, AstCreateNamespace, AstCreatePrimaryKey,
			AstCreateProcedure, AstCreateQueue, AstCreateRelationship, AstCreateRemoteNamespace,
			AstCreateRingBuffer, AstCreateSeries, AstCreateSumType, AstCreateTable, AstCreateTest,
			AstCreateTransactionalView, AstIndexColumn, AstOperatorWithEntry, AstOperatorWithKey,
			AstPersistent, AstPolicyTargetType, AstPrimaryKey, AstProcedureParam, AstQueueDeduplicate,
			AstQueueDispatch, AstQueueDone, AstQueueFifo, AstQueueRetry, AstQueueViewOptions,
			AstRelationshipCardinality, AstRelationshipJunction, AstRowSettings, AstSeriesEncoding,
			AstStatement, AstTimeDeclaration, AstTimestampPrecision, AstTtl, AstType, AstTypeParameter,
			AstVariant, AstViewStorageKind, AstViewWithClause, AstWindowedViewGroupMember,
		},
		identifier::{
			MaybeQualifiedDeferredViewIdentifier, MaybeQualifiedDictionaryIdentifier,
			MaybeQualifiedNamespaceIdentifier, MaybeQualifiedProcedureIdentifier,
			MaybeQualifiedQueueIdentifier, MaybeQualifiedRingBufferIdentifier,
			MaybeQualifiedSeriesIdentifier, MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier,
			MaybeQualifiedTestIdentifier, MaybeQualifiedTransactionalViewIdentifier,
		},
		parse::{Parser, Precedence},
	},
	bump::{BumpBox, BumpFragment},
	diagnostic::AstError,
	token::{
		keyword::{
			FOREVER, Keyword,
			Keyword::{
				Create, Deferred, Dictionary, Exists, For, If, Namespace, Remote, Replace, Ringbuffer,
				Series, Subscription, Table, Test, Transactional, View,
			},
		},
		operator::{
			Operator,
			Operator::{Colon, Not, Or},
		},
		separator::{Separator, Separator::Comma},
		token::{Literal, Token, TokenKind},
	},
};

const QUEUE_OPTION_KEYS: &str = "'partition', 'fifo', 'deduplicate', 'retention', 'retry', or 'time'";
const TIME_VALUES: &str = "'none', 'event(<column>)', or 'processing'";
const QUEUE_VIEW_OPTION_KEYS: &str = "'partition', 'fifo', 'retention', or 'retry'";
const QUEUE_FIFO_KEYS: &str = "'ordered_by'";
const QUEUE_DEDUPLICATE_KEYS: &str = "'by' or 'ttl'";
const QUEUE_DONE_KEYS: &str = "'done'";
const QUEUE_RETRY_KEYS: &str = "'attempts' or 'backoff'";
const ROW_CONFIG_KEYS: &str = "'ttl', 'persistent', or 'on'";
const EVICTION_REASONS: &str = "'ttl'";
const EVICTION_VALUES: &str = "'visible' or 'silent'";
const SERIES_WITH_KEYS: &str = "'key', 'tag', 'precision', 'partition', 'row', 'time', 'eviction', or 'column'";

fn unexpected_option(token: &Token<'_>, expected: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: expected.to_string(),
		},
		message: format!("expected {}, found `{}`", expected, token.fragment.text()),
		fragment: token.fragment.to_owned(),
	})
}

fn unexpected_queue_option(token: &Token<'_>, expected: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: expected.to_string(),
		},
		message: format!("expected {}, found `{}`", expected, token.fragment.text()),
		fragment: token.fragment.to_owned(),
	})
}

fn unsupported_queue_view_option(token: &Token<'_>, reason: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: QUEUE_VIEW_OPTION_KEYS.to_string(),
		},
		message: format!("a queue view does not support `{}`: {}", token.fragment.text(), reason),
		fragment: token.fragment.to_owned(),
	})
}

fn missing_queue_view_dispatch(token: &Token<'_>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "'fifo'".to_string(),
		},
		message: "CREATE DEFERRED QUEUE VIEW requires a dispatch block, for example WITH { fifo: {} }"
			.to_string(),
		fragment: token.fragment.to_owned(),
	})
}

fn transactional_queue_view(token: &Token<'_>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "'create deferred queue view'".to_string(),
		},
		message: "a queue view is deferred only".to_string(),
		fragment: token.fragment.to_owned(),
	})
}

fn missing_queue_dispatch(token: &Token<'_>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "'fifo'".to_string(),
		},
		message: "CREATE QUEUE requires a dispatch block, for example WITH { fifo: {} }".to_string(),
		fragment: token.fragment.to_owned(),
	})
}

fn duplicate_queue_dispatch(token: &Token<'_>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "exactly one dispatch block".to_string(),
		},
		message: format!(
			"a queue declares exactly one dispatch block, found a second `{}`",
			token.fragment.text()
		),
		fragment: token.fragment.to_owned(),
	})
}

fn duplicate_eviction(token: &Token<'_>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "a unique `eviction` key".to_string(),
		},
		message: format!("`eviction` must be unique, found a second `{}`", token.fragment.text()),
		fragment: token.fragment.to_owned(),
	})
}

fn duplicate_run_as(token: &Token<'_>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "a unique `run_as` key".to_string(),
		},
		message: format!("`run_as` must be unique, found a second `{}`", token.fragment.text()),
		fragment: token.fragment.to_owned(),
	})
}

fn duplicate_eviction_reason(token: &Token<'_>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "a unique eviction reason".to_string(),
		},
		message: format!(
			"eviction reason `{}` must be unique, found a second `{}`",
			token.fragment.text(),
			token.fragment.text()
		),
		fragment: token.fragment.to_owned(),
	})
}

fn ttl_eviction_without_row_ttl(token: &Token<'_>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "a `row: { ttl: .. }` declaration".to_string(),
		},
		message: "eviction reason `ttl` requires `row: { ttl: .. }`".to_string(),
		fragment: token.fragment.to_owned(),
	})
}

struct ParsedEviction<'bump> {
	ttl: Option<(Token<'bump>, EvictionVisibility)>,
}

fn apply_ttl_eviction<'bump>(
	settings: &mut Option<AstRowSettings<'bump>>,
	eviction: Option<ParsedEviction<'bump>>,
) -> Result<(), ValueError> {
	let Some((token, ttl)) = eviction.and_then(|eviction| eviction.ttl) else {
		return Ok(());
	};
	match settings {
		Some(settings) if settings.ttl.is_some() => settings.ttl_eviction = ttl,
		_ => return Err(ttl_eviction_without_row_ttl(&token)),
	}
	Ok(())
}

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_create(&mut self) -> Result<AstCreate<'bump>, ValueError> {
		let token = self.consume_keyword(Create)?;

		let or_replace = if (self.consume_if(TokenKind::Operator(Or))?).is_some() {
			self.consume_keyword(Replace)?;
			true
		} else {
			false
		};

		if or_replace {
			let fragment = self.current()?.fragment.to_owned();
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "FLOW after CREATE OR REPLACE".to_string(),
				},
				message: format!(
					"Unexpected token: expected {}, got {}",
					"FLOW after CREATE OR REPLACE",
					fragment.text()
				),
				fragment,
			}));
		}

		if (self.consume_if(TokenKind::Keyword(Remote))?).is_some() {
			self.consume_keyword(Namespace)?;
			return self.parse_remote_namespace(token);
		}

		if (self.consume_if(TokenKind::Keyword(Namespace))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Namespace);
			}
			return self.parse_namespace(token);
		}

		if (self.consume_if(TokenKind::Keyword(View))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::View);
			}
			return self.parse_deferred_view(token);
		}

		if (self.consume_if(TokenKind::Keyword(Deferred))?).is_some() {
			if self.consume_word("windowed")? {
				let hint = if (self.consume_if(TokenKind::Keyword(Ringbuffer))?).is_some() {
					ViewStorageKindHint::RingBuffer
				} else if (self.consume_if(TokenKind::Keyword(Series))?).is_some() {
					ViewStorageKindHint::Series
				} else {
					ViewStorageKindHint::Table
				};
				self.consume_keyword(View)?;
				self.expect_word("group")?;
				return self.parse_deferred_windowed_view_group(token, hint);
			}
			if (self.consume_if(TokenKind::Keyword(Ringbuffer))?).is_some() {
				self.consume_keyword(View)?;
				return self.parse_deferred_view_with_storage(token, ViewStorageKindHint::RingBuffer);
			}

			if (self.consume_if(TokenKind::Keyword(Series))?).is_some() {
				self.consume_keyword(View)?;
				return self.parse_deferred_view_with_storage(token, ViewStorageKindHint::Series);
			}
			if (self.consume_if(TokenKind::Keyword(Keyword::Queue))?).is_some() {
				self.consume_keyword(View)?;
				return self.parse_deferred_queue_view(token);
			}
			if (self.consume_if(TokenKind::Keyword(View))?).is_some() {
				return self.parse_deferred_view(token);
			}
			unimplemented!()
		}

		if (self.consume_if(TokenKind::Keyword(Transactional))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Ringbuffer))?).is_some() {
				self.consume_keyword(View)?;
				return self
					.parse_transactional_view_with_storage(token, ViewStorageKindHint::RingBuffer);
			}

			if (self.consume_if(TokenKind::Keyword(Series))?).is_some() {
				self.consume_keyword(View)?;
				return self.parse_transactional_view_with_storage(token, ViewStorageKindHint::Series);
			}
			if let Some(queue) = self.consume_if(TokenKind::Keyword(Keyword::Queue))? {
				return Err(transactional_queue_view(&queue));
			}
			if (self.consume_if(TokenKind::Keyword(View))?).is_some() {
				return self.parse_transactional_view(token);
			}
			unimplemented!()
		}

		if (self.consume_if(TokenKind::Keyword(Table))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Table);
			}
			return self.parse_table(token);
		}

		if (self.consume_if(TokenKind::Keyword(Ringbuffer))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::RingBuffer);
			}
			return self.parse_ringbuffer(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Queue))?).is_some() {
			return self.parse_queue(token);
		}

		if (self.consume_if(TokenKind::Keyword(Dictionary))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Dictionary);
			}
			return self.parse_dictionary(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Enum))?).is_some() {
			return self.parse_enum(token);
		}

		if (self.consume_if(TokenKind::Keyword(Series))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Series);
			}
			return self.parse_series(token);
		}

		if (self.consume_if(TokenKind::Keyword(Subscription))?).is_some() {
			self.consume_keyword(Keyword::Policy)?;
			return self.parse_create_policy(token, AstPolicyTargetType::Subscription);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Primary))?).is_some() {
			self.consume_keyword(Keyword::Key)?;
			return self.parse_create_primary_key(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Column))?).is_some() {
			self.consume_keyword(Keyword::Property)?;
			return self.parse_create_column_property(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Procedure))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Procedure);
			}
			return self.parse_procedure(token);
		}

		if (self.consume_if(TokenKind::Keyword(Test))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Procedure))?).is_some() {
				return self.parse_test_procedure(token);
			}
			return self.parse_test(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Event))?).is_some() {
			return self.parse_event(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Handler))?).is_some() {
			return self.parse_handler(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Authentication))?).is_some() {
			if self.consume_method_word()? {
				return self.parse_create_authentication_method(token);
			}
			return self.parse_create_authentication(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::User))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Attribute))?).is_some() {
				return self.parse_create_identity_attribute(token);
			}
			return self.parse_create_identity(token, IdentityKind::User);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Service))?).is_some() {
			return self.parse_create_identity(token, IdentityKind::Service);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Role))?).is_some() {
			return self.parse_create_role(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Session))?).is_some() {
			self.consume_keyword(Keyword::Policy)?;
			return self.parse_create_policy(token, AstPolicyTargetType::Session);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Feature))?).is_some() {
			self.consume_keyword(Keyword::Policy)?;
			return self.parse_create_policy(token, AstPolicyTargetType::Feature);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Function))?).is_some() {
			self.consume_keyword(Keyword::Policy)?;
			return self.parse_create_policy(token, AstPolicyTargetType::Function);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Migration))?).is_some() {
			return self.parse_migration(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Source))?).is_some() {
			return self.parse_source(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Sink))?).is_some() {
			return self.parse_sink(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Http))?).is_some() {
			self.consume_keyword(Keyword::Binding)?;
			return self.parse_create_binding(token, AstBindingProtocolKind::Http);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Grpc))?).is_some() {
			self.consume_keyword(Keyword::Binding)?;
			return self.parse_create_binding(token, AstBindingProtocolKind::Grpc);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Ws))?).is_some() {
			self.consume_keyword(Keyword::Binding)?;
			return self.parse_create_binding(token, AstBindingProtocolKind::Ws);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Relationship))?).is_some() {
			return self.parse_create_relationship(token);
		}

		if self.peek_is_index_creation()? {
			return self.parse_create_index(token);
		}

		unimplemented!();
	}

	fn parse_procedure(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

		let proc_ident = MaybeQualifiedProcedureIdentifier::new(name).with_namespace(namespace);

		let params = if self.current()?.is_operator(Operator::OpenCurly) {
			self.parse_procedure_params()?
		} else {
			Vec::new()
		};

		let run_as = self.parse_procedure_with()?;

		self.consume_operator(Operator::As)?;

		self.consume_operator(Operator::OpenCurly)?;

		let body_start_pos = self.token_index;

		let mut body = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
				break;
			}

			let node = self.parse_node(Precedence::None)?;
			body.push(node);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
				continue;
			}

			self.consume_if(TokenKind::Separator(Separator::NewLine))?;
			self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
		}

		let body_end_pos = self.token_index;
		let body_source = if body_start_pos < body_end_pos {
			let start = self.tokens[body_start_pos].fragment.offset();
			let end = self.tokens[body_end_pos - 1].fragment.source_end();
			self.source[start..end].trim().to_string()
		} else {
			String::new()
		};

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Procedure(AstCreateProcedure {
			token,
			name: proc_ident,
			params,
			body,
			body_source,
			is_test: false,
			run_as,
		}))
	}

	fn parse_test_procedure(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

		let proc_ident = MaybeQualifiedProcedureIdentifier::new(name).with_namespace(namespace);

		let params = if self.current()?.is_operator(Operator::OpenCurly) {
			self.parse_procedure_params()?
		} else {
			Vec::new()
		};

		let run_as = self.parse_procedure_with()?;

		self.consume_operator(Operator::As)?;

		self.consume_operator(Operator::OpenCurly)?;

		let body_start_pos = self.token_index;

		let mut body = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
				break;
			}

			let node = self.parse_node(Precedence::None)?;
			body.push(node);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
				continue;
			}

			self.consume_if(TokenKind::Separator(Separator::NewLine))?;
			self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
		}

		let body_end_pos = self.token_index;
		let body_source = if body_start_pos < body_end_pos {
			let start = self.tokens[body_start_pos].fragment.offset();
			let end = self.tokens[body_end_pos - 1].fragment.source_end();
			self.source[start..end].trim().to_string()
		} else {
			String::new()
		};

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Procedure(AstCreateProcedure {
			token,
			name: proc_ident,
			params,
			body,
			body_source,
			is_test: true,
			run_as,
		}))
	}

	fn parse_test(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();

		let test_ident = MaybeQualifiedTestIdentifier::new(name).with_namespace(namespace);

		let cases = if !self.is_eof() && self.current()?.kind == TokenKind::Operator(Operator::OpenBracket) {
			let params_start_pos = self.token_index;
			let mut depth = 0u32;
			loop {
				let tok = &self.tokens[self.token_index];
				match tok.kind {
					TokenKind::Operator(Operator::OpenBracket) => depth += 1,
					TokenKind::Operator(Operator::CloseBracket) => {
						depth -= 1;
						if depth == 0 {
							self.token_index += 1;
							break;
						}
					}
					_ => {}
				}
				self.token_index += 1;
			}
			let params_end_pos = self.token_index;

			let start = self.tokens[params_start_pos].fragment.offset();
			let end = self.tokens[params_end_pos - 1].fragment.offset()
				+ self.tokens[params_end_pos - 1].fragment.text().len();
			Some(self.source[start..end].to_string())
		} else {
			None
		};

		self.consume_operator(Operator::OpenCurly)?;

		let body_start_pos = self.token_index;

		let mut body = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
				break;
			}

			let node = self.parse_node(Precedence::None)?;
			body.push(node);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
				continue;
			}

			self.consume_if(TokenKind::Separator(Separator::NewLine))?;
			self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
		}

		let body_end_pos = self.token_index;
		let body_source = if body_start_pos < body_end_pos {
			let start = self.tokens[body_start_pos].fragment.offset();
			let end = self.tokens[body_end_pos - 1].fragment.source_end();
			self.source[start..end].trim().to_string()
		} else {
			String::new()
		};

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Test(AstCreateTest {
			token,
			name: test_ident,
			cases,
			body,
			body_source,
		}))
	}

	fn parse_procedure_with(&mut self) -> Result<RunAs, ValueError> {
		if self.consume_if(TokenKind::Keyword(Keyword::With))?.is_none() {
			return Ok(RunAs::default());
		}
		self.consume_operator(Operator::OpenCurly)?;

		let mut run_as: Option<RunAs> = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"run_as" => {
					if run_as.is_some() {
						return Err(duplicate_run_as(&key));
					}
					let value = self.current()?;
					if value.kind != TokenKind::Identifier {
						return Err(unexpected_option(&value, "`system` or `caller`"));
					}
					let value = self.consume_identifier()?;
					run_as = Some(match value.fragment.text() {
						"system" => RunAs::System,
						"caller" => RunAs::Caller,
						_ => return Err(unexpected_option(&value, "`system` or `caller`")),
					});
				}
				_ => return Err(unexpected_option(&key, "`run_as`")),
			}

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(run_as.unwrap_or_default())
	}

	fn parse_procedure_params(&mut self) -> Result<Vec<AstProcedureParam<'bump>>, ValueError> {
		let mut params = Vec::new();
		self.consume_operator(Operator::OpenCurly)?;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let name = self.parse_identifier_with_hyphens()?.into_fragment();
			self.consume_operator(Colon)?;
			let param_type = self.parse_type()?;

			params.push(AstProcedureParam {
				name,
				param_type,
			});

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;
		Ok(params)
	}

	fn parse_namespace(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut if_not_exists = if (self.consume_if(TokenKind::Keyword(If))?).is_some() {
			self.consume_operator(Not)?;
			self.consume_keyword(Exists)?;
			true
		} else {
			false
		};

		let segments = self.parse_double_colon_separated_identifiers()?;

		if !if_not_exists && (self.consume_if(TokenKind::Keyword(If))?).is_some() {
			self.consume_operator(Not)?;
			self.consume_keyword(Exists)?;
			if_not_exists = true;
		}

		let namespace = MaybeQualifiedNamespaceIdentifier::new(
			segments.into_iter().map(|s| s.into_fragment()).collect(),
		);
		Ok(AstCreate::Namespace(AstCreateNamespace {
			token,
			namespace,
			if_not_exists,
		}))
	}

	fn parse_remote_namespace(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut if_not_exists = if (self.consume_if(TokenKind::Keyword(If))?).is_some() {
			self.consume_operator(Not)?;
			self.consume_keyword(Exists)?;
			true
		} else {
			false
		};

		let segments = self.parse_double_colon_separated_identifiers()?;

		if !if_not_exists && (self.consume_if(TokenKind::Keyword(If))?).is_some() {
			self.consume_operator(Not)?;
			self.consume_keyword(Exists)?;
			if_not_exists = true;
		}

		let namespace = MaybeQualifiedNamespaceIdentifier::new(
			segments.into_iter().map(|s| s.into_fragment()).collect(),
		);

		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut grpc = None;
		let mut remote_token = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"grpc" => {
					let value = self.consume_literal(Literal::Text)?;
					grpc = Some(value.fragment);
				}
				"token" => {
					let value = self.consume_literal(Literal::Text)?;
					remote_token = Some(value.fragment);
				}
				_other => {
					let fragment = key.fragment.to_owned();
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "'grpc' or 'token'".to_string(),
						},
						message: format!(
							"Unexpected token: expected {}, got {}",
							"'grpc' or 'token'",
							fragment.text()
						),
						fragment,
					}));
				}
			}

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		let grpc = grpc.ok_or_else(|| {
			ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "'grpc' key in WITH block".to_string(),
				},
				message: "CREATE REMOTE NAMESPACE requires 'grpc' in WITH block".to_string(),
				fragment: token.fragment.to_owned(),
			})
		})?;

		Ok(AstCreate::RemoteNamespace(AstCreateRemoteNamespace {
			token,
			namespace,
			if_not_exists,
			grpc,
			token_value: remote_token,
		}))
	}

	fn parse_series(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let series = MaybeQualifiedSeriesIdentifier::new(name).with_namespace(namespace);

		let mut tag = None;
		let mut key_field = None;
		let mut precision = None;
		let mut settings = None;
		let mut partition_by: Vec<String> = Vec::new();
		let mut time_declaration = AstTimeDeclaration::default();
		let mut column = None;
		let mut eviction = None;

		if self.consume_if(TokenKind::Keyword(Keyword::With))?.is_some() {
			self.consume_operator(Operator::OpenCurly)?;

			loop {
				self.skip_new_line()?;

				if self.current()?.is_operator(Operator::CloseCurly) {
					break;
				}

				let with_key = {
					let current = self.current()?;
					match current.kind {
						TokenKind::Identifier => self.consume_identifier()?,
						TokenKind::Keyword(Keyword::Tag) => {
							let token = self.advance()?;
							Token {
								kind: TokenKind::Identifier,
								..token
							}
						}
						_ => {
							return Err(ValueError::from(TypeError::Ast {
								kind: AstErrorKind::UnexpectedToken {
									expected: SERIES_WITH_KEYS.to_string(),
								},
								message: format!(
									"expected {}, found `{}`",
									SERIES_WITH_KEYS,
									current.fragment.text()
								),
								fragment: current.fragment.to_owned(),
							}));
						}
					}
				};
				self.consume_operator(Operator::Colon)?;

				match with_key.fragment.text() {
					"key" => {
						let key_token = self.consume_identifier()?;
						key_field = Some(key_token.fragment);
					}
					"tag" => {
						let mut tag_segments =
							self.parse_double_colon_separated_identifiers()?;
						let tag_name = tag_segments.pop().unwrap().into_fragment();
						let tag_namespace: Vec<_> =
							tag_segments.into_iter().map(|s| s.into_fragment()).collect();
						tag = Some(MaybeQualifiedSumTypeIdentifier::new(tag_name)
							.with_namespace(tag_namespace));
					}
					"precision" => {
						let prec_token = self.consume_identifier()?;
						precision = Some(match prec_token.fragment.text() {
							"second" => AstTimestampPrecision::Second,
							"millisecond" => AstTimestampPrecision::Millisecond,
							"microsecond" => AstTimestampPrecision::Microsecond,
							"nanosecond" => AstTimestampPrecision::Nanosecond,
							_ => {
								let fragment = prec_token.fragment.to_owned();
								return Err(ValueError::from(TypeError::Ast {
									kind: AstErrorKind::UnexpectedToken {
										expected: "'second', 'millisecond', 'microsecond', or 'nanosecond'"
											.to_string(),
									},
									message: format!(
										"Unexpected token: expected {}, got {}",
										"'second', 'millisecond', 'microsecond', or 'nanosecond'",
										fragment.text()
									),
									fragment,
								}));
							}
						});
					}
					"row" => {
						settings = Some(self.parse_row_config()?);
					}
					"partition" => {
						partition_by = self.parse_partition_config()?;
					}
					"time" => {
						time_declaration = self.parse_time_declaration()?;
					}
					"eviction" => {
						if eviction.is_some() {
							return Err(duplicate_eviction(&with_key));
						}
						eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
					}
					"column" => {
						if column.is_some() {
							return Err(unexpected_option(
								&with_key,
								"'column' given once",
							));
						}
						column = Some(self.parse_column_config()?);
					}
					_other => {
						let fragment = with_key.fragment.to_owned();
						return Err(ValueError::from(TypeError::Ast {
							kind: AstErrorKind::UnexpectedToken {
								expected: SERIES_WITH_KEYS.to_string(),
							},
							message: format!(
								"Unexpected token: expected {}, got {}",
								SERIES_WITH_KEYS,
								fragment.text()
							),
							fragment,
						}));
					}
				}

				self.skip_new_line()?;

				if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
					continue;
				}

				if self.current()?.is_operator(Operator::CloseCurly) {
					break;
				}
			}

			self.consume_operator(Operator::CloseCurly)?;
		}

		apply_ttl_eviction(&mut settings, eviction)?;

		let key_fragment = match key_field {
			Some(k) => Some(k),
			None => {
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "WITH block containing 'key' field".to_string(),
					},
					message: "CREATE SERIES requires a WITH block with a 'key' field specifying the ordering column".to_string(),
					fragment: token.fragment.to_owned(),
				}));
			}
		};

		Ok(AstCreate::Series(AstCreateSeries {
			token,
			series,
			columns,
			tag,
			key: key_fragment,
			precision,
			partition_by,
			settings,
			time_declaration,
			column,
		}))
	}

	fn parse_deferred_view(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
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
				rql: "",
			})
		} else {
			None
		};

		Ok(AstCreate::DeferredView(AstCreateDeferredView {
			token,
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
		if current.kind == TokenKind::Identifier && current.fragment.text().eq_ignore_ascii_case(word) {
			self.advance()?;
			return Ok(true);
		}
		Ok(false)
	}

	pub(crate) fn expect_word(&mut self, word: &str) -> Result<(), ValueError> {
		if self.consume_word(word)? {
			return Ok(());
		}
		Err(unexpected_option(&self.current()?, &format!("'{}'", word)))
	}

	fn parse_deferred_windowed_view_group(
		&mut self,
		token: Token<'bump>,
		hint: ViewStorageKindHint,
	) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let group = MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace);
		let columns = self.parse_columns()?;

		self.consume_keyword(Keyword::With)?;
		let (storage_kind, members) = self.parse_windowed_view_group_with_clause(hint)?;

		let as_start = self.token_index;
		let Some(first) = self.parse_view_as_clause()? else {
			return Err(unexpected_option(&self.current()?, "'as'"));
		};
		let as_end = self.token_index;
		let mut as_clauses = vec![first];
		for _ in 1..members.len() {
			self.token_index = as_start;
			let Some(copy) = self.parse_view_as_clause()? else {
				return Err(unexpected_option(&self.current()?, "'as'"));
			};
			as_clauses.push(copy);
		}
		self.token_index = as_end;

		Ok(AstCreate::DeferredWindowedViewGroup(AstCreateDeferredWindowedViewGroup {
			token,
			group,
			columns,
			storage_kind,
			members,
			as_clauses,
		}))
	}

	fn parse_windowed_view_group_with_clause(
		&mut self,
		hint: ViewStorageKindHint,
	) -> Result<(AstViewStorageKind, Vec<AstWindowedViewGroupMember<'bump>>), ValueError> {
		let open = self.consume_operator(Operator::OpenCurly)?;

		let mut members: Option<Vec<AstWindowedViewGroupMember<'bump>>> = None;
		let mut partition_by: Vec<String> = Vec::new();
		let mut eviction: Option<ParsedEviction<'bump>> = None;
		let mut capacity: Option<u64> = None;
		let mut key_column: Option<String> = None;
		let mut precision: Option<AstTimestampPrecision> = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match (key.fragment.text(), &hint) {
				("members", _) => {
					members = Some(self.parse_windowed_view_group_members()?);
				}
				("partition", _) => {
					partition_by = self.parse_partition_config()?;
				}
				("eviction", _) => {
					if eviction.is_some() {
						return Err(duplicate_eviction(&key));
					}
					eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
				}
				("capacity", ViewStorageKindHint::RingBuffer) => {
					capacity = Some(self.parse_view_capacity()?);
				}
				("key", ViewStorageKindHint::Series) => {
					key_column = Some(self.consume_identifier()?.fragment.text().to_string());
				}
				("precision", ViewStorageKindHint::Series) => {
					precision = Some(self.parse_timestamp_precision()?);
				}
				_ => {
					let expected = match hint {
						ViewStorageKindHint::Table => "'members', 'partition', or 'eviction'",
						ViewStorageKindHint::RingBuffer => {
							"'members', 'capacity', 'partition', or 'eviction'"
						}
						ViewStorageKindHint::Series => {
							"'members', 'key', 'precision', 'partition', or 'eviction'"
						}
					};
					return Err(unexpected_option(&key, expected));
				}
			}

			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;

		let Some(mut members) = members else {
			return Err(unexpected_option(&open, "'members'"));
		};

		if let Some(eviction) = eviction
			&& let Some((token, ttl)) = eviction.ttl
		{
			let mut applied = false;
			for member in &mut members {
				if let Some(settings) = &mut member.settings
					&& settings.ttl.is_some()
				{
					settings.ttl_eviction = ttl;
					applied = true;
				}
			}
			if !applied {
				return Err(ttl_eviction_without_row_ttl(&token));
			}
		}

		let storage_kind = match hint {
			ViewStorageKindHint::Table => AstViewStorageKind::Table {
				partition_by,
			},
			ViewStorageKindHint::RingBuffer => {
				let Some(capacity) = capacity else {
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "capacity".to_string(),
						},
						message: "ringbuffer view group requires 'capacity' in WITH clause"
							.to_string(),
						fragment: open.fragment.to_owned(),
					}));
				};
				AstViewStorageKind::RingBuffer {
					capacity,
					partition_by,
				}
			}
			ViewStorageKindHint::Series => AstViewStorageKind::Series {
				key_column: key_column.unwrap_or_default(),
				precision,
				partition_by,
			},
		};

		Ok((storage_kind, members))
	}

	fn parse_windowed_view_group_members(&mut self) -> Result<Vec<AstWindowedViewGroupMember<'bump>>, ValueError> {
		self.consume_operator(Operator::OpenBracket)?;
		let mut members = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseBracket) {
				break;
			}
			members.push(self.parse_windowed_view_group_member()?);
			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Comma))?;
		}
		self.consume_operator(Operator::CloseBracket)?;
		Ok(members)
	}

	fn parse_windowed_view_group_member(&mut self) -> Result<AstWindowedViewGroupMember<'bump>, ValueError> {
		let token = self.consume_operator(Operator::OpenCurly)?;
		let mut view = None;
		let mut duration = None;
		let mut pane = None;
		let mut immutable = None;
		let mut settings = None;
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;
			let duplicate = match key.fragment.text() {
				"view" => {
					let mut segments = self.parse_double_colon_separated_identifiers()?;
					let name = segments.pop().unwrap().into_fragment();
					let namespace: Vec<_> =
						segments.into_iter().map(|s| s.into_fragment()).collect();
					view.replace(
						MaybeQualifiedDeferredViewIdentifier::new(name)
							.with_namespace(namespace),
					)
					.is_some()
				}
				"duration" => duration.replace(self.parse_member_with_entry(key.clone())?).is_some(),
				"pane" => pane.replace(self.parse_member_with_entry(key.clone())?).is_some(),
				"immutable" => immutable.replace(self.parse_member_with_entry(key.clone())?).is_some(),
				"row" => settings.replace(self.parse_row_config()?).is_some(),
				_ => {
					return Err(unexpected_option(
						&key,
						"'view', 'duration', 'pane', 'immutable', or 'row'",
					));
				}
			};
			if duplicate {
				return Err(AstError::OperatorWithDuplicateKey {
					key: key.fragment.text().to_string(),
					fragment: key.fragment.to_owned(),
				}
				.into());
			}
			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Comma))?;
		}
		self.consume_operator(Operator::CloseCurly)?;
		let Some(view) = view else {
			return Err(unexpected_option(&token, "a member with 'view'"));
		};
		let Some(duration) = duration else {
			return Err(unexpected_option(&token, "a member with 'duration'"));
		};
		Ok(AstWindowedViewGroupMember {
			token,
			view,
			duration,
			pane,
			immutable,
			settings,
		})
	}

	fn parse_member_with_entry(&mut self, key: Token<'bump>) -> Result<AstOperatorWithEntry<'bump>, ValueError> {
		Ok(AstOperatorWithEntry {
			key: AstOperatorWithKey::Word(key),
			value: Some(self.parse_operator_with_value()?),
		})
	}

	fn parse_deferred_view_with_storage(
		&mut self,
		token: Token<'bump>,
		hint: ViewStorageKindHint,
	) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let view = MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace);

		let (storage_kind, settings) = self.parse_view_storage_with_clause(hint)?;

		let as_clause = self.parse_view_as_clause()?;

		Ok(AstCreate::DeferredView(AstCreateDeferredView {
			token,
			view,
			columns,
			as_clause,
			storage_kind,
			settings,
			queue: None,
		}))
	}

	fn parse_deferred_queue_view(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;
		let view = MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace);

		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut partition_by: Vec<String> = Vec::new();
		let mut dispatch = None;
		let mut done = None;
		let mut retry = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_queue_option_key(QUEUE_VIEW_OPTION_KEYS)?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"partition" => partition_by = self.parse_partition_config()?,
				"fifo" => {
					if dispatch.is_some() {
						return Err(duplicate_queue_dispatch(&key));
					}
					dispatch = Some(AstQueueDispatch::Fifo(self.parse_queue_fifo(key)?));
				}
				"retention" => done = Some(self.parse_queue_done()?),
				"retry" => retry = Some(self.parse_queue_retry()?),
				"deduplicate" => {
					return Err(unsupported_queue_view_option(
						&key,
						"every upstream change must become a new item",
					));
				}
				"time" => {
					return Err(unsupported_queue_view_option(
						&key,
						"a queue view item takes its time from the source row",
					));
				}
				"row" | "eviction" => {
					return Err(unsupported_queue_view_option(
						&key,
						"queue items leave by ack and retention, not by row ttl or eviction",
					));
				}
				_ => return Err(unexpected_queue_option(&key, QUEUE_VIEW_OPTION_KEYS)),
			}

			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;

		let Some(dispatch) = dispatch else {
			return Err(missing_queue_view_dispatch(&token));
		};

		let as_clause = self.parse_view_as_clause()?;

		Ok(AstCreate::DeferredView(AstCreateDeferredView {
			token,
			view,
			columns,
			as_clause,
			storage_kind: AstViewStorageKind::Queue {
				partition_by,
				dispatch: QueueDispatch::default(),
				done: QueueDone::default(),
				retry: QueueRetry::default(),
			},
			settings: None,
			queue: Some(AstQueueViewOptions {
				dispatch,
				done,
				retry,
			}),
		}))
	}

	fn parse_transactional_view(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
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
				rql: "",
			})
		} else {
			None
		};

		Ok(AstCreate::TransactionalView(AstCreateTransactionalView {
			token,
			view,
			columns,
			as_clause,
			storage_kind: AstViewStorageKind::Table {
				partition_by,
			},
			settings,
		}))
	}

	fn parse_transactional_view_with_storage(
		&mut self,
		token: Token<'bump>,
		hint: ViewStorageKindHint,
	) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let view = MaybeQualifiedTransactionalViewIdentifier::new(name).with_namespace(namespace);

		let (storage_kind, settings) = self.parse_view_storage_with_clause(hint)?;

		let as_clause = self.parse_view_as_clause()?;

		Ok(AstCreate::TransactionalView(AstCreateTransactionalView {
			token,
			view,
			columns,
			as_clause,
			storage_kind,
			settings,
		}))
	}

	fn parse_table(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let if_not_exists = if (self.consume_if(TokenKind::Keyword(If))?).is_some() {
			self.consume_operator(Not)?;
			self.consume_keyword(Exists)?;
			true
		} else {
			false
		};

		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let table = MaybeQualifiedTableIdentifier::new(name).with_namespace(namespace);

		let mut settings = None;
		let mut partition_by: Vec<String> = Vec::new();
		let mut time_declaration = AstTimeDeclaration::default();
		let mut eviction = None;

		if self.consume_if(TokenKind::Keyword(Keyword::With))?.is_some() {
			self.consume_operator(Operator::OpenCurly)?;

			loop {
				self.skip_new_line()?;

				if self.current()?.is_operator(Operator::CloseCurly) {
					break;
				}

				let key = self.consume_identifier()?;
				self.consume_operator(Operator::Colon)?;

				match key.fragment.text() {
					"row" => {
						settings = Some(self.parse_row_config()?);
					}
					"partition" => {
						partition_by = self.parse_partition_config()?;
					}
					"time" => {
						time_declaration = self.parse_time_declaration()?;
					}
					"eviction" => {
						if eviction.is_some() {
							return Err(duplicate_eviction(&key));
						}
						eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
					}
					_other => {
						let fragment = key.fragment.to_owned();
						return Err(ValueError::from(TypeError::Ast {
							kind: AstErrorKind::UnexpectedToken {
								expected: "'row', 'partition', 'time', or 'eviction'"
									.to_string(),
							},
							message: format!(
								"expected 'row', 'partition', 'time', or 'eviction', found `{}`",
								fragment.text()
							),
							fragment,
						}));
					}
				}

				self.skip_new_line()?;

				if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
					continue;
				}

				if self.current()?.is_operator(Operator::CloseCurly) {
					break;
				}
			}

			self.consume_operator(Operator::CloseCurly)?;
		}

		apply_ttl_eviction(&mut settings, eviction)?;

		Ok(AstCreate::Table(AstCreateTable {
			token,
			table,
			if_not_exists,
			columns,
			partition_by,
			settings,
			time_declaration,
		}))
	}

	fn parse_ringbuffer(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut capacity: Option<u64> = None;
		let mut partition_by: Vec<String> = Vec::new();
		let mut settings = None;
		let mut time_declaration = AstTimeDeclaration::default();
		let mut eviction: Option<ParsedEviction<'bump>> = None;

		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = {
				let current = self.current()?;
				match current.kind {
					TokenKind::Identifier => self.consume_identifier()?,
					TokenKind::Keyword(Keyword::Tag) => {
						let token = self.advance()?;
						Token {
							kind: TokenKind::Identifier,
							..token
						}
					}
					_ => {
						return Err(ValueError::from(TypeError::Ast {
							kind: AstErrorKind::UnexpectedToken {
								expected:
									"'capacity', 'eviction', 'partition', or 'row'"
										.to_string(),
							},
							message: format!(
								"expected 'capacity', 'eviction', 'partition', or 'row', found `{}`",
								current.fragment.text()
							),
							fragment: current.fragment.to_owned(),
						}));
					}
				}
			};
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"capacity" => {
					let capacity_token = self.consume(TokenKind::Literal(Literal::Number))?;
					capacity =
						Some(capacity_token.fragment.text().parse::<u64>().map_err(|_| {
							let fragment = capacity_token.fragment.to_owned();
							ValueError::from(TypeError::Ast {
								kind: AstErrorKind::UnexpectedToken {
									expected: "valid capacity number".to_string(),
								},
								message: format!(
									"Unexpected token: expected {}, got {}",
									"valid capacity number",
									fragment.text()
								),
								fragment,
							})
						})?);
				}
				"partition" => {
					partition_by = self.parse_partition_config()?;
				}
				"row" => {
					settings = Some(self.parse_row_config()?);
				}
				"time" => {
					time_declaration = self.parse_time_declaration()?;
				}
				"eviction" => {
					if eviction.is_some() {
						return Err(duplicate_eviction(&key));
					}
					eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
				}
				_other => {
					let fragment = key.fragment.to_owned();
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected:
								"'capacity', 'eviction', 'partition', 'row', or 'time'"
									.to_string(),
						},
						message: format!(
							"Unexpected token: expected {}, got {}",
							"'capacity', 'eviction', 'partition', 'row', or 'time'",
							fragment.text()
						),
						fragment,
					}));
				}
			}

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		let capacity = capacity.ok_or_else(|| {
			let fragment = self
				.current()
				.ok()
				.map(|t| t.fragment.to_owned())
				.unwrap_or_else(|| Fragment::internal("end of input"));
			ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "'capacity' is required for RINGBUFFER".to_string(),
				},
				message: format!(
					"Unexpected token: expected {}, got {}",
					"'capacity' is required for RINGBUFFER",
					fragment.text()
				),
				fragment,
			})
		})?;

		let ringbuffer = MaybeQualifiedRingBufferIdentifier::new(name).with_namespace(namespace);
		apply_ttl_eviction(&mut settings, eviction)?;

		Ok(AstCreate::RingBuffer(AstCreateRingBuffer {
			token,
			ringbuffer,
			columns,
			capacity,
			partition_by,
			settings,
			time_declaration,
		}))
	}

	fn parse_queue(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let columns = self.parse_columns()?;

		let mut partition_by: Vec<String> = Vec::new();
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

				if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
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

	fn parse_queue_fifo(&mut self, token: Token<'bump>) -> Result<AstQueueFifo<'bump>, ValueError> {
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

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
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
						if self.consume_if(TokenKind::Separator(Comma))?.is_none() {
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

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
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

	fn parse_queue_done(&mut self) -> Result<AstQueueDone<'bump>, ValueError> {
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

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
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

	fn parse_queue_retry(&mut self) -> Result<AstQueueRetry<'bump>, ValueError> {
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

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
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

	fn consume_queue_option_key(&mut self, expected: &str) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		match current.kind {
			TokenKind::Identifier => self.consume_identifier(),
			_ => Err(unexpected_queue_option(&current, expected)),
		}
	}

	fn parse_time_declaration(&mut self) -> Result<AstTimeDeclaration<'bump>, ValueError> {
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

	fn parse_partition_config(&mut self) -> Result<Vec<String>, ValueError> {
		let mut partition_by: Vec<String> = Vec::new();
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
						let col = self.consume_identifier()?;
						partition_by.push(col.fragment.text().to_string());
						if self.consume_if(TokenKind::Separator(Comma))?.is_none() {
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

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}
		self.consume_operator(Operator::CloseCurly)?;
		Ok(partition_by)
	}

	fn parse_primary_keyinition(&mut self) -> Result<AstPrimaryKey<'bump>, ValueError> {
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
					SortDirection::Asc
				} else if self.current()?.is_keyword(Keyword::Desc) {
					self.consume_keyword(Keyword::Desc)?;
					SortDirection::Desc
				} else {
					SortDirection::Desc
				}
			} else {
				SortDirection::Desc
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
		}

		self.consume_operator(Operator::CloseCurly)?;

		if columns.is_empty() {
			let fragment = self.current()?.fragment.to_owned();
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

	fn parse_create_primary_key(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		self.consume_keyword(Keyword::On)?;

		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let table = MaybeQualifiedTableIdentifier::new(name).with_namespace(namespace);

		let pk_def = self.parse_primary_keyinition()?;

		Ok(AstCreate::PrimaryKey(AstCreatePrimaryKey {
			token,
			table,
			columns: pk_def.columns,
		}))
	}

	fn parse_create_column_property(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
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
			let kind = match kind_token.fragment.text() {
				"saturation" => AstColumnPropertyKind::Saturation,
				"default" => AstColumnPropertyKind::Default,
				_ => {
					let fragment = kind_token.fragment.to_owned();
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::InvalidPolicy,
						message: format!("Invalid property token: {}", fragment.text()),
						fragment,
					}));
				}
			};

			self.consume_operator(Operator::Colon)?;

			let value = BumpBox::new_in(self.parse_node(Precedence::None)?, self.bump());

			properties.push(AstColumnPropertyEntry {
				kind,
				value,
			});

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::ColumnProperty(AstCreateColumnProperty {
			token,
			column,
			properties,
		}))
	}

	fn parse_dictionary(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let if_not_exists = if (self.consume_if(TokenKind::Keyword(If))?).is_some() {
			self.consume_operator(Not)?;
			self.consume_keyword(Exists)?;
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

		self.consume_keyword(For)?;
		let value_type = self.parse_type()?;

		self.consume_operator(Operator::As)?;
		let id_type = self.parse_type()?;

		Ok(AstCreate::Dictionary(AstCreateDictionary {
			token,
			if_not_exists,
			dictionary,
			value_type,
			id_type,
		}))
	}

	fn parse_enum(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let if_not_exists = if (self.consume_if(TokenKind::Keyword(If))?).is_some() {
			self.consume_operator(Not)?;
			self.consume_keyword(Exists)?;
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
			if self.consume_if(TokenKind::Separator(Comma))?.is_none() {
				self.skip_new_line()?;
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Enum(AstCreateSumType {
			token,
			if_not_exists,
			name: sumtype_ident,
			variants,
		}))
	}

	pub(crate) fn parse_type(&mut self) -> Result<AstType<'bump>, ValueError> {
		let ty_token = self.consume_identifier()?;

		if ty_token.fragment.text().eq_ignore_ascii_case("option") {
			self.consume_operator(Operator::OpenParen)?;
			let inner = self.parse_type()?;
			self.consume_operator(Operator::CloseParen)?;
			return Ok(AstType::Optional(Box::new(inner)));
		}

		if !self.is_eof() && self.current()?.is_operator(Operator::DoubleColon) {
			self.consume_operator(Operator::DoubleColon)?;
			let name_token = self.consume_identifier()?;
			return Ok(AstType::Qualified {
				namespace: ty_token.fragment,
				name: name_token.fragment,
			});
		}

		if !self.is_eof() && self.current()?.is_operator(Operator::OpenParen) {
			Ok(AstType::Constrained {
				name: ty_token.fragment,
				params: self.parse_type_parameters()?,
			})
		} else {
			Ok(AstType::Unconstrained(ty_token.fragment))
		}
	}

	pub(crate) fn parse_type_parameters(&mut self) -> Result<Vec<AstTypeParameter<'bump>>, ValueError> {
		self.consume_operator(Operator::OpenParen)?;
		let mut params = vec![self.parse_type_parameter()?];
		while self.consume_if(TokenKind::Separator(Comma))?.is_some() {
			params.push(self.parse_type_parameter()?);
		}
		self.consume_operator(Operator::CloseParen)?;
		Ok(params)
	}

	fn parse_type_parameter(&mut self) -> Result<AstTypeParameter<'bump>, ValueError> {
		match self.current()?.kind {
			TokenKind::Identifier | TokenKind::Keyword(_) => Ok(AstTypeParameter::Type(self.parse_type()?)),
			TokenKind::Literal(kind) => Ok(AstTypeParameter::Literal(self.parse_literal(kind)?)),
			_ => Ok(AstTypeParameter::Literal(self.parse_literal_number()?)),
		}
	}

	fn parse_columns(&mut self) -> Result<Vec<AstColumnToCreate<'bump>>, ValueError> {
		let mut result = Vec::new();

		self.consume_operator(Operator::OpenCurly)?;
		loop {
			self.skip_new_line()?;

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
			result.push(self.parse_column()?);

			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			if self.consume_if(TokenKind::Separator(Comma))?.is_none() {
				break;
			};
		}
		self.consume_operator(Operator::CloseCurly)?;
		Ok(result)
	}

	pub(crate) fn parse_column(&mut self) -> Result<AstColumnToCreate<'bump>, ValueError> {
		let name_identifier = self.parse_identifier_with_hyphens()?;
		self.consume_operator(Colon)?;
		let ty_token = self.consume_identifier()?;

		let name = name_identifier.into_fragment();

		let ty = if ty_token.fragment.text().eq_ignore_ascii_case("option") {
			self.consume_operator(Operator::OpenParen)?;
			let inner = self.parse_type()?;
			self.consume_operator(Operator::CloseParen)?;
			AstType::Optional(Box::new(inner))
		} else if !self.is_eof() && self.current()?.is_operator(Operator::DoubleColon) {
			self.consume_operator(Operator::DoubleColon)?;
			let name_token = self.consume_identifier()?;
			AstType::Qualified {
				namespace: ty_token.fragment,
				name: name_token.fragment,
			}
		} else if !self.is_eof() && self.current()?.is_operator(Operator::OpenParen) {
			AstType::Constrained {
				name: ty_token.fragment,
				params: self.parse_type_parameters()?,
			}
		} else {
			AstType::Unconstrained(ty_token.fragment)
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

	fn parse_column_properties(&mut self) -> Result<Vec<AstColumnProperty<'bump>>, ValueError> {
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
						let fragment = current.fragment.to_owned();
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

			let key = key_token.fragment.text();

			let property = match key {
				"auto_increment" => AstColumnProperty::AutoIncrement,
				"dictionary" => {
					self.consume_operator(Colon)?;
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
					self.consume_operator(Colon)?;
					let value = BumpBox::new_in(self.parse_node(Precedence::None)?, self.bump());
					AstColumnProperty::Saturation(value)
				}
				"default" => {
					self.consume_operator(Colon)?;
					let value = BumpBox::new_in(self.parse_node(Precedence::None)?, self.bump());
					AstColumnProperty::Default(value)
				}
				_ => {
					let fragment = key_token.fragment.to_owned();
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::InvalidColumnProperty,
						message: format!("Invalid column property: {}", fragment.text()),
						fragment,
					}));
				}
			};

			properties.push(property);

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(properties)
	}

	pub(crate) fn parse_event(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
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
			if self.consume_if(TokenKind::Separator(Comma))?.is_none() {
				self.skip_new_line()?;
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Event(AstCreateEvent {
			token,
			name: sumtype_ident,
			variants,
		}))
	}

	pub(crate) fn parse_handler(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name_frag = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let handler_name = MaybeQualifiedTableIdentifier::new(name_frag).with_namespace(namespace);

		self.consume_keyword(Keyword::On)?;

		let mut event_segments = self.parse_double_colon_separated_identifiers()?;

		let on_variant = event_segments.pop().unwrap().into_fragment();

		let event_name_frag = event_segments.pop().unwrap().into_fragment();

		let event_namespace: Vec<_> = event_segments.into_iter().map(|s| s.into_fragment()).collect();
		let on_event = if event_namespace.is_empty() {
			MaybeQualifiedSumTypeIdentifier::new(event_name_frag)
		} else {
			MaybeQualifiedSumTypeIdentifier::new(event_name_frag).with_namespace(event_namespace)
		};

		self.consume_operator(Operator::OpenCurly)?;

		let body_start_pos = self.token_index;
		let mut body = Vec::new();

		loop {
			self.skip_new_line()?;

			if self.is_eof() || self.current()?.kind == TokenKind::Operator(Operator::CloseCurly) {
				break;
			}

			let node = self.parse_node(Precedence::None)?;
			body.push(node);

			if !self.is_eof() && self.current()?.is_operator(Operator::Pipe) {
				self.advance()?;
				continue;
			}

			self.consume_if(TokenKind::Separator(Separator::NewLine))?;
			self.consume_if(TokenKind::Separator(Separator::Semicolon))?;
		}

		let body_end_pos = self.token_index;
		let body_source = if body_start_pos < body_end_pos {
			let start = self.tokens[body_start_pos].fragment.offset();
			let end = self.tokens[body_end_pos - 1].fragment.source_end();
			self.source[start..end].trim().to_string()
		} else {
			String::new()
		};

		self.consume_operator(Operator::CloseCurly)?;

		Ok(AstCreate::Handler(AstCreateHandler {
			token,
			name: handler_name,
			on_event,
			on_variant,
			body,
			body_source,
		}))
	}

	fn parse_migration(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let name = match &self.current()?.kind {
			TokenKind::Literal(Literal::Text) => {
				let text = self.current()?.fragment.text().to_string();
				self.advance()?;
				text
			}
			_ => {
				let fragment = self.current()?.fragment.to_owned();
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "migration name as string literal".to_string(),
					},
					message: format!(
						"Expected migration name as string literal, got {}",
						fragment.text()
					),
					fragment,
				}));
			}
		};

		self.consume_operator(Operator::OpenCurly)?;
		let body_start_pos = self.token_index;

		let mut depth = 1u32;
		while depth > 0 {
			if self.is_eof() {
				let fragment = self.tokens[body_start_pos].fragment.to_owned();
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "closing '}'".to_string(),
					},
					message: "Unexpected end of input while parsing migration body".to_string(),
					fragment,
				}));
			}
			match self.current()?.kind {
				TokenKind::Operator(Operator::OpenCurly) => {
					depth += 1;
					self.advance()?;
				}
				TokenKind::Operator(Operator::CloseCurly) => {
					depth -= 1;
					if depth > 0 {
						self.advance()?;
					}
				}
				_ => {
					self.advance()?;
				}
			}
		}

		let body_end_pos = self.token_index;
		let body_source = if body_start_pos < body_end_pos {
			let start = self.tokens[body_start_pos].fragment.offset();
			let end = self.tokens[body_end_pos - 1].fragment.source_end();
			self.source[start..end].trim().to_string()
		} else {
			String::new()
		};

		self.consume_operator(Operator::CloseCurly)?;

		let rollback_body_source = if (self.consume_if(TokenKind::Keyword(Keyword::Rollback))?).is_some() {
			self.consume_operator(Operator::OpenCurly)?;
			let rb_start_pos = self.token_index;

			let mut depth = 1u32;
			while depth > 0 {
				if self.is_eof() {
					let fragment = self.tokens[rb_start_pos].fragment.to_owned();
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "closing '}'".to_string(),
						},
						message: "Unexpected end of input while parsing rollback body"
							.to_string(),
						fragment,
					}));
				}
				match self.current()?.kind {
					TokenKind::Operator(Operator::OpenCurly) => {
						depth += 1;
						self.advance()?;
					}
					TokenKind::Operator(Operator::CloseCurly) => {
						depth -= 1;
						if depth > 0 {
							self.advance()?;
						}
					}
					_ => {
						self.advance()?;
					}
				}
			}

			let rb_end_pos = self.token_index;
			let rb_source = if rb_start_pos < rb_end_pos {
				let start = self.tokens[rb_start_pos].fragment.offset();
				let end = self.tokens[rb_end_pos - 1].fragment.offset()
					+ self.tokens[rb_end_pos - 1].fragment.text().len();
				self.source[start..end].trim().to_string()
			} else {
				String::new()
			};

			self.consume_operator(Operator::CloseCurly)?;
			Some(rb_source)
		} else {
			None
		};

		Ok(AstCreate::Migration(AstCreateMigration {
			token,
			name,
			body_source,
			rollback_body_source,
		}))
	}

	fn parse_view_as_clause(&mut self) -> Result<Option<AstStatement<'bump>>, ValueError> {
		if self.consume_if(TokenKind::Operator(Operator::As))?.is_some() {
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

			Ok(Some(AstStatement {
				nodes: query_nodes,
				has_pipes,
				is_output: false,
				rql: "",
			}))
		} else {
			Ok(None)
		}
	}

	fn parse_view_capacity(&mut self) -> Result<u64, ValueError> {
		let token = self.consume(TokenKind::Literal(Literal::Number))?;
		token.fragment.text().parse::<u64>().map_err(|_| {
			let fragment = token.fragment.to_owned();
			ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "valid capacity number".to_string(),
				},
				message: format!("expected valid capacity number, got {}", fragment.text()),
				fragment,
			})
		})
	}

	fn parse_timestamp_precision(&mut self) -> Result<AstTimestampPrecision, ValueError> {
		let token = self.consume_identifier()?;
		Ok(match token.fragment.text() {
			"second" => AstTimestampPrecision::Second,
			"millisecond" => AstTimestampPrecision::Millisecond,
			"microsecond" => AstTimestampPrecision::Microsecond,
			"nanosecond" => AstTimestampPrecision::Nanosecond,
			_ => {
				let fragment = token.fragment.to_owned();
				return Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "second, millisecond, microsecond, or nanosecond".to_string(),
					},
					message: format!("unexpected precision '{}'", fragment.text()),
					fragment,
				}));
			}
		})
	}

	fn parse_view_storage_with_clause(
		&mut self,
		hint: ViewStorageKindHint,
	) -> Result<(AstViewStorageKind, Option<AstRowSettings<'bump>>), ValueError> {
		self.consume_keyword(Keyword::With)?;
		self.consume_operator(Operator::OpenCurly)?;

		let mut settings = None;

		match hint {
			ViewStorageKindHint::Table => unreachable!(),
			ViewStorageKindHint::RingBuffer => {
				let mut capacity: Option<u64> = None;
				let mut partition_by: Vec<String> = Vec::new();
				let mut eviction: Option<ParsedEviction<'bump>> = None;

				loop {
					self.skip_new_line()?;
					if self.current()?.is_operator(Operator::CloseCurly) {
						break;
					}

					let key = self.consume_identifier()?;
					self.consume_operator(Operator::Colon)?;

					match key.fragment.text() {
						"capacity" => {
							capacity = Some(self.parse_view_capacity()?);
						}
						"partition" => {
							partition_by = self.parse_partition_config()?;
						}
						"row" => {
							settings = Some(self.parse_row_config()?);
						}
						"eviction" => {
							if eviction.is_some() {
								return Err(duplicate_eviction(&key));
							}
							eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
						}
						other => {
							let fragment = key.fragment.to_owned();
							return Err(ValueError::from(TypeError::Ast {
								kind: AstErrorKind::UnexpectedToken {
									expected: "'capacity', 'eviction', 'partition', or 'row'"
										.to_string(),
								},
								message: format!(
									"unexpected key '{}' in WITH clause",
									other
								),
								fragment,
							}));
						}
					}

					self.consume_if(TokenKind::Separator(Comma))?;
				}

				self.consume_operator(Operator::CloseCurly)?;

				let capacity = capacity.ok_or_else(|| {
					ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "capacity".to_string(),
						},
						message: "ringbuffer view requires 'capacity' in WITH clause"
							.to_string(),
						fragment: Fragment::internal(""),
					})
				})?;

				apply_ttl_eviction(&mut settings, eviction)?;
				Ok((
					AstViewStorageKind::RingBuffer {
						capacity,
						partition_by,
					},
					settings,
				))
			}
			ViewStorageKindHint::Series => {
				let mut key_column: Option<String> = None;
				let mut precision: Option<AstTimestampPrecision> = None;
				let mut partition_by: Vec<String> = Vec::new();
				let mut eviction: Option<ParsedEviction<'bump>> = None;

				loop {
					self.skip_new_line()?;
					if self.current()?.is_operator(Operator::CloseCurly) {
						break;
					}

					let key = self.consume_identifier()?;
					self.consume_operator(Operator::Colon)?;

					match key.fragment.text() {
						"key" => {
							let token = self.consume_identifier()?;
							key_column = Some(token.fragment.text().to_string());
						}
						"precision" => {
							precision = Some(self.parse_timestamp_precision()?);
						}
						"partition" => {
							partition_by = self.parse_partition_config()?;
						}
						"row" => {
							settings = Some(self.parse_row_config()?);
						}
						"eviction" => {
							if eviction.is_some() {
								return Err(duplicate_eviction(&key));
							}
							eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
						}
						other => {
							let fragment = key.fragment.to_owned();
							return Err(ValueError::from(TypeError::Ast {
								kind: AstErrorKind::UnexpectedToken {
									expected: "'key', 'precision', 'partition', 'row', or 'eviction'"
										.to_string(),
								},
								message: format!(
									"unexpected key '{}' in WITH clause",
									other
								),
								fragment,
							}));
						}
					}

					self.consume_if(TokenKind::Separator(Comma))?;
				}

				self.consume_operator(Operator::CloseCurly)?;

				apply_ttl_eviction(&mut settings, eviction)?;
				let key_column = key_column.unwrap_or_default();
				Ok((
					AstViewStorageKind::Series {
						key_column,
						precision,
						partition_by,
					},
					settings,
				))
			}
		}
	}

	fn parse_view_with_clause(&mut self) -> Result<AstViewWithClause<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut clause = AstViewWithClause::default();
		let mut eviction = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"partition" => {
					clause.partition_by = self.parse_partition_config()?;
				}
				"row" => {
					clause.settings = Some(self.parse_row_config()?);
				}
				"eviction" => {
					if eviction.is_some() {
						return Err(duplicate_eviction(&key));
					}
					eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
				}
				other => {
					let fragment = key.fragment.to_owned();
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: "'eviction', 'partition', or 'row'".to_string(),
						},
						message: format!("unexpected key '{}' in WITH clause", other),
						fragment,
					}));
				}
			}

			self.consume_if(TokenKind::Separator(Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;
		apply_ttl_eviction(&mut clause.settings, eviction)?;
		Ok(clause)
	}

	fn parse_column_config(&mut self) -> Result<AstColumnSettings<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;
		let mut settings = AstColumnSettings::default();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"encoding" => {
					if settings.encoding.is_some() {
						return Err(unexpected_option(&key, "'encoding' given once"));
					}
					settings.encoding = Some(self.parse_encoding_config()?);
				}
				_other => return Err(unexpected_option(&key, "'encoding'")),
			}

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}
		self.consume_operator(Operator::CloseCurly)?;
		Ok(settings)
	}

	fn parse_encoding_config(&mut self) -> Result<AstSeriesEncoding<'bump>, ValueError> {
		let open = self.consume_operator(Operator::OpenCurly)?;
		self.skip_new_line()?;
		if self.current()?.is_operator(Operator::CloseCurly) {
			return Err(unexpected_option(&open, "exactly one encoding name"));
		}
		let name = self.consume_identifier()?;
		self.consume_operator(Operator::Colon)?;
		self.consume_operator(Operator::OpenCurly)?;
		let mut params: Vec<(BumpFragment<'bump>, BumpFragment<'bump>)> = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			if params.iter().any(|(existing, _)| existing.text() == key.fragment.text()) {
				return Err(unexpected_option(&key, "unique encoding parameter names"));
			}
			self.consume_operator(Operator::Colon)?;
			let value = self.consume_identifier()?;
			params.push((key.fragment, value.fragment));

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}
		self.consume_operator(Operator::CloseCurly)?;
		self.skip_new_line()?;
		let current = self.current()?;
		if !current.is_operator(Operator::CloseCurly) {
			return Err(unexpected_option(&current, "exactly one encoding name"));
		}
		self.consume_operator(Operator::CloseCurly)?;
		Ok(AstSeriesEncoding {
			name: name.fragment,
			params,
		})
	}

	fn parse_eviction_config(&mut self, reasons: &str) -> Result<ParsedEviction<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut ttl: Option<(Token<'bump>, EvictionVisibility)> = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let reason = self.consume_queue_option_key(reasons)?;
			self.consume_operator(Operator::Colon)?;

			match reason.fragment.text() {
				"ttl" => {
					if ttl.is_some() {
						return Err(duplicate_eviction_reason(&reason));
					}
					let value = self.parse_eviction_visibility()?;
					ttl = Some((reason, value));
				}
				_ => return Err(unexpected_option(&reason, reasons)),
			}

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		Ok(ParsedEviction {
			ttl,
		})
	}

	fn parse_eviction_visibility(&mut self) -> Result<EvictionVisibility, ValueError> {
		let value = self.consume_queue_option_key(EVICTION_VALUES)?;
		match value.fragment.text() {
			"visible" => Ok(EvictionVisibility::Visible),
			"silent" => Ok(EvictionVisibility::Silent),
			_ => Err(unexpected_option(&value, EVICTION_VALUES)),
		}
	}

	fn parse_row_config(&mut self) -> Result<AstRowSettings<'bump>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut duration: Option<Token<'bump>> = None;
		let mut anchor: Option<Token<'bump>> = None;
		let mut persistent: Option<AstPersistent<'bump>> = None;

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key.fragment.text() {
				"ttl" => {
					duration = Some(self.consume_duration(ROW_CONFIG_KEYS)?);
				}
				"on" => {
					anchor = Some(self.consume_identifier()?);
				}
				"persistent" => {
					let token = self.consume_boolean("persistent")?;
					persistent = Some(AstPersistent {
						value: token.kind == TokenKind::Literal(Literal::True),
						token,
					});
				}
				_other => {
					let fragment = key.fragment.to_owned();
					return Err(ValueError::from(TypeError::Ast {
						kind: AstErrorKind::UnexpectedToken {
							expected: ROW_CONFIG_KEYS.to_string(),
						},
						message: format!(
							"expected {} in row config, found `{}`",
							ROW_CONFIG_KEYS,
							fragment.text()
						),
						fragment,
					}));
				}
			}

			self.skip_new_line()?;

			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
				continue;
			}
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		if duration.is_none() && persistent.is_none() {
			let fragment = self
				.current()
				.ok()
				.map(|t| t.fragment.to_owned())
				.unwrap_or_else(|| Fragment::internal("end of input"));
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "'ttl' is required in row config".to_string(),
				},
				message: "'ttl' is required in row config".to_string(),
				fragment,
			}));
		}

		if duration.is_none()
			&& let Some(orphan) = anchor
		{
			let fragment = orphan.fragment.to_owned();
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "a 'ttl' alongside it".to_string(),
				},
				message: "'on' qualifies a 'ttl'; add 'ttl' to the row config".to_string(),
				fragment,
			}));
		}

		if let Some(p) = &persistent
			&& !p.value && duration.is_none()
		{
			let fragment = p.token.fragment.to_owned();
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "a 'ttl' alongside 'persistent: false'".to_string(),
				},
				message: "a non-persistent object requires a row ttl; add 'ttl' to the row config"
					.to_string(),
				fragment,
			}));
		}

		Ok(AstRowSettings {
			ttl: duration.map(|duration| AstTtl {
				duration,
				anchor,
			}),
			persistent,
			ttl_eviction: EvictionVisibility::Silent,
		})
	}

	fn consume_duration(&mut self, context: &str) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Literal(Literal::Duration) {
			return self.advance();
		}
		let fragment = current.fragment.to_owned();
		Err(ValueError::from(TypeError::Ast {
			kind: AstErrorKind::UnexpectedToken {
				expected: "duration literal".to_string(),
			},
			message: format!(
				"expected a bare duration literal such as `2h` for {}, found `{}`",
				context,
				fragment.text()
			),
			fragment,
		}))
	}

	pub(crate) fn consume_duration_or_forever(&mut self) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		if current.kind == TokenKind::Identifier && current.fragment.text() == FOREVER {
			return self.advance();
		}
		self.consume_duration("'ttl', or the keyword `forever`,")
	}

	pub(crate) fn consume_boolean(&mut self, key: &str) -> Result<Token<'bump>, ValueError> {
		let current = self.current()?;
		match current.kind {
			TokenKind::Literal(Literal::True) | TokenKind::Literal(Literal::False) => self.advance(),
			_ => {
				let fragment = current.fragment.to_owned();
				Err(ValueError::from(TypeError::Ast {
					kind: AstErrorKind::UnexpectedToken {
						expected: "'true' or 'false'".to_string(),
					},
					message: format!(
						"expected boolean literal for '{}', found `{}`",
						key,
						fragment.text()
					),
					fragment,
				}))
			}
		}
	}

	fn parse_create_relationship(&mut self, token: Token<'bump>) -> Result<AstCreate<'bump>, ValueError> {
		let name_token = self.consume_identifier()?;
		let name = name_token.fragment;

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

		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			let key_token = self.consume_identifier()?;
			self.consume_operator(Operator::Colon)?;

			match key_token.fragment.text() {
				"cardinality" => {
					let value = self.consume_literal(Literal::Text)?;
					let text = value.fragment.text();
					let parsed = AstRelationshipCardinality::parse(text);
					match parsed {
						Some(c) => cardinality = Some(c),
						None => {
							let fragment = value.fragment.to_owned();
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
					let fragment = key_token.fragment.to_owned();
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
			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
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
				fragment: token.fragment.to_owned(),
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
			token,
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
	) -> Result<(MaybeQualifiedTableIdentifier<'bump>, BumpFragment<'bump>), ValueError> {
		let (table, mut cols) = self.parse_relationship_table_with_columns(1)?;
		Ok((table, cols.pop().unwrap()))
	}

	fn parse_relationship_table_with_columns(
		&mut self,
		count: usize,
	) -> Result<(MaybeQualifiedTableIdentifier<'bump>, Vec<BumpFragment<'bump>>), ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let table_name = segments.pop().unwrap().into_fragment();
		let table_namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let table = MaybeQualifiedTableIdentifier::new(table_name).with_namespace(table_namespace);

		self.consume_operator(Operator::OpenParen)?;
		let mut cols = Vec::with_capacity(count);
		loop {
			let col_token = self.consume_identifier()?;
			cols.push(col_token.fragment);
			if self.consume_if(TokenKind::Separator(Comma))?.is_some() {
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

enum ViewStorageKindHint {
	Table,
	RingBuffer,
	Series,
}

#[cfg(test)]
mod tests;
