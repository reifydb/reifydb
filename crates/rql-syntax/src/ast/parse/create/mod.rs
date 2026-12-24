// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod column;
mod dictionary;
mod durable_subscription;
mod handler;
mod namespace;
mod procedure;
mod queue;
mod relationship;
mod series;
mod settings;
mod table;
mod view;
mod view_options;
mod windowed_view_group;

use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	value::identity::IdentityKind,
};

use crate::{
	ast::{
		ast::{
			create::{AstBindingProtocolKind, AstCreate},
			create_object::{AstEvictionVisibility, AstRowSettings},
			identity::AstPolicyTargetType,
		},
		parse::Parser,
	},
	token::{
		keyword::Keyword,
		operator::Operator,
		token::{Token, TokenKind, Tokens},
	},
};

const QUEUE_OPTION_KEYS: &str = "'partition', 'fifo', 'deduplicate', 'retention', 'retry', or 'time'";
const TIME_VALUES: &str = "'none', 'event(<column>)', or 'processing'";
const PARTITION_KEY_FORMS: &str = "'dictionary::id' or 'dictionary::value'";
const QUEUE_VIEW_OPTION_KEYS: &str = "'partition', 'fifo', 'retention', or 'retry'";
const DURABLE_SUBSCRIPTION_OPTION_KEYS: &str = "'queue'";
const QUEUE_FIFO_KEYS: &str = "'ordered_by'";
const QUEUE_DEDUPLICATE_KEYS: &str = "'by' or 'ttl'";
const QUEUE_DONE_KEYS: &str = "'done'";
const QUEUE_RETRY_KEYS: &str = "'attempts' or 'backoff'";
const ROW_CONFIG_KEYS: &str = "'ttl' or 'on'";
const EVICTION_REASONS: &str = "'ttl'";
const EVICTION_VALUES: &str = "'visible' or 'silent'";
const DURABILITY_VALUES: &str = "'persistent' or 'volatile'";
const TABLE_WITH_KEYS: &str = "'row', 'durability', 'partition', 'time', or 'eviction'";
const RINGBUFFER_WITH_KEYS: &str = "'capacity', 'durability', 'eviction', 'partition', 'row', or 'time'";
const RINGBUFFER_NON_IDENTIFIER_KEYS: &str = "'capacity', 'durability', 'eviction', 'partition', or 'row'";
const SERIES_WITH_KEYS: &str =
	"'key', 'tag', 'precision', 'partition', 'row', 'durability', 'time', 'eviction', or 'column'";

fn unexpected_option(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>, expected: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: expected.to_string(),
		},
		message: format!("expected {}, found `{}`", expected, tokens.text(token)),
		fragment: tokens.fragment(token),
	})
}

fn unexpected_queue_option(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>, expected: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: expected.to_string(),
		},
		message: format!("expected {}, found `{}`", expected, tokens.text(token)),
		fragment: tokens.fragment(token),
	})
}

fn unsupported_queue_view_option(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>, reason: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: QUEUE_VIEW_OPTION_KEYS.to_string(),
		},
		message: format!("a queue view does not support `{}`: {}", tokens.text(token), reason),
		fragment: tokens.fragment(token),
	})
}

fn missing_queue_view_dispatch(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "'fifo'".to_string(),
		},
		message: "CREATE DEFERRED QUEUE VIEW requires a dispatch block, for example WITH { fifo: {} }"
			.to_string(),
		fragment: tokens.fragment(token),
	})
}

fn transactional_queue_view(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "'create deferred queue view'".to_string(),
		},
		message: "a queue view is deferred only".to_string(),
		fragment: tokens.fragment(token),
	})
}

fn missing_queue_dispatch(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "'fifo'".to_string(),
		},
		message: "CREATE QUEUE requires a dispatch block, for example WITH { fifo: {} }".to_string(),
		fragment: tokens.fragment(token),
	})
}

fn duplicate_queue_dispatch(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "exactly one dispatch block".to_string(),
		},
		message: format!(
			"a queue declares exactly one dispatch block, found a second `{}`",
			tokens.text(token)
		),
		fragment: tokens.fragment(token),
	})
}

fn duplicate_key(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>) -> ValueError {
	let key = tokens.text(token);
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: format!("a unique `{}` key", key),
		},
		message: format!("`{}` must be unique, found a second `{}`", key, key),
		fragment: tokens.fragment(token),
	})
}

fn reject_repeated_key(
	tokens: &Tokens<TokenKind>,
	seen: &mut Vec<String>,
	token: &Token<TokenKind>,
) -> Result<(), ValueError> {
	let key = tokens.text(token);
	if seen.iter().any(|earlier| earlier == key) {
		return Err(duplicate_key(tokens, token));
	}
	seen.push(key.to_string());
	Ok(())
}

fn duplicate_run_as(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "a unique `run_as` key".to_string(),
		},
		message: format!("`run_as` must be unique, found a second `{}`", tokens.text(token)),
		fragment: tokens.fragment(token),
	})
}

fn duplicate_eviction_reason(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "a unique eviction reason".to_string(),
		},
		message: format!(
			"eviction reason `{}` must be unique, found a second `{}`",
			tokens.text(token),
			tokens.text(token)
		),
		fragment: tokens.fragment(token),
	})
}

fn ttl_eviction_without_row_ttl(tokens: &Tokens<TokenKind>, token: &Token<TokenKind>) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "a `row: { ttl: .. }` declaration".to_string(),
		},
		message: "eviction reason `ttl` requires `row: { ttl: .. }`".to_string(),
		fragment: tokens.fragment(token),
	})
}

pub(crate) struct ParsedEviction {
	ttl: Option<(Token<TokenKind>, AstEvictionVisibility)>,
}

fn apply_ttl_eviction(
	tokens: &Tokens<TokenKind>,
	settings: &mut Option<AstRowSettings>,
	eviction: Option<ParsedEviction>,
) -> Result<(), ValueError> {
	let Some((token, ttl)) = eviction.and_then(|eviction| eviction.ttl) else {
		return Ok(());
	};
	match settings {
		Some(settings) => settings.ttl_eviction = Some(ttl),
		_ => return Err(ttl_eviction_without_row_ttl(tokens, &token)),
	}
	Ok(())
}

impl Parser {
	pub(crate) fn parse_create(&mut self) -> Result<AstCreate, ValueError> {
		let token = self.consume_keyword(Keyword::Create)?;

		let or_replace = if (self.consume_if(TokenKind::Operator(Operator::Or))?).is_some() {
			self.consume_keyword(Keyword::Replace)?;
			true
		} else {
			false
		};

		if or_replace {
			let fragment = self.current().map(|t| self.tokens.fragment(&t))?;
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

		if (self.consume_if(TokenKind::Keyword(Keyword::Remote))?).is_some() {
			self.consume_keyword(Keyword::Namespace)?;
			return self.parse_remote_namespace(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Namespace))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Namespace);
			}
			return self.parse_namespace(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::View))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::View);
			}
			return self.parse_deferred_view(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Deferred))?).is_some() {
			if self.consume_word("windowed")? {
				let hint = if (self.consume_if(TokenKind::Keyword(Keyword::Ringbuffer))?).is_some() {
					ViewStorageKindHint::RingBuffer
				} else if (self.consume_if(TokenKind::Keyword(Keyword::Series))?).is_some() {
					ViewStorageKindHint::Series
				} else {
					ViewStorageKindHint::Table
				};
				self.consume_keyword(Keyword::View)?;
				self.expect_word("group")?;
				return self.parse_deferred_windowed_view_group(token, hint);
			}
			if (self.consume_if(TokenKind::Keyword(Keyword::Ringbuffer))?).is_some() {
				self.consume_keyword(Keyword::View)?;
				return self.parse_deferred_view_with_storage(token, ViewStorageKindHint::RingBuffer);
			}

			if (self.consume_if(TokenKind::Keyword(Keyword::Series))?).is_some() {
				self.consume_keyword(Keyword::View)?;
				return self.parse_deferred_view_with_storage(token, ViewStorageKindHint::Series);
			}
			if (self.consume_if(TokenKind::Keyword(Keyword::Queue))?).is_some() {
				self.consume_keyword(Keyword::View)?;
				return self.parse_deferred_queue_view(token);
			}
			if (self.consume_if(TokenKind::Keyword(Keyword::View))?).is_some() {
				return self.parse_deferred_view(token);
			}
			return Err(self.missing_create_object("VIEW after CREATE DEFERRED"));
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Transactional))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Ringbuffer))?).is_some() {
				self.consume_keyword(Keyword::View)?;
				return self
					.parse_transactional_view_with_storage(token, ViewStorageKindHint::RingBuffer);
			}

			if (self.consume_if(TokenKind::Keyword(Keyword::Series))?).is_some() {
				self.consume_keyword(Keyword::View)?;
				return self.parse_transactional_view_with_storage(token, ViewStorageKindHint::Series);
			}
			if let Some(queue) = self.consume_if(TokenKind::Keyword(Keyword::Queue))? {
				return Err(transactional_queue_view(&self.tokens, &queue));
			}
			if (self.consume_if(TokenKind::Keyword(Keyword::View))?).is_some() {
				return self.parse_transactional_view(token);
			}
			return Err(self.missing_create_object("VIEW after CREATE TRANSACTIONAL"));
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Table))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Table);
			}
			return self.parse_table(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Ringbuffer))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::RingBuffer);
			}
			return self.parse_ringbuffer(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Queue))?).is_some() {
			return self.parse_queue(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Dictionary))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Dictionary);
			}
			return self.parse_dictionary(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Enum))?).is_some() {
			return self.parse_enum(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Series))?).is_some() {
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::Series);
			}
			return self.parse_series(token);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Ephemeral))?).is_some() {
			self.consume_keyword(Keyword::Subscription)?;
			self.consume_keyword(Keyword::Policy)?;
			return self.parse_create_policy(token, AstPolicyTargetType::EphemeralSubscription);
		}

		if (self.consume_if(TokenKind::Keyword(Keyword::Durable))?).is_some() {
			self.consume_keyword(Keyword::Subscription)?;
			if (self.consume_if(TokenKind::Keyword(Keyword::Policy))?).is_some() {
				return self.parse_create_policy(token, AstPolicyTargetType::DurableSubscription);
			}
			return self.parse_durable_subscription(token);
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

		if (self.consume_if(TokenKind::Keyword(Keyword::Test))?).is_some() {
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

		Err(self.missing_create_object("an object to create"))
	}

	fn missing_create_object(&self, expected: &str) -> ValueError {
		let token = match self.current() {
			Ok(token) => token,
			Err(error) => return error,
		};
		let fragment = self.tokens.fragment(&token);
		ValueError::from(TypeError::Ast {
			kind: AstErrorKind::UnexpectedToken {
				expected: expected.to_string(),
			},
			message: format!("Unexpected token: expected {expected}, got {}", fragment.text()),
			fragment,
		})
	}
}

pub(crate) enum ViewStorageKindHint {
	Table,
	RingBuffer,
	Series,
}

#[cfg(test)]
mod tests;
