// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use crate::{
	ast::{
		ast::{
			create::AstCreate,
			create_object::AstPartitionColumn,
			create_view::{
				AstCreateDeferredWindowedViewGroup, AstTimestampPrecision, AstViewStorageKind,
				AstWindowedViewGroupMember,
			},
			query::{AstOperatorWithEntry, AstOperatorWithKey},
		},
		identifier::MaybeQualifiedDeferredViewIdentifier,
		parse::{
			Parser,
			create::{
				EVICTION_REASONS, ParsedEviction, ViewStorageKindHint, duplicate_eviction,
				ttl_eviction_without_row_ttl, unexpected_option,
			},
		},
	},
	diagnostic::AstError,
	token::{
		keyword::Keyword,
		operator::Operator,
		separator::Separator,
		token::{Token, TokenKind},
	},
};

impl Parser {
	pub(crate) fn parse_deferred_windowed_view_group(
		&mut self,
		token: Token<TokenKind>,
		hint: ViewStorageKindHint,
	) -> Result<AstCreate, ValueError> {
		let mut segments = self.parse_double_colon_separated_identifiers()?;
		let name = segments.pop().unwrap().into_fragment();
		let namespace: Vec<_> = segments.into_iter().map(|s| s.into_fragment()).collect();
		let group = MaybeQualifiedDeferredViewIdentifier::new(name).with_namespace(namespace);
		let columns = self.parse_columns()?;

		self.consume_keyword(Keyword::With)?;
		let (storage_kind, members) = self.parse_windowed_view_group_with_clause(hint)?;

		let as_start = self.token_index;
		let Some(first) = self.parse_view_as_clause()? else {
			return Err(unexpected_option(&self.tokens, &self.current()?, "'as'"));
		};
		let as_end = self.token_index;
		let mut as_clauses = vec![first];
		for _ in 1..members.len() {
			self.token_index = as_start;
			let Some(copy) = self.parse_view_as_clause()? else {
				return Err(unexpected_option(&self.tokens, &self.current()?, "'as'"));
			};
			as_clauses.push(copy);
		}
		self.token_index = as_end;

		Ok(AstCreate::DeferredWindowedViewGroup(AstCreateDeferredWindowedViewGroup {
			token: self.tokens.fragment(&token),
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
	) -> Result<(AstViewStorageKind, Vec<AstWindowedViewGroupMember>), ValueError> {
		let open = self.consume_operator(Operator::OpenCurly)?;

		let mut members: Option<Vec<AstWindowedViewGroupMember>> = None;
		let mut partition_by: Vec<AstPartitionColumn> = Vec::new();
		let mut eviction: Option<ParsedEviction> = None;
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

			match (self.tokens.text(&key), &hint) {
				("members", _) => {
					members = Some(self.parse_windowed_view_group_members()?);
				}
				("partition", _) => {
					partition_by = self.parse_partition_config()?;
				}
				("eviction", _) => {
					if eviction.is_some() {
						return Err(duplicate_eviction(&self.tokens, &key));
					}
					eviction = Some(self.parse_eviction_config(EVICTION_REASONS)?);
				}
				("capacity", ViewStorageKindHint::RingBuffer) => {
					capacity = Some(self.parse_view_capacity()?);
				}
				("key", ViewStorageKindHint::Series) => {
					key_column = Some(self
						.consume_identifier()
						.map(|t| self.tokens.text(&t).to_string())?);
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
					return Err(unexpected_option(&self.tokens, &key, expected));
				}
			}

			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}

		self.consume_operator(Operator::CloseCurly)?;

		let Some(mut members) = members else {
			return Err(unexpected_option(&self.tokens, &open, "'members'"));
		};

		if let Some(eviction) = eviction
			&& let Some((token, ttl)) = eviction.ttl
		{
			let mut applied = false;
			for member in &mut members {
				if let Some(settings) = &mut member.settings
					&& settings.ttl.is_some()
				{
					settings.ttl_eviction = ttl.clone();
					applied = true;
				}
			}
			if !applied {
				return Err(ttl_eviction_without_row_ttl(&self.tokens, &token));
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
						fragment: self.tokens.fragment(&open),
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

	fn parse_windowed_view_group_members(&mut self) -> Result<Vec<AstWindowedViewGroupMember>, ValueError> {
		self.consume_operator(Operator::OpenBracket)?;
		let mut members = Vec::new();
		loop {
			self.skip_new_line()?;
			if self.current()?.is_operator(Operator::CloseBracket) {
				break;
			}
			members.push(self.parse_windowed_view_group_member()?);
			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}
		self.consume_operator(Operator::CloseBracket)?;
		Ok(members)
	}

	fn parse_windowed_view_group_member(&mut self) -> Result<AstWindowedViewGroupMember, ValueError> {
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
			let duplicate = match self.tokens.text(&key) {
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
						&self.tokens,
						&key,
						"'view', 'duration', 'pane', 'immutable', or 'row'",
					));
				}
			};
			if duplicate {
				return Err(AstError::OperatorWithDuplicateKey {
					key: self.tokens.text(&key).to_string(),
					fragment: self.tokens.fragment(&key),
				}
				.into());
			}
			self.skip_new_line()?;
			self.consume_if(TokenKind::Separator(Separator::Comma))?;
		}
		self.consume_operator(Operator::CloseCurly)?;
		let Some(view) = view else {
			return Err(unexpected_option(&self.tokens, &token, "a member with 'view'"));
		};
		let Some(duration) = duration else {
			return Err(unexpected_option(&self.tokens, &token, "a member with 'duration'"));
		};
		Ok(AstWindowedViewGroupMember {
			token: self.tokens.fragment(&token),
			view,
			duration,
			pane,
			immutable,
			settings,
		})
	}

	fn parse_member_with_entry(&mut self, key: Token<TokenKind>) -> Result<AstOperatorWithEntry, ValueError> {
		Ok(AstOperatorWithEntry {
			key: AstOperatorWithKey::Word(self.tokens.fragment(&key)),
			value: Some(self.parse_operator_with_value()?),
		})
	}
}
