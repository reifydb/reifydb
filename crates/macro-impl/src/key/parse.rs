// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Delimiter, Group, TokenStream, TokenTree};

use crate::{
	generate::compile_error,
	key::{KeyColumn, KeyField},
};

pub(crate) fn parse_key_attribute(group: &Group) -> Option<String> {
	let tokens: Vec<TokenTree> = group.stream().into_iter().collect();
	let mut iter = tokens.iter();

	match iter.next() {
		Some(TokenTree::Ident(i)) if *i == "key" => {}
		_ => return None,
	}

	let inner = match iter.next() {
		Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis => g.clone(),
		_ => return None,
	};

	let inner_tokens: Vec<TokenTree> = inner.stream().into_iter().collect();
	match inner_tokens.as_slice() {
		[TokenTree::Ident(tag_ident), TokenTree::Punct(eq), TokenTree::Ident(variant)]
			if *tag_ident == "tag" && eq.as_char() == '=' =>
		{
			Some(variant.to_string())
		}
		_ => None,
	}
}

pub(crate) fn parse_fields(body: &Group) -> Result<Vec<KeyField>, TokenStream> {
	let tokens: Vec<TokenTree> = body.stream().into_iter().collect();
	let mut iter = tokens.iter().peekable();
	let mut fields = Vec::new();

	while iter.peek().is_some() {
		let mut attribute: Option<FieldAttribute> = None;
		while let Some(TokenTree::Punct(p)) = iter.peek() {
			if p.as_char() == '#' {
				iter.next();
				if let Some(TokenTree::Group(g)) = iter.peek() {
					if g.delimiter() == Delimiter::Bracket
						&& let Some(found) = field_attribute(g)
					{
						attribute = Some(found);
					}
					iter.next();
				}
			} else {
				break;
			}
		}
		if iter.peek().is_none() {
			break;
		}

		if let Some(TokenTree::Ident(i)) = iter.peek()
			&& *i == "pub"
		{
			iter.next();
			if let Some(TokenTree::Group(g)) = iter.peek()
				&& g.delimiter() == Delimiter::Parenthesis
			{
				iter.next();
			}
		}

		let field_name = match iter.next() {
			Some(TokenTree::Ident(i)) => i.to_string(),
			_ => return Err(compile_error("expected field name")),
		};

		match iter.next() {
			Some(TokenTree::Punct(p)) if p.as_char() == ':' => {}
			_ => return Err(compile_error("expected ':' after field name")),
		}

		let mut ty_tokens: Vec<TokenTree> = Vec::new();
		loop {
			match iter.peek() {
				Some(TokenTree::Punct(p)) if p.as_char() == ',' => {
					iter.next();
					break;
				}
				Some(t) => {
					ty_tokens.push((*t).clone());
					iter.next();
				}
				None => break,
			}
		}

		if ty_tokens.is_empty() {
			return Err(compile_error(&format!("field '{}' has no type", field_name)));
		}

		let ty = render(&ty_tokens);
		let column = match attribute {
			Some(FieldAttribute::ReprU8) => KeyColumn::ReprU8,
			Some(FieldAttribute::Display) => KeyColumn::DisplayStr,
			Some(FieldAttribute::Tagged) if ty.ends_with("IndexId") => KeyColumn::TaggedIndexId,
			Some(FieldAttribute::Varint) if ty.ends_with("u128") => KeyColumn::VarintU128,
			Some(FieldAttribute::Tagged) | Some(FieldAttribute::Varint) => {
				return Err(compile_error(&format!(
					"field '{}' has type '{}', which its key attribute does not apply to",
					field_name, ty
				)));
			}
			None => match column_type(&ty_tokens) {
				Some(column) => column,
				None => {
					return Err(compile_error(&format!(
						"field '{}' has type '{}', which has no flat key column type",
						field_name, ty
					)));
				}
			},
		};

		if fields.last().is_some_and(|last: &KeyField| matches!(last.column, KeyColumn::RawTail)) {
			return Err(compile_error(&format!(
				"field '{}' follows a raw tail, which must be the last field because it takes the rest of the key",
				field_name
			)));
		}

		fields.push(KeyField {
			name: field_name,
			column,
			ty,
		});
	}

	Ok(fields)
}

#[derive(Clone, Copy)]
enum FieldAttribute {
	ReprU8,
	Display,
	Tagged,
	Varint,
}

fn field_attribute(group: &Group) -> Option<FieldAttribute> {
	let tokens: Vec<TokenTree> = group.stream().into_iter().collect();
	let mut iter = tokens.iter();

	match iter.next() {
		Some(TokenTree::Ident(i)) if *i == "key" => {}
		_ => return None,
	}

	let inner = match iter.next() {
		Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis => g.clone(),
		_ => return None,
	};

	let inner_tokens: Vec<TokenTree> = inner.stream().into_iter().collect();
	match inner_tokens.as_slice() {
		[TokenTree::Ident(repr), TokenTree::Punct(eq), TokenTree::Ident(width)]
			if *repr == "repr" && eq.as_char() == '=' && *width == "u8" =>
		{
			Some(FieldAttribute::ReprU8)
		}
		[TokenTree::Ident(word)] if *word == "display" => Some(FieldAttribute::Display),
		[TokenTree::Ident(word)] if *word == "tagged" => Some(FieldAttribute::Tagged),
		[TokenTree::Ident(word)] if *word == "varint" => Some(FieldAttribute::Varint),
		_ => None,
	}
}

fn column_type(tokens: &[TokenTree]) -> Option<KeyColumn> {
	if let [TokenTree::Group(group)] = tokens {
		return (group.delimiter() == Delimiter::Bracket && is_byte_array_16(group))
			.then_some(KeyColumn::Blob16);
	}

	if is_option_u8(tokens) {
		return Some(KeyColumn::OptionU8);
	}

	if is_generic_of(tokens, "Vec", "u8") {
		return Some(KeyColumn::RawTail);
	}

	if is_generic_of(strip_path(tokens), "Asc", "RowNumber") {
		return Some(KeyColumn::AscRowNumber);
	}

	if is_generic_of(strip_path(tokens), "Asc", "u64") {
		return Some(KeyColumn::AscU64);
	}

	let unqualified = strip_path(tokens);
	if unqualified.len() != 1 {
		return None;
	}

	let head = match unqualified.first() {
		Some(TokenTree::Ident(i)) => i.to_string(),
		_ => return None,
	};

	match head.as_str() {
		"u8" => Some(KeyColumn::U8),
		"u16" => Some(KeyColumn::U16),
		"u32" => Some(KeyColumn::U32),
		"u64" => Some(KeyColumn::U64),
		"RowNumber" => Some(KeyColumn::RowNumber),
		"GroupId" => Some(KeyColumn::GroupId),
		"TableId" => Some(KeyColumn::TableId),
		"ColumnId" => Some(KeyColumn::ColumnId),
		"ObjectId" => Some(KeyColumn::ObjectId),
		"StorageId" => Some(KeyColumn::StorageId),
		"QueueId" => Some(KeyColumn::QueueId),
		"RingBufferId" => Some(KeyColumn::RingBufferId),
		"SeriesId" => Some(KeyColumn::SeriesId),
		"DateTime" => Some(KeyColumn::DateTime),
		"Partition" => Some(KeyColumn::Partition),
		"FlowId" => Some(KeyColumn::FlowId),
		"FlowEdgeId" => Some(KeyColumn::FlowEdgeId),
		"OperatorId" => Some(KeyColumn::OperatorId),
		"HandlerId" => Some(KeyColumn::HandlerId),
		"TestId" => Some(KeyColumn::TestId),
		"NamespaceId" => Some(KeyColumn::NamespaceId),
		"SumTypeId" => Some(KeyColumn::SumTypeId),
		"SequenceId" => Some(KeyColumn::SequenceId),
		"EpochSeconds" => Some(KeyColumn::EpochSeconds),
		"IdentityId" => Some(KeyColumn::IdentityId),
		"AuthenticationId"
		| "AuthenticationMethodId"
		| "IdentityAttributeId"
		| "RoleId"
		| "PolicyId"
		| "TokenId" => Some(KeyColumn::U64),
		"ViewId" => Some(KeyColumn::ViewId),
		"SinkId" => Some(KeyColumn::SinkId),
		"WindowedViewGroupId" => Some(KeyColumn::WindowedViewGroupId),
		"DurableSubscriptionId" => Some(KeyColumn::DurableSubscriptionId),
		"SourceId" => Some(KeyColumn::SourceId),
		"BindingId" => Some(KeyColumn::BindingId),
		"DictionaryId" => Some(KeyColumn::DictionaryId),
		"ProcedureId" => Some(KeyColumn::ProcedureId),
		"ColumnPropertyId" => Some(KeyColumn::ColumnPropertyId),
		"RowShapeFingerprint" => Some(KeyColumn::RowShapeFingerprint),
		"RowShapeId" => Some(KeyColumn::RowShapeId),
		"IndexId" => Some(KeyColumn::IndexId),
		"RelationshipId" => Some(KeyColumn::RelationshipId),
		"MigrationId" => Some(KeyColumn::MigrationId),
		"MigrationEventId" => Some(KeyColumn::MigrationEventId),
		"PrimaryKeyId" => Some(KeyColumn::PrimaryKeyId),
		"ColumnBlockId" => Some(KeyColumn::ColumnBlockId),
		"EncodedKey" => Some(KeyColumn::EscapedBytes),
		"KeyspaceId" => Some(KeyColumn::KeyspaceId),
		"EncodedIndexKey" => Some(KeyColumn::RawTail),
		"SortRun" => Some(KeyColumn::SortRun),
		_ => None,
	}
}

fn is_generic_of(tokens: &[TokenTree], outer: &str, inner: &str) -> bool {
	matches!(
		tokens,
		[TokenTree::Ident(o), TokenTree::Punct(lt), TokenTree::Ident(u), TokenTree::Punct(gt)]
			if *o == outer && lt.as_char() == '<' && *u == inner && gt.as_char() == '>'
	)
}

fn is_option_u8(tokens: &[TokenTree]) -> bool {
	matches!(
		tokens,
		[TokenTree::Ident(o), TokenTree::Punct(lt), TokenTree::Ident(u), TokenTree::Punct(gt)]
			if *o == "Option" && lt.as_char() == '<' && *u == "u8" && gt.as_char() == '>'
	)
}

fn is_byte_array_16(group: &Group) -> bool {
	let tokens: Vec<TokenTree> = group.stream().into_iter().collect();
	match tokens.as_slice() {
		[TokenTree::Ident(element), TokenTree::Punct(semi), TokenTree::Literal(len)] => {
			*element == "u8" && semi.as_char() == ';' && len.to_string() == "16"
		}
		_ => false,
	}
}

fn strip_path(tokens: &[TokenTree]) -> &[TokenTree] {
	let mut at = 0;
	if is_colon(tokens.first()) && is_colon(tokens.get(1)) {
		at = 2;
	}
	while matches!(tokens.get(at), Some(TokenTree::Ident(_)))
		&& is_colon(tokens.get(at + 1))
		&& is_colon(tokens.get(at + 2))
	{
		at += 3;
	}
	&tokens[at..]
}

fn is_colon(token: Option<&TokenTree>) -> bool {
	matches!(token, Some(TokenTree::Punct(p)) if p.as_char() == ':')
}

fn render(tokens: &[TokenTree]) -> String {
	tokens.iter().map(|token| token.to_string()).collect()
}
