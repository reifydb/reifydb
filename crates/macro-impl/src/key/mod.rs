// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Delimiter, TokenStream, TokenTree};

use crate::{
	generate::compile_error,
	key::parse::{parse_fields, parse_key_attribute},
	key_conformance::expand_tests,
};

mod column;
mod parse;

pub struct KeyField {
	pub name: String,
	pub column: KeyColumn,
	pub ty: String,
}

#[derive(Clone, Copy)]
pub enum KeyColumn {
	U8,
	U16,
	U32,
	U64,
	RowNumber,
	GroupId,
	Blob16,
	TableId,
	ColumnId,
	ObjectId,
	StorageId,
	FlowId,
	FlowEdgeId,
	OperatorId,
	HandlerId,
	TestId,
	NamespaceId,
	SumTypeId,
	SequenceId,
	EpochSeconds,
	IdentityId,
	ViewId,
	SeriesId,
	SinkId,
	WindowedViewGroupId,
	DurableSubscriptionId,
	SourceId,
	QueueId,
	RingBufferId,
	BindingId,
	DictionaryId,
	ProcedureId,
	DateTime,
	Partition,
	ColumnPropertyId,
	RowShapeFingerprint,
	RowShapeId,
	RelationshipId,
	MigrationId,
	MigrationEventId,
	PrimaryKeyId,
	ColumnBlockId,
	IndexId,
	OptionU8,
	ReprU8,
	Str,
	DisplayStr,
	EscapedBytes,
	KeyspaceId,
	RawTail,
	TaggedIndexId,
	VarintU128,
	SortRun,
	AscRowNumber,
	AscU64,
}

pub fn derive_key(input: TokenStream) -> TokenStream {
	let tokens: Vec<TokenTree> = input.into_iter().collect();
	let mut iter = tokens.iter().peekable();

	let mut tag: Option<String> = None;
	while let Some(TokenTree::Punct(p)) = iter.peek() {
		if p.as_char() != '#' {
			break;
		}
		iter.next();
		match iter.next() {
			Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Bracket => {
				if let Some(found) = parse_key_attribute(g) {
					tag = Some(found);
				}
			}
			_ => return compile_error("expected an attribute after '#'"),
		}
	}

	let tag = match tag {
		Some(tag) => tag,
		None => return compile_error("KeyCodec requires #[key(tag = Variant)] naming its KeyTag"),
	};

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

	match iter.next() {
		Some(TokenTree::Ident(i)) if *i == "struct" => {}
		_ => return compile_error("KeyCodec can only be derived for structs"),
	}

	let name = match iter.next() {
		Some(TokenTree::Ident(i)) => i.to_string(),
		_ => return compile_error("expected struct name"),
	};

	let body = match iter.next() {
		Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => g.clone(),
		Some(TokenTree::Punct(p)) if p.as_char() == '<' => {
			return compile_error("KeyCodec cannot be derived for a generic struct");
		}
		Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis => {
			return compile_error("KeyCodec requires named fields, so a tuple struct has no field order");
		}
		_ => return compile_error("expected struct body"),
	};

	let fields = match parse_fields(&body) {
		Ok(fields) => fields,
		Err(err) => return err,
	};

	expand(&name, &tag, &fields)
}

fn expand(name: &str, tag: &str, fields: &[KeyField]) -> TokenStream {
	let capacity: usize = 1 + fields.iter().map(|f| f.column.width()).sum::<usize>();

	let mut encode_body = String::new();
	for field in fields {
		encode_body.push_str("\t\t");
		encode_body.push_str(&field.column.encode_stmt(&field.name));
		encode_body.push('\n');
	}

	let mut decode_body = String::new();
	for field in fields {
		decode_body.push_str(&format!("\t\t\t{}: {},\n", field.name, field.column.decode_expr(&field.ty)));
	}

	let mut out = String::new();
	out.push_str(&format!("impl {name} {{\n"));
	out.push_str(&format!("\tpub const TAG: KeyTag = KeyTag::{tag};\n\n"));
	out.push_str("\tpub fn encode(&self) -> EncodedKey {\n");
	out.push_str(&format!(
		"\t\tlet mut serializer = ::reifydb_codec::key::serializer::KeySerializer::with_capacity({capacity});\n"
	));
	out.push_str("\t\tserializer.extend_u8(Self::TAG as u8);\n");
	out.push_str(&encode_body);
	out.push_str("\t\tserializer.to_encoded_key()\n\t}\n\n");
	out.push_str("\tpub fn decode(key: &EncodedKey) -> Option<Self> {\n");
	out.push_str(
		"\t\tlet mut de = ::reifydb_codec::key::deserializer::KeyDeserializer::from_bytes(key.as_slice());\n",
	);
	out.push_str("\t\tlet found: KeyTag = de.read_u8().ok()?.try_into().ok()?;\n");
	out.push_str("\t\tif found != Self::TAG {\n\t\t\treturn None;\n\t\t}\n");
	out.push_str(&format!("\t\tlet decoded = Self {{\n{decode_body}\t\t}};\n"));
	out.push_str("\t\tif !de.is_empty() {\n\t\t\treturn None;\n\t\t}\n");
	out.push_str("\t\tSome(decoded)\n\t}\n}\n\n");

	out.push_str(&format!("#[automatically_derived]\nimpl KeyFields for {name} {{\n"));
	out.push_str("\tfn fields(&self) -> ::smallvec::SmallVec<[Field<'_>; 6]> {\n");
	out.push_str("\t\t::smallvec::smallvec![\n");
	for field in fields {
		for expr in field.column.field_exprs(&field.name) {
			out.push_str(&format!("\t\t\t{expr},\n"));
		}
	}
	out.push_str("\t\t]\n\t}\n}\n\n");
	out.push_str(&format!("#[automatically_derived]\nimpl {name} {{\n"));
	out.push_str("\tpub fn cmp_fields(&self, other: &Self) -> ::core::cmp::Ordering {\n");
	for field in fields {
		for expr in field.column.field_exprs(&field.name) {
			let theirs = expr.replace("self.", "other.");
			out.push_str(&format!(
				"\t\tmatch Ord::cmp(&{expr}, &{theirs}) {{\n\t\t\t::core::cmp::Ordering::Equal => {{}}\n\t\t\tordering => return ordering,\n\t\t}}\n"
			));
		}
	}
	out.push_str("\t\t::core::cmp::Ordering::Equal\n\t}\n}\n\n");
	out.push_str(&expand_tests(name, fields));

	out.parse().expect("derived key impl must be valid Rust")
}

#[cfg(test)]
mod tests;
