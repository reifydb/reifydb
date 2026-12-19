// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Delimiter, Group, TokenStream, TokenTree};

use crate::generate::compile_error;

struct KeyField {
	name: String,
	ty: String,
	direction: &'static str,
	column: &'static str,
}

pub fn derive_typed_key(input: TokenStream) -> TokenStream {
	let tokens: Vec<TokenTree> = input.into_iter().collect();
	let mut iter = tokens.iter().peekable();

	while let Some(TokenTree::Punct(p)) = iter.peek() {
		if p.as_char() == '#' {
			iter.next();
			if let Some(TokenTree::Group(_)) = iter.peek() {
				iter.next();
			}
		} else {
			break;
		}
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

	match iter.next() {
		Some(TokenTree::Ident(i)) if *i == "struct" => {}
		_ => return compile_error("KeyLayout can only be derived for structs"),
	}

	let name = match iter.next() {
		Some(TokenTree::Ident(i)) => i.to_string(),
		_ => return compile_error("expected struct name"),
	};

	let body = match iter.next() {
		Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => g.clone(),
		Some(TokenTree::Punct(p)) if p.as_char() == '<' => {
			return compile_error("KeyLayout cannot be derived for a generic struct");
		}
		Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis => {
			return compile_error(
				"KeyLayout requires named fields, so a tuple struct cannot carry a direction",
			);
		}
		_ => return compile_error("expected struct body"),
	};

	let fields = match parse_fields(&body) {
		Ok(fields) => fields,
		Err(err) => return err,
	};

	expand(&name, &fields)
}

fn parse_fields(body: &Group) -> Result<Vec<KeyField>, TokenStream> {
	let tokens: Vec<TokenTree> = body.stream().into_iter().collect();
	let mut iter = tokens.iter().peekable();
	let mut fields = Vec::new();

	while iter.peek().is_some() {
		while let Some(TokenTree::Punct(p)) = iter.peek() {
			if p.as_char() == '#' {
				iter.next();
				if let Some(TokenTree::Group(_)) = iter.peek() {
					iter.next();
				}
			} else {
				break;
			}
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
			None => break,
			_ => return Err(compile_error("expected field name")),
		};

		match iter.next() {
			Some(TokenTree::Punct(p)) if p.as_char() == ':' => {}
			_ => return Err(compile_error("expected ':' after field name")),
		}

		let mut ty_tokens: Vec<TokenTree> = Vec::new();
		let mut depth = 0i32;
		loop {
			match iter.peek() {
				Some(TokenTree::Punct(p)) if p.as_char() == ',' && depth == 0 => {
					iter.next();
					break;
				}
				Some(TokenTree::Punct(p)) if p.as_char() == '<' => {
					depth += 1;
					ty_tokens.push((*iter.next().unwrap()).clone());
				}
				Some(TokenTree::Punct(p)) if p.as_char() == '>' => {
					depth -= 1;
					ty_tokens.push((*iter.next().unwrap()).clone());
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

		fields.push(field(field_name, &ty_tokens)?);
	}

	Ok(fields)
}

fn field(name: String, ty_tokens: &[TokenTree]) -> Result<KeyField, TokenStream> {
	let ty = render(ty_tokens);
	let unqualified = strip_path(ty_tokens);

	let direction = match unqualified.first() {
		Some(TokenTree::Ident(i)) if *i == "Asc" => "Asc",
		Some(TokenTree::Ident(i)) if *i == "Desc" => "Desc",
		_ => {
			return Err(compile_error(&format!(
				"field '{}' has type '{}': declare a direction by writing Asc<{}> or Desc<{}>",
				name, ty, ty, ty
			)));
		}
	};

	let opens = matches!(unqualified.get(1), Some(TokenTree::Punct(p)) if p.as_char() == '<');
	let closes = matches!(unqualified.last(), Some(TokenTree::Punct(p)) if p.as_char() == '>');
	if !opens || !closes || unqualified.len() < 4 {
		return Err(compile_error(&format!(
			"field '{}' has type '{}': expected a wrapped inner type",
			name, ty
		)));
	}

	let inner = &unqualified[2..unqualified.len() - 1];
	let column = match column_type(inner) {
		Some(column) => column,
		None => {
			return Err(compile_error(&format!(
				"field '{}' has inner type '{}', which has no key column type",
				name,
				render(inner)
			)));
		}
	};

	Ok(KeyField {
		name,
		ty,
		direction,
		column,
	})
}

fn column_type(inner: &[TokenTree]) -> Option<&'static str> {
	if let [TokenTree::Group(group)] = inner
		&& group.delimiter() == Delimiter::Bracket
	{
		return byte_array_width(group).and_then(|width| match width {
			16 => Some("Blob16"),
			24 => Some("Blob24"),
			_ => None,
		});
	}

	let unqualified = strip_path(inner);
	if unqualified.len() != 1 {
		return None;
	}

	let head = match unqualified.first() {
		Some(TokenTree::Ident(i)) => i.to_string(),
		_ => return None,
	};

	match head.as_str() {
		"u8" | "TimerKind" => Some("U8"),
		"u64" | "i64" | "RowNumber" | "DateTime" | "RowShapeFingerprint" | "ContentVersion" => Some("U64"),
		"Hash128" => Some("Blob16"),
		"Partition" => Some("Bytes"),
		"GroupId" => Some("Blob24"),
		"KeyBytes" => Some("Bytes"),
		"TailBytes" => Some("Tail"),
		_ => None,
	}
}

fn byte_array_width(group: &Group) -> Option<usize> {
	let tokens: Vec<TokenTree> = group.stream().into_iter().collect();
	match tokens.as_slice() {
		[TokenTree::Ident(element), TokenTree::Punct(semi), TokenTree::Literal(len)]
			if *element == "u8" && semi.as_char() == ';' =>
		{
			len.to_string().parse().ok()
		}
		_ => None,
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

fn expand(name: &str, fields: &[KeyField]) -> TokenStream {
	let mut cmp = String::from("::core::cmp::Ordering::Equal");
	for field in fields {
		cmp.push_str(&format!("\n\t\t\t.then_with(|| Ord::cmp(&self.{0}, &other.{0}))", field.name));
	}

	let mut columns = String::new();
	for field in fields {
		columns.push_str(&format!(
			"\n\t\tKeyColumn {{ name: \"{}\", ty: KeyColumnType::{}, direction: Direction::{} }},",
			field.name, field.column, field.direction
		));
	}

	let mut values = String::new();
	for field in fields {
		values.push_str(&format!("\n\t\t\tKeyField::to_key_value(&self.{}),", field.name));
	}

	let mut reads = String::new();
	for (at, field) in fields.iter().enumerate() {
		reads.push_str(&format!("\n\t\t\t{}: KeyField::from_key_value(values[{at}].clone())?,", field.name));
	}

	let mut bounds = String::new();
	for field in fields {
		bounds.push_str(&format!("\n\t{}: KeyField,", field.ty));
	}

	let sealed = if fields.is_empty() {
		String::new()
	} else {
		format!("\n\n#[automatically_derived]\nimpl {} where{}\n{{\n}}", name, bounds)
	};

	let mut low = String::new();
	for field in fields {
		low.push_str(&format!("\n\t\t\t{}: BoundedKey::low(),", field.name));
	}

	let mut high = String::new();
	for field in fields {
		high.push_str(&format!("\n\t\t\t{}: KeyLayout::high(),", field.name));
	}

	let mut successor = String::new();
	for (at, field) in fields.iter().enumerate().rev() {
		successor.push_str(&format!("\t\tif let Some({0}) = DenseKey::successor(&self.{0}) {{\n", field.name));
		successor.push_str("\t\t\treturn Some(Self {");
		for (other, carried) in fields.iter().enumerate() {
			let value = if other < at {
				format!("self.{}.clone()", carried.name)
			} else if other == at {
				carried.name.clone()
			} else {
				String::from("BoundedKey::low()")
			};
			successor.push_str(&format!("\n\t\t\t\t{}: {},", carried.name, value));
		}
		successor.push_str("\n\t\t\t});\n\t\t}\n\n");
	}
	successor.push_str("\t\tNone");

	let mut out = String::new();
	out.push_str(&format!("#[automatically_derived]\nimpl Ord for {name} {{\n"));
	out.push_str("\tfn cmp(&self, other: &Self) -> ::core::cmp::Ordering {\n");
	out.push_str(&format!("\t\t{cmp}\n\t}}\n}}\n\n"));
	out.push_str(&format!("#[automatically_derived]\nimpl PartialOrd for {name} {{\n"));
	out.push_str("\tfn partial_cmp(&self, other: &Self) -> Option<::core::cmp::Ordering> {\n");
	out.push_str("\t\tSome(Ord::cmp(self, other))\n\t}\n}\n\n");
	out.push_str(&format!("#[automatically_derived]\nimpl KeyLayout for {name} {{\n"));
	out.push_str(&format!("\tconst COLUMNS: &'static [KeyColumn] = &[{columns}\n\t];\n\n"));
	out.push_str("\tfn key_values(&self) -> KeyValues {\n");
	out.push_str(&format!("\t\tKeyValues::from_iter([{values}\n\t\t])\n\t}}\n\n"));
	out.push_str("\tfn from_key_values(values: &[KeyValue]) -> Option<Self> {\n");
	out.push_str(&format!("\t\tif values.len() != {} {{\n\t\t\treturn None;\n\t\t}}\n", fields.len()));
	out.push_str(&format!("\t\tSome(Self {{{reads}\n\t\t}})\n\t}}\n\n"));
	out.push_str(&format!("\tfn high() -> Self {{\n\t\tSelf {{{high}\n\t\t}}\n\t}}\n}}\n\n"));
	out.push_str(&format!("#[automatically_derived]\nimpl BoundedKey for {name} {{\n"));
	out.push_str(&format!("\tfn low() -> Self {{\n\t\tSelf {{{low}\n\t\t}}\n\t}}\n}}\n\n"));
	out.push_str(&format!("#[automatically_derived]\nimpl DenseKey for {name} {{\n"));
	out.push_str("\tfn successor(&self) -> Option<Self> {\n");
	out.push_str(&format!("{successor}\n\t}}\n}}"));
	out.push_str(&format!("\n\nconst _: () = KeyColumn::assert_layout(<{name} as KeyLayout>::COLUMNS);"));
	out.push_str(&sealed);

	out.parse().expect("derived KeyLayout impl must be valid Rust")
}

#[cfg(test)]
mod tests;
