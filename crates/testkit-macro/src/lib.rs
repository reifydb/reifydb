// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use proc_macro::{Delimiter, Group, Punct, Spacing, TokenStream, TokenTree};

#[proc_macro_attribute]
pub fn test(attr: TokenStream, item: TokenStream) -> TokenStream {
	match expand(attr, item) {
		Ok(tokens) => tokens,
		Err(message) => compile_error(&message),
	}
}

fn expand(attr: TokenStream, item: TokenStream) -> Result<TokenStream, String> {
	if !attr.is_empty() {
		return Err("#[reifydb_testkit_macro::test] takes no arguments".to_string());
	}
	let tokens: Vec<TokenTree> = item.into_iter().collect();
	let at = tokens
		.iter()
		.position(|token| matches!(token, TokenTree::Ident(ident) if ident.to_string() == "fn"))
		.ok_or_else(|| "#[reifydb_testkit_macro::test] goes on a fn".to_string())?;
	let (name, params, body) = match &tokens[at + 1..] {
		[TokenTree::Ident(name), TokenTree::Group(params), TokenTree::Group(body)]
			if params.delimiter() == Delimiter::Parenthesis && body.delimiter() == Delimiter::Brace =>
		{
			(name, params, body)
		}
		_ => {
			return Err("#[reifydb_testkit_macro::test] expects fn name(seeds: Seeds) { .. } with no generics or return type"
				.to_string());
		}
	};

	let mut args = parse(&format!("::core::concat!(::core::module_path!(), \"::{name}\"),"))?;
	args.extend([TokenTree::Punct(Punct::new('|', Spacing::Alone))]);
	args.extend(params.stream());
	args.extend([TokenTree::Punct(Punct::new('|', Spacing::Alone)), TokenTree::Group(body.clone())]);

	let mut call = parse("::reifydb_testkit::run::each_seed")?;
	call.extend([TokenTree::Group(Group::new(Delimiter::Parenthesis, args))]);
	call.extend(parse(";")?);

	let mut out: TokenStream = tokens[..at].iter().cloned().collect();
	out.extend(parse("#[test] fn")?);
	out.extend([TokenTree::Ident(name.clone())]);
	out.extend(parse("()")?);
	out.extend([TokenTree::Group(Group::new(Delimiter::Brace, call))]);
	Ok(out)
}

fn parse(source: &str) -> Result<TokenStream, String> {
	TokenStream::from_str(source)
		.map_err(|error| format!("#[reifydb_testkit_macro::test] produced invalid tokens: {error:?}"))
}

fn compile_error(message: &str) -> TokenStream {
	TokenStream::from_str(&format!("::core::compile_error!({message:?});"))
		.unwrap_or_else(|error| panic!("compile_error! for '{message}' did not tokenize: {error:?}"))
}
