// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]

mod chaos_test;
mod test;

use std::str::FromStr;

use proc_macro::TokenStream;

#[proc_macro]
pub fn chaos_test(input: TokenStream) -> TokenStream {
	match chaos_test::expand(input) {
		Ok(tokens) => tokens,
		Err(message) => compile_error(&message),
	}
}

#[proc_macro_attribute]
pub fn test(attr: TokenStream, item: TokenStream) -> TokenStream {
	match test::expand(attr, item) {
		Ok(tokens) => tokens,
		Err(message) => compile_error(&message),
	}
}

fn compile_error(message: &str) -> TokenStream {
	TokenStream::from_str(&format!("::core::compile_error!({message:?});"))
		.unwrap_or_else(|error| panic!("compile_error! for '{message}' did not tokenize: {error:?}"))
}
