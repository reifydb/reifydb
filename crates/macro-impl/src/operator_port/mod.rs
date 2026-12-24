// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::TokenStream;
use quote::quote;
use syn::{Error, Item, parse2};

pub mod conformance;
pub mod method;
pub mod port;
pub mod record;

pub fn operator_port(attribute: TokenStream, item: TokenStream) -> TokenStream {
	if !attribute.is_empty() {
		return Error::new_spanned(attribute, "operator_port accepts no argument").into_compile_error();
	}
	let expanded = match parse2::<Item>(item) {
		Ok(Item::Trait(item)) => port::expand(item),
		Ok(Item::Struct(item)) => record::expand(item),
		Ok(other) => Err(Error::new_spanned(other, "operator_port expects a trait or a struct")),
		Err(error) => Err(error),
	};
	expanded.unwrap_or_else(Error::into_compile_error)
}

pub(crate) fn root() -> TokenStream {
	quote!(::reifydb_sdk::flow::port)
}

pub(crate) fn codec() -> TokenStream {
	quote!(::reifydb_sdk::__codec)
}

#[cfg(test)]
mod tests;
