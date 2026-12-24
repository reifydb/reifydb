// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Ident, TokenStream};
use quote::quote;
use syn::{Error, Fields, ItemStruct, Result, Type, ext::IdentExt};

use super::{codec, root};

pub(crate) fn expand(item: ItemStruct) -> Result<TokenStream> {
	let root = root();
	let codec = codec();
	let name = &item.ident;
	if !item.generics.params.is_empty() {
		return Err(Error::new_spanned(&item.generics, "a port struct cannot be generic"));
	}
	let Fields::Named(fields) = &item.fields else {
		return Err(Error::new_spanned(&item, "a port struct needs named fields"));
	};
	let names: Vec<&Ident> = fields.named.iter().filter_map(|field| field.ident.as_ref()).collect();
	let types: Vec<&Type> = fields.named.iter().map(|field| &field.ty).collect();
	let labels = names.iter().map(|name| name.unraw().to_string());
	let label = name.unraw().to_string();
	Ok(quote! {
		#item

		impl #root::codec::PortLayout for #name {
			const LAYOUT: u64 = {
				let hash = #root::hash::fnv(#label);
				#(
					let hash = #root::hash::mix(hash, #root::hash::fnv(#labels));
					let hash = #root::hash::mix(hash, <#types as #root::codec::PortLayout>::LAYOUT);
				)*
				hash
			};
		}

		impl #root::codec::PortEncode for #name {
			fn encode(
				&self,
				__writer: &mut #codec::writer::Writer<'_>,
			) -> ::std::result::Result<(), #codec::error::EncodeError> {
				#(#root::codec::PortEncode::encode(&self.#names, __writer)?;)*
				::std::result::Result::Ok(())
			}
		}

		impl<'wire> #root::codec::PortDecode<'wire> for #name {
			const BYTES_MIN: usize = 0 #(+ <#types as #root::codec::PortDecode<'wire>>::BYTES_MIN)*;

			fn decode(
				__reader: &mut #codec::reader::Reader<'wire>,
			) -> ::std::result::Result<Self, #codec::error::DecodeError> {
				::std::result::Result::Ok(Self {
					#(#names: #root::codec::PortDecode::decode(__reader)?),*
				})
			}
		}

		#[cfg(any(test, feature = "testing"))]
		impl #root::sample::PortSample for #name {
			fn samples() -> ::std::vec::Vec<Self> {
				let __rounds = #root::sample::rounds(&[
					#(<#types as #root::sample::PortSample>::samples().len()),*
				]);
				(0..__rounds)
					.map(|__call| Self { #(#names: #root::sample::sample(__call)),* })
					.collect()
			}
		}
	})
}
