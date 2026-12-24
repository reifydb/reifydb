// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Ident, TokenStream};
use quote::{format_ident, quote};
use syn::{ItemTrait, Result};

use super::{
	codec, conformance,
	method::{Method, Passing, borrows, methods, screaming, static_form, wire_form},
	root,
};

struct Names {
	port: Ident,
	label: String,
	call: Ident,
	reply: Ident,
	client: Ident,
	hash: Ident,
	dispatch: Ident,
}

pub(crate) fn expand(item: ItemTrait) -> Result<TokenStream> {
	let methods = methods(&item)?;
	let screaming = screaming(&item.ident);
	let names = Names {
		port: item.ident.clone(),
		label: item.ident.to_string(),
		call: format_ident!("{}Call", item.ident),
		reply: format_ident!("{}Reply", item.ident),
		client: format_ident!("{}Client", item.ident),
		hash: format_ident!("{screaming}_HASH"),
		dispatch: format_ident!("dispatch_{}", screaming.to_lowercase()),
	};
	let call = call(&item, &names, &methods)?;
	let reply = reply(&item, &names, &methods);
	let hash = hash(&item, &names, &methods)?;
	let dispatch = dispatch(&item, &names, &methods);
	let client = client(&item, &names, &methods);
	let conformance = conformance::expand(&item, &methods)?;
	Ok(quote! {
		#item
		#call
		#reply
		#hash
		#dispatch
		#client
		#conformance
	})
}

fn call(item: &ItemTrait, names: &Names, methods: &[Method]) -> Result<TokenStream> {
	let root = root();
	let codec = codec();
	let vis = &item.vis;
	let Names {
		label,
		call,
		..
	} = names;
	let mut variants = Vec::new();
	let mut decodes = Vec::new();
	let mut borrowed = false;
	for method in methods {
		let Method {
			variant,
			tag,
			arguments,
			..
		} = method;
		let fields: Vec<_> = arguments.iter().map(|argument| &argument.name).collect();
		let owned: Vec<_> = arguments.iter().map(|argument| &argument.owned).collect();
		for ty in &owned {
			borrowed |= borrows(ty)?;
		}
		variants.push(quote!(#variant { #(#fields: #owned),* }));
		decodes.push(quote! {
			#tag => Self::#variant { #(#fields: #root::codec::PortDecode::decode(__reader)?),* }
		});
	}
	let generics = borrowed.then(|| quote!(<'wire>));
	Ok(quote! {
		#[derive(Debug, PartialEq)]
		#vis enum #call #generics {
			#(#variants),*
		}

		impl<'wire> #root::codec::PortDecode<'wire> for #call #generics {
			const BYTES_MIN: usize = 1;

			fn decode(
				__reader: &mut #codec::reader::Reader<'wire>,
			) -> ::std::result::Result<Self, #codec::error::DecodeError> {
				let __offset = __reader.offset();
				::std::result::Result::Ok(match __reader.u8()? {
					#(#decodes,)*
					__tag => {
						return ::std::result::Result::Err(
							#root::codec::unknown_tag(#label, __tag, __offset),
						);
					}
				})
			}
		}
	})
}

fn reply(item: &ItemTrait, names: &Names, methods: &[Method]) -> TokenStream {
	let root = root();
	let codec = codec();
	let vis = &item.vis;
	let Names {
		label,
		reply,
		..
	} = names;
	let variants: Vec<_> = methods.iter().map(|method| &method.variant).collect();
	let types = methods.iter().map(|method| &method.reply);
	let tags: Vec<_> = methods.iter().map(|method| method.tag).collect();
	quote! {
		#[derive(Debug, PartialEq)]
		#vis enum #reply {
			#(#variants(#types)),*
		}

		impl #root::codec::PortEncode for #reply {
			fn encode(
				&self,
				__writer: &mut #codec::writer::Writer<'_>,
			) -> ::std::result::Result<(), #codec::error::EncodeError> {
				match self {
					#(Self::#variants(__value) => {
						__writer.u8(#tags);
						#root::codec::PortEncode::encode(__value, __writer)
					})*
				}
			}
		}

		impl<'wire> #root::codec::PortDecode<'wire> for #reply {
			const BYTES_MIN: usize = 1;

			fn decode(
				__reader: &mut #codec::reader::Reader<'wire>,
			) -> ::std::result::Result<Self, #codec::error::DecodeError> {
				let __offset = __reader.offset();
				::std::result::Result::Ok(match __reader.u8()? {
					#(#tags => Self::#variants(#root::codec::PortDecode::decode(__reader)?),)*
					__tag => {
						return ::std::result::Result::Err(
							#root::codec::unknown_tag(#label, __tag, __offset),
						);
					}
				})
			}
		}
	}
}

fn hash(item: &ItemTrait, names: &Names, methods: &[Method]) -> Result<TokenStream> {
	let root = root();
	let vis = &item.vis;
	let hash = &names.hash;
	let mut parts = Vec::new();
	for method in methods {
		let Method {
			label,
			reply,
			..
		} = method;
		let takes_back = u64::from(method.back.is_some());
		let layouts = method
			.arguments
			.iter()
			.map(|argument| static_form(&wire_form(&argument.owned)?))
			.collect::<Result<Vec<_>>>()?;
		parts.push(quote! {
			let hash = #root::hash::mix(hash, #root::hash::fnv(#label));
			let hash = #root::hash::mix(hash, #takes_back);
			#(let hash = #root::hash::mix(hash, <#layouts as #root::codec::PortLayout>::LAYOUT);)*
			let hash = #root::hash::mix(hash, <#reply as #root::codec::PortLayout>::LAYOUT);
		});
	}
	Ok(quote! {
		#vis const #hash: u64 = {
			let hash = #root::hash::SEED;
			#(#parts)*
			hash
		};
	})
}

fn dispatch(item: &ItemTrait, names: &Names, methods: &[Method]) -> TokenStream {
	let root = root();
	let vis = &item.vis;
	let Names {
		port,
		call,
		reply,
		dispatch,
		..
	} = names;
	let arms = methods.iter().map(|method| {
		let Method {
			name,
			variant,
			tag,
			arguments,
			..
		} = method;
		let fields = arguments.iter().map(|argument| &argument.name);
		let back = method.back.iter().map(|_| quote!(__back,));
		let passed = arguments.iter().map(|argument| {
			let name = &argument.name;
			match argument.passing {
				Passing::Lent => quote!(&#name),
				Passing::Moved => quote!(#name),
			}
		});
		quote! {
			#call::#variant { #(#fields),* } => {
				(#tag, __port.#name(#(#back)* #(#passed),*).map(#reply::#variant))
			}
		}
	});
	let bounds = methods.iter().find_map(|method| method.back.as_ref()).map(|back| &back.bounds).into_iter();
	let (back_generic, back_argument) = match bounds.clone().next() {
		Some(_) => (quote!(#(, __Back: #bounds)*), quote!(__back: &mut __Back,)),
		None => (quote!(), quote!()),
	};
	quote! {
		#vis fn #dispatch<__Port: #port #back_generic>(
			__port: &mut __Port,
			#back_argument
			__message: &[u8],
		) -> ::std::result::Result<::std::vec::Vec<u8>, #root::message::PortError> {
			let (__tag, __answer) = match #root::message::decode_all::<#call>(__message)? {
				#(#arms)*
			};
			#root::message::reply(__tag, __answer)
		}
	}
}

fn client(item: &ItemTrait, names: &Names, methods: &[Method]) -> TokenStream {
	let root = root();
	let codec = codec();
	let vis = &item.vis;
	let Names {
		port,
		label,
		reply,
		client,
		..
	} = names;
	let has_back = methods.iter().any(|method| method.back.is_some());
	let transport = match has_back {
		true => quote!(#root::message::GuestTransport),
		false => quote!(#root::message::HostTransport),
	};
	let bodies = methods.iter().map(|method| {
		let Method {
			label: method_label,
			variant,
			tag,
			signature,
			arguments,
			..
		} = method;
		let fields = arguments.iter().map(|argument| &argument.name);
		let back = match (&method.back, has_back) {
			(Some(back), _) => {
				let name = &back.name;
				quote!(#name,)
			}
			(None, true) => quote!(&mut #root::message::no_host(),),
			(None, false) => quote!(),
		};
		let mismatch = (methods.len() > 1).then(|| {
			quote! {
				_ => ::std::result::Result::Err(
					#root::message::unexpected_reply(#label, #method_label, &__reply),
				),
			}
		});
		quote! {
			#signature {
				let mut __message = ::std::vec::Vec::new();
				let mut __writer = #codec::writer::Writer::new(&mut __message);
				__writer.u8(#tag);
				#(#root::codec::PortEncode::encode(&#fields, &mut __writer)
					.map_err(#root::message::PortError::from)?;)*
				let __reply = self.transport.call(#back &__message)?;
				match #root::message::read_reply::<#reply>(#tag, &__reply)? {
					#reply::#variant(__value) => ::std::result::Result::Ok(__value),
					#mismatch
				}
			}
		}
	});
	quote! {
		#vis struct #client<__Transport> {
			#vis transport: __Transport,
		}

		impl<__Transport: #transport> #port for #client<__Transport> {
			#(#bodies)*
		}
	}
}
