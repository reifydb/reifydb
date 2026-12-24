// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::TokenStream;
use quote::{format_ident, quote};
use syn::{Ident, ItemTrait, Result};

use super::{
	method::{Method, Passing, screaming, static_form},
	root,
};

struct Sampled {
	bindings: Vec<TokenStream>,
	passed: Vec<TokenStream>,
	counts: Vec<TokenStream>,
}

pub(crate) fn expand(item: &ItemTrait, methods: &[Method]) -> Result<TokenStream> {
	let port = &item.ident;
	let vis = &item.vis;
	let echo = format_ident!("{port}Echo");
	let conformance = format_ident!("{}_conformance", screaming(port).to_lowercase());
	let echoes = methods.iter().map(echo_method).collect::<Result<Vec<_>>>()?;
	let drives = methods.iter().map(drive_method).collect::<Result<Vec<_>>>()?;
	Ok(quote! {
		#[cfg(any(test, feature = "testing"))]
		#[derive(Default)]
		#vis struct #echo {
			calls: usize,
		}

		#[cfg(any(test, feature = "testing"))]
		impl #port for #echo {
			#(#echoes)*
		}

		#[cfg(any(test, feature = "testing"))]
		#vis fn #conformance(mut __port: impl #port) {
			let mut __next = 0;
			#(#drives)*
		}
	})
}

fn sampled(method: &Method) -> Result<Sampled> {
	let root = root();
	let mut sampled = Sampled {
		bindings: Vec::new(),
		passed: Vec::new(),
		counts: Vec::new(),
	};
	for argument in &method.arguments {
		let name = sample_name(&argument.name);
		let ty = static_form(&argument.owned)?;
		sampled.bindings.push(quote!(let #name = #root::sample::sample::<#ty>(__call);));
		sampled.counts.push(quote!(<#ty as #root::sample::PortSample>::samples().len()));
		sampled.passed.push(match argument.passing {
			Passing::Lent => quote!(&#name),
			Passing::Moved => quote!(#name),
		});
	}
	Ok(sampled)
}

fn sample_name(name: &Ident) -> Ident {
	format_ident!("__sample_{name}")
}

fn echo_method(method: &Method) -> Result<TokenStream> {
	let root = root();
	let Method {
		label,
		signature,
		reply,
		..
	} = method;
	let Sampled {
		bindings,
		passed,
		..
	} = sampled(method)?;
	let names = method.arguments.iter().map(|argument| &argument.name);
	let back = method.back.iter().map(|back| &back.name);
	Ok(quote! {
		#signature {
			#(let _ = #back;)*
			let __call = self.calls;
			self.calls += 1;
			#(#bindings)*
			#(::std::assert_eq!(#names, #passed, "argument {} of {}", ::std::stringify!(#names), #label);)*
			::std::result::Result::Ok(#root::sample::sample::<#reply>(__call))
		}
	})
}

fn drive_method(method: &Method) -> Result<TokenStream> {
	let root = root();
	let Method {
		name,
		label,
		reply,
		..
	} = method;
	let Sampled {
		bindings,
		passed,
		counts,
	} = sampled(method)?;
	let back = method.back.iter().map(|_| quote!(&mut #root::message::no_host(),));
	Ok(quote! {
		let __rounds = #root::sample::rounds(&[
			<#reply as #root::sample::PortSample>::samples().len(),
			#(#counts),*
		]);
		for __call in __next..__next + __rounds {
			#(#bindings)*
			let __answer = __port.#name(#(#back)* #(#passed),*);
			let __answer = __answer.expect(#label);
			::std::assert_eq!(__answer, #root::sample::sample::<#reply>(__call), "answer of {}", #label);
		}
		__next += __rounds;
	})
}
