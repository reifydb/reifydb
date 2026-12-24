// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Group, Ident, Span, TokenStream, TokenTree};
use quote::quote;
use syn::{
	Error, FnArg, GenericArgument, ItemTrait, Lifetime, Pat, PathArguments, ReceiverKind, Result, ReturnType,
	Signature, TraitItem, Type, TypeParamBound, ext::IdentExt, parse_quote, parse2, punctuated::Punctuated,
	token::Plus,
};

const METHODS_LIMIT: usize = 256;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Passing {
	Moved,
	Lent,
}

pub(crate) struct Argument {
	pub(crate) name: Ident,
	pub(crate) owned: Type,
	pub(crate) passing: Passing,
}

pub(crate) struct BackChannel {
	pub(crate) name: Ident,
	pub(crate) bounds: Punctuated<TypeParamBound, Plus>,
}

pub(crate) struct Method {
	pub(crate) name: Ident,
	pub(crate) label: String,
	pub(crate) variant: Ident,
	pub(crate) tag: u8,
	pub(crate) signature: Signature,
	pub(crate) back: Option<BackChannel>,
	pub(crate) arguments: Vec<Argument>,
	pub(crate) reply: Type,
}

pub(crate) fn methods(item: &ItemTrait) -> Result<Vec<Method>> {
	if !item.generics.params.is_empty() {
		return Err(Error::new_spanned(&item.generics, "a port trait cannot be generic"));
	}
	if item.items.is_empty() {
		return Err(Error::new_spanned(&item.ident, "a port trait needs at least one method"));
	}
	if item.items.len() > METHODS_LIMIT {
		return Err(Error::new_spanned(&item.ident, "a port trait holds at most 256 methods"));
	}
	item.items.iter().zip(0..=u8::MAX).map(|(member, tag)| method(member, tag)).collect()
}

fn method(member: &TraitItem, tag: u8) -> Result<Method> {
	let TraitItem::Fn(function) = member else {
		return Err(Error::new_spanned(member, "a port trait holds only methods"));
	};
	let signature = &function.sig;
	if !signature.generics.params.is_empty() {
		return Err(Error::new_spanned(&signature.generics, "a port method cannot be generic"));
	}
	let receiver = signature.receiver();
	if !receiver.is_some_and(|receiver| matches!(receiver.kind, ReceiverKind::Reference(_, _, Some(_)))) {
		return Err(Error::new_spanned(&signature.ident, "a port method takes &mut self"));
	}
	if let Some(body) = &function.default {
		return Err(Error::new_spanned(body, "a port method cannot have a default body"));
	}
	let mut back = None;
	let mut arguments = Vec::new();
	for (position, input) in signature.inputs.iter().enumerate().skip(1) {
		let FnArg::Typed(typed) = input else {
			return Err(Error::new_spanned(input, "a port method takes one receiver"));
		};
		let Pat::Ident(pattern) = &*typed.pat else {
			return Err(Error::new_spanned(&typed.pat, "a port argument needs a plain name"));
		};
		match back_bounds(&typed.ty) {
			None => arguments.push(argument(pattern.ident.clone(), &typed.ty)?),
			Some(_) if position != 1 => {
				return Err(Error::new_spanned(
					typed,
					"a port method takes at most one port argument and it comes first",
				));
			}
			Some(bounds) => {
				back = Some(BackChannel {
					name: pattern.ident.clone(),
					bounds,
				})
			}
		}
	}
	let label = signature.ident.unraw().to_string();
	Ok(Method {
		name: signature.ident.clone(),
		variant: Ident::new(&camel(&label), signature.ident.span()),
		label,
		tag,
		signature: signature.clone(),
		back,
		arguments,
		reply: reply(&signature.output)?,
	})
}

fn back_bounds(ty: &Type) -> Option<Punctuated<TypeParamBound, Plus>> {
	let Type::Reference(reference) = ty else {
		return None;
	};
	reference.mutability?;
	match &*reference.elem {
		Type::ImplTrait(port) => Some(port.bounds.clone()),
		_ => None,
	}
}

fn argument(name: Ident, ty: &Type) -> Result<Argument> {
	let lent = match ty {
		Type::Reference(reference) if reference.mutability.is_none() => lent_form(&reference.elem)?,
		_ => None,
	};
	Ok(match lent {
		Some(owned) => Argument {
			name,
			owned,
			passing: Passing::Lent,
		},
		None => Argument {
			name,
			owned: wire_form(ty)?,
			passing: Passing::Moved,
		},
	})
}

fn lent_form(referent: &Type) -> Result<Option<Type>> {
	Ok(match referent {
		Type::Slice(slice) if is_named(&slice.elem, "u8") => None,
		Type::Slice(slice) => {
			let item = wire_form(&slice.elem)?;
			Some(parse_quote!(::std::vec::Vec<#item>))
		}
		referent if is_named(referent, "str") => None,
		referent => Some(wire_form(referent)?),
	})
}

fn is_named(ty: &Type, name: &str) -> bool {
	matches!(ty, Type::Path(path) if path.path.is_ident(name))
}

fn reply(output: &ReturnType) -> Result<Type> {
	let Some(ok) = result_ok(output) else {
		return Err(Error::new_spanned(
			output,
			"a port method must return Result<_, SdkError>, the transport can fail",
		));
	};
	let mut borrowed = false;
	replace_lifetimes(&mut ok.clone(), &mut borrowed)?;
	if borrowed {
		return Err(Error::new_spanned(ok, "a port reply cannot borrow"));
	}
	Ok(ok.clone())
}

fn result_ok(output: &ReturnType) -> Option<&Type> {
	let ReturnType::Type(_, ty) = output else {
		return None;
	};
	let Type::Path(path) = &**ty else {
		return None;
	};
	let segment = path.path.segments.last()?;
	let PathArguments::AngleBracketed(arguments) = &segment.arguments else {
		return None;
	};
	match arguments.args.first()? {
		GenericArgument::Type(ok) if segment.ident == "Result" && arguments.args.len() == 2 => Some(ok),
		_ => None,
	}
}

pub(crate) fn wire_form(ty: &Type) -> Result<Type> {
	let mut ty = ty.clone();
	replace_lifetimes(&mut ty, &mut false)?;
	Ok(ty)
}

pub(crate) fn borrows(ty: &Type) -> Result<bool> {
	let mut borrowed = false;
	replace_lifetimes(&mut ty.clone(), &mut borrowed)?;
	Ok(borrowed)
}

fn replace_lifetimes(ty: &mut Type, borrowed: &mut bool) -> Result<()> {
	match ty {
		Type::Reference(reference) => {
			if reference.mutability.is_some() {
				return Err(Error::new_spanned(
					reference,
					"a port argument cannot be borrowed mutably",
				));
			}
			*borrowed = true;
			reference.lifetime = Some(wire_lifetime());
			replace_lifetimes(&mut reference.elem, borrowed)
		}
		Type::Slice(slice) => replace_lifetimes(&mut slice.elem, borrowed),
		Type::Tuple(tuple) => {
			tuple.elems.iter_mut().try_for_each(|element| replace_lifetimes(element, borrowed))
		}
		Type::Path(path) => {
			let mut arguments = path.path.segments.iter_mut().map(|segment| &mut segment.arguments);
			arguments.try_for_each(|arguments| replace_argument_lifetimes(arguments, borrowed))
		}
		other => Err(Error::new_spanned(other, "unsupported port type")),
	}
}

fn replace_argument_lifetimes(arguments: &mut PathArguments, borrowed: &mut bool) -> Result<()> {
	let arguments = match arguments {
		PathArguments::None => return Ok(()),
		PathArguments::AngleBracketed(arguments) => arguments,
		other => return Err(Error::new_spanned(other, "unsupported port type")),
	};
	for argument in &mut arguments.args {
		match argument {
			GenericArgument::Lifetime(lifetime) => {
				*borrowed = true;
				*lifetime = wire_lifetime();
			}
			GenericArgument::Type(inner) => replace_lifetimes(inner, borrowed)?,
			other => return Err(Error::new_spanned(other, "unsupported port type")),
		}
	}
	Ok(())
}

fn wire_lifetime() -> Lifetime {
	Lifetime::new("'wire", Span::call_site())
}

pub(crate) fn static_form(ty: &Type) -> Result<Type> {
	parse2(wire_to_static(quote!(#ty)))
}

fn wire_to_static(tokens: TokenStream) -> TokenStream {
	let mut after_tick = false;
	tokens.into_iter()
		.map(|token| {
			let is_lifetime = after_tick;
			after_tick = matches!(&token, TokenTree::Punct(punct) if punct.as_char() == '\'');
			match token {
				TokenTree::Ident(ident) if is_lifetime && ident == "wire" => {
					TokenTree::Ident(Ident::new("static", ident.span()))
				}
				TokenTree::Group(group) => {
					TokenTree::Group(Group::new(group.delimiter(), wire_to_static(group.stream())))
				}
				token => token,
			}
		})
		.collect()
}

pub(crate) fn screaming(name: &Ident) -> String {
	let mut screaming = String::new();
	for (position, character) in name.unraw().to_string().chars().enumerate() {
		if character.is_uppercase() && position > 0 {
			screaming.push('_');
		}
		screaming.extend(character.to_uppercase());
	}
	screaming
}

fn camel(label: &str) -> String {
	let mut camel = String::new();
	for part in label.split('_') {
		let mut characters = part.chars();
		camel.extend(characters.next().into_iter().flat_map(char::to_uppercase));
		camel.push_str(characters.as_str());
	}
	camel
}
