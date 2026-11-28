// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Ident, LineColumn};
use syn::{
	ConstParam, Expr, ExprForLoop, ExprMethodCall, Field, File, ImplItemConst, ImplItemFn, ItemConst, ItemEnum,
	ItemFn, ItemForeignMod, ItemImpl, ItemMod, ItemStatic, ItemStruct, ItemTrait, ItemType, ItemUnion, Pat,
	PatIdent, PatTuple, PatType, ReturnType, TraitItemConst, TraitItemFn, TraitItemType, Type, TypeParam, Variant,
	visit::{self, Visit},
};

const RAW_PREFIX: &str = "r#";
const BOOL: &str = "bool";
const OPTION: &str = "Option";
const ENUMERATE: &str = "enumerate";
const RANGE_ADAPTERS: [&str; 2] = ["rev", "step_by"];

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Kind {
	Function,
	Generic,
	Module,
	Value,
	Other,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Shape {
	Bool,
	Option,
	Other,
	Unwritten,
}

pub(crate) struct Name {
	pub(crate) text: String,
	pub(crate) line: usize,
	pub(crate) words: Vec<String>,
	pub(crate) kind: Kind,
	pub(crate) shape: Shape,
	pub(crate) index: bool,
}

struct Walk {
	names: Vec<Name>,
	indexes: Vec<LineColumn>,
	shape: Shape,
	trait_impl: bool,
}

pub(crate) fn collect(tree: &File) -> Vec<Name> {
	let mut walk = Walk {
		names: Vec::new(),
		indexes: Vec::new(),
		shape: Shape::Unwritten,
		trait_impl: false,
	};
	walk.visit_file(tree);
	walk.names
}

pub(crate) fn split_text(text: &str) -> Vec<String> {
	text.split(is_separator).flat_map(split_words).collect()
}

fn is_separator(letter: char) -> bool {
	!letter.is_alphanumeric()
}

fn is_word_start(letters: &[char], index: usize) -> bool {
	letters[index] == '_' || split_words_starts(letters, index)
}

fn is_filled(word: &str) -> bool {
	!word.is_empty()
}

fn ends_word(previous: char) -> bool {
	previous.is_lowercase() || previous.is_ascii_digit()
}

fn is_ident(ident: &Ident, name: &str) -> bool {
	ident == name
}

fn split_words(text: &str) -> Vec<String> {
	let letters: Vec<char> = text.chars().collect();
	let mut words = vec![String::new()];
	for (index, letter) in letters.iter().enumerate() {
		if is_word_start(&letters, index) {
			words.push(String::new());
		}
		let is_underscore = *letter == '_';
		if is_underscore {
			continue;
		}
		if let Some(word) = words.last_mut() {
			word.extend(letter.to_lowercase());
		}
	}
	let trimmed = words.iter().map(|word| word.trim_end_matches(|letter: char| letter.is_ascii_digit()));
	trimmed.filter(|word| is_filled(word)).map(str::to_string).collect()
}

fn split_words_starts(letters: &[char], index: usize) -> bool {
	let is_continuation = index == 0 || !letters[index].is_uppercase();
	if is_continuation {
		return false;
	}
	let previous = letters[index - 1];
	if ends_word(previous) {
		return true;
	}
	previous.is_uppercase() && letters.get(index + 1).copied().is_some_and(char::is_lowercase)
}

fn shape_of(written: &Type) -> Shape {
	let Type::Path(written) = written else {
		return Shape::Other;
	};
	let Some(last) = written.path.segments.last() else {
		return Shape::Other;
	};
	if is_ident(&last.ident, BOOL) {
		return Shape::Bool;
	}
	if is_ident(&last.ident, OPTION) {
		return Shape::Option;
	}
	Shape::Other
}

fn shape_of_return(output: &ReturnType) -> Shape {
	match output {
		ReturnType::Type(_, written) => shape_of(written),
		ReturnType::Default => Shape::Other,
	}
}

fn is_range(source: &Expr) -> bool {
	match source {
		Expr::Range(_) => true,
		Expr::Paren(inner) => is_range(&inner.expr),
		Expr::MethodCall(call) => {
			RANGE_ADAPTERS.iter().any(|name| is_ident(&call.method, name)) && is_range(&call.receiver)
		}
		_ => false,
	}
}

fn has_enumerate(source: &Expr) -> bool {
	match source {
		Expr::Paren(inner) => has_enumerate(&inner.expr),
		Expr::MethodCall(call) => call.method == ENUMERATE || has_enumerate(&call.receiver),
		_ => false,
	}
}

fn find_tuple(pattern: &Pat) -> Option<&PatTuple> {
	match pattern {
		Pat::Tuple(tuple) => Some(tuple),
		Pat::Reference(inner) => find_tuple(&inner.pat),
		Pat::Type(inner) => find_tuple(&inner.pat),
		Pat::Paren(inner) => find_tuple(&inner.pat),
		_ => None,
	}
}

fn is_binding(ident: &Ident) -> bool {
	!ident.to_string().starts_with(char::is_uppercase)
}

impl Walk {
	fn push(&mut self, ident: &Ident, kind: Kind, shape: Shape) {
		let raw = ident.to_string();
		let text = raw.trim_start_matches(RAW_PREFIX);
		let start = ident.span().start();
		self.names.push(Name {
			text: text.to_string(),
			line: start.line,
			words: split_words(text),
			kind,
			shape,
			index: self.indexes.contains(&start),
		});
	}

	fn mark_index(&mut self, pattern: &Pat) {
		let Pat::Ident(binding) = pattern else {
			return;
		};
		self.indexes.push(binding.ident.span().start());
	}

	fn mark_enumerate_index(&mut self, pattern: &Pat) {
		let Some(tuple) = find_tuple(pattern) else {
			return;
		};
		if let Some(first) = tuple.elems.first() {
			self.mark_index(first);
		}
	}

	fn mark_closures(&mut self, call: &ExprMethodCall) {
		for argument in &call.args {
			let Expr::Closure(closure) = argument else {
				continue;
			};
			for input in &closure.inputs {
				self.mark_enumerate_index(input);
			}
		}
	}
}

impl<'ast> Visit<'ast> for Walk {
	fn visit_pat_ident(&mut self, binding: &'ast PatIdent) {
		if is_binding(&binding.ident) {
			self.push(&binding.ident, Kind::Value, self.shape);
		}
		visit::visit_pat_ident(self, binding);
	}

	fn visit_pat_type(&mut self, typed: &'ast PatType) {
		let outer = self.shape;
		self.shape = match &*typed.pat {
			Pat::Ident(_) => shape_of(&typed.ty),
			_ => Shape::Other,
		};
		self.visit_pat(&typed.pat);
		self.shape = outer;
		self.visit_type(&typed.ty);
	}

	fn visit_expr_for_loop(&mut self, each: &'ast ExprForLoop) {
		if is_range(&each.expr) {
			self.mark_index(&each.pat);
		}
		if has_enumerate(&each.expr) {
			self.mark_enumerate_index(&each.pat);
		}
		visit::visit_expr_for_loop(self, each);
	}

	fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
		if has_enumerate(&call.receiver) {
			self.mark_closures(call);
		}
		visit::visit_expr_method_call(self, call);
	}

	fn visit_field(&mut self, field: &'ast Field) {
		if let Some(ident) = &field.ident {
			self.push(ident, Kind::Value, shape_of(&field.ty));
		}
		visit::visit_field(self, field);
	}

	fn visit_item_const(&mut self, item: &'ast ItemConst) {
		self.push(&item.ident, Kind::Value, shape_of(&item.ty));
		visit::visit_item_const(self, item);
	}

	fn visit_item_static(&mut self, item: &'ast ItemStatic) {
		self.push(&item.ident, Kind::Value, shape_of(&item.ty));
		visit::visit_item_static(self, item);
	}

	fn visit_impl_item_const(&mut self, item: &'ast ImplItemConst) {
		self.push(&item.ident, Kind::Value, shape_of(&item.ty));
		visit::visit_impl_item_const(self, item);
	}

	fn visit_trait_item_const(&mut self, item: &'ast TraitItemConst) {
		self.push(&item.ident, Kind::Value, shape_of(&item.ty));
		visit::visit_trait_item_const(self, item);
	}

	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		self.push(&item.sig.ident, Kind::Function, shape_of_return(&item.sig.output));
		visit::visit_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		self.push(&item.sig.ident, Kind::Function, shape_of_return(&item.sig.output));
		visit::visit_trait_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		let is_inherent = !self.trait_impl;
		if is_inherent {
			self.push(&item.sig.ident, Kind::Function, shape_of_return(&item.sig.output));
		}
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
		let outer = self.trait_impl;
		self.trait_impl = item.trait_.is_some();
		visit::visit_item_impl(self, item);
		self.trait_impl = outer;
	}

	fn visit_item_foreign_mod(&mut self, _: &'ast ItemForeignMod) {}

	fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
		self.push(&item.ident, Kind::Other, Shape::Other);
		visit::visit_item_struct(self, item);
	}

	fn visit_item_enum(&mut self, item: &'ast ItemEnum) {
		self.push(&item.ident, Kind::Other, Shape::Other);
		visit::visit_item_enum(self, item);
	}

	fn visit_item_union(&mut self, item: &'ast ItemUnion) {
		self.push(&item.ident, Kind::Other, Shape::Other);
		visit::visit_item_union(self, item);
	}

	fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
		self.push(&item.ident, Kind::Other, Shape::Other);
		visit::visit_item_trait(self, item);
	}

	fn visit_item_type(&mut self, item: &'ast ItemType) {
		self.push(&item.ident, Kind::Other, Shape::Other);
		visit::visit_item_type(self, item);
	}

	fn visit_trait_item_type(&mut self, item: &'ast TraitItemType) {
		self.push(&item.ident, Kind::Other, Shape::Other);
		visit::visit_trait_item_type(self, item);
	}

	fn visit_item_mod(&mut self, item: &'ast ItemMod) {
		self.push(&item.ident, Kind::Module, Shape::Other);
		visit::visit_item_mod(self, item);
	}

	fn visit_variant(&mut self, variant: &'ast Variant) {
		self.push(&variant.ident, Kind::Other, Shape::Other);
		visit::visit_variant(self, variant);
	}

	fn visit_type_param(&mut self, parameter: &'ast TypeParam) {
		self.push(&parameter.ident, Kind::Generic, Shape::Other);
		visit::visit_type_param(self, parameter);
	}

	fn visit_const_param(&mut self, parameter: &'ast ConstParam) {
		self.push(&parameter.ident, Kind::Generic, Shape::Other);
		visit::visit_const_param(self, parameter);
	}
}

#[cfg(test)]
mod tests;
