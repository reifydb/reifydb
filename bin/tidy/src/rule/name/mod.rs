// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::Iter;

use proc_macro2::{Ident, LineColumn};
use syn::{
	ConstParam, Expr,
	Expr::{Closure, MethodCall, Range},
	ExprForLoop, ExprMethodCall, Field, File, ImplItemConst, ImplItemFn, ItemConst, ItemEnum, ItemFn,
	ItemForeignMod, ItemImpl, ItemMod, ItemStatic, ItemStruct, ItemTrait, ItemType, ItemUnion, Pat,
	Pat::{Reference, Tuple},
	PatIdent, PatTuple, PatType, ReturnType,
	ReturnType::Default,
	TraitItemConst, TraitItemFn, TraitItemType, Type,
	Type::Path,
	TypeParam, Variant,
	visit::{self, Visit},
};

use crate::rule::{position::Line, syntax::Named};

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

pub(crate) struct Word(String);

pub(crate) struct Words(Vec<Word>);

struct Letter(char);

struct Letters(Vec<Letter>);

pub(crate) struct Name {
	pub(crate) text: String,
	pub(crate) line: Line,
	pub(crate) words: Words,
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

pub(crate) fn split_text(text: &str) -> Words {
	Words::split(text)
}

impl Letter {
	fn is_separator(&self) -> bool {
		!self.0.is_alphanumeric()
	}

	fn is_uppercase(&self) -> bool {
		self.0.is_uppercase()
	}

	fn is_lowercase(&self) -> bool {
		self.0.is_lowercase()
	}

	fn ends_word(&self) -> bool {
		self.0.is_lowercase() || self.0.is_ascii_digit()
	}
}

impl Letters {
	fn is_word_start(&self, index: usize) -> bool {
		self.0[index].is_separator() || self.starts_capital_word(index)
	}

	fn starts_capital_word(&self, index: usize) -> bool {
		let is_continuation = index == 0 || !self.0[index].is_uppercase();
		if is_continuation {
			return false;
		}
		let previous = &self.0[index - 1];
		if previous.ends_word() {
			return true;
		}
		previous.is_uppercase() && self.0.get(index + 1).is_some_and(Letter::is_lowercase)
	}
}

impl Word {
	fn new(text: &str) -> Word {
		Word(text.to_string())
	}

	pub(crate) fn as_str(&self) -> &str {
		&self.0
	}

	fn is_filled(&self) -> bool {
		!self.0.is_empty()
	}
}

impl Words {
	fn split(text: &str) -> Words {
		let letters = Letters(text.chars().map(Letter).collect());
		let mut words = vec![String::new()];
		for (index, letter) in letters.0.iter().enumerate() {
			if letters.is_word_start(index) {
				words.push(String::new());
			}
			if letter.is_separator() {
				continue;
			}
			if let Some(word) = words.last_mut() {
				word.extend(letter.0.to_lowercase());
			}
		}
		let trimmed = words.iter().map(|word| word.trim_end_matches(|letter: char| letter.is_ascii_digit()));
		Words(trimmed.map(Word::new).filter(Word::is_filled).collect())
	}

	pub(crate) fn first(&self) -> Option<&Word> {
		self.0.first()
	}

	pub(crate) fn last(&self) -> Option<&Word> {
		self.0.last()
	}

	pub(crate) fn len(&self) -> usize {
		self.0.len()
	}

	pub(crate) fn iter(&self) -> Iter<'_, Word> {
		self.0.iter()
	}

	pub(crate) fn has_any(&self, banned: &[&str]) -> bool {
		self.0.iter().any(|word| banned.contains(&word.as_str()))
	}
}

impl Shape {
	fn of(written: &Type) -> Shape {
		let Path(written) = written else {
			return Shape::Other;
		};
		let Some(last) = written.path.segments.last() else {
			return Shape::Other;
		};
		if last.ident.is_named(BOOL) {
			return Shape::Bool;
		}
		if last.ident.is_named(OPTION) {
			return Shape::Option;
		}
		Shape::Other
	}

	fn of_return(output: &ReturnType) -> Shape {
		match output {
			ReturnType::Type(_, written) => Shape::of(written),
			Default => Shape::Other,
		}
	}

	fn of_pattern(typed: &PatType) -> Shape {
		match &*typed.pat {
			Pat::Ident(_) => Shape::of(&typed.ty),
			_ => Shape::Other,
		}
	}
}

trait LoopSource {
	fn is_range(&self) -> bool;
	fn has_enumerate(&self) -> bool;
}

impl LoopSource for Expr {
	fn is_range(&self) -> bool {
		match self {
			Range(_) => true,
			Expr::Paren(inner) => inner.expr.is_range(),
			MethodCall(call) => {
				RANGE_ADAPTERS.iter().any(|name| call.method.is_named(name)) && call.receiver.is_range()
			}
			_ => false,
		}
	}

	fn has_enumerate(&self) -> bool {
		match self {
			Expr::Paren(inner) => inner.expr.has_enumerate(),
			MethodCall(call) => call.method == ENUMERATE || call.receiver.has_enumerate(),
			_ => false,
		}
	}
}

fn find_tuple(pattern: &Pat) -> Option<&PatTuple> {
	match pattern {
		Tuple(tuple) => Some(tuple),
		Reference(inner) => find_tuple(&inner.pat),
		Pat::Type(inner) => find_tuple(&inner.pat),
		Pat::Paren(inner) => find_tuple(&inner.pat),
		_ => None,
	}
}

trait Binding {
	fn is_binding(&self) -> bool;
}

impl Binding for Ident {
	fn is_binding(&self) -> bool {
		!self.to_string().starts_with(char::is_uppercase)
	}
}

impl Name {
	pub(crate) fn is_single_word_or_type(&self) -> bool {
		!matches!(self.kind, Kind::Function | Kind::Value) || self.words.len() == 1
	}
}

impl Walk {
	fn is_inherent(&self) -> bool {
		!self.trait_impl
	}

	fn push(&mut self, ident: &Ident, kind: Kind, shape: Shape) {
		let raw = ident.to_string();
		let text = raw.trim_start_matches(RAW_PREFIX);
		let span = ident.span();
		let start = span.start();
		let line = Line::from(start);
		let words = Words::split(text);
		let index = self.indexes.contains(&start);
		let owned = text.to_string();
		let name = Name {
			text: owned,
			line,
			words,
			kind,
			shape,
			index,
		};
		self.names.push(name);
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
			self.mark_closure(argument);
		}
	}

	fn mark_closure(&mut self, argument: &Expr) {
		let Closure(closure) = argument else {
			return;
		};
		for input in &closure.inputs {
			self.mark_enumerate_index(input);
		}
	}
}

impl<'ast> Visit<'ast> for Walk {
	fn visit_pat_ident(&mut self, binding: &'ast PatIdent) {
		if binding.ident.is_binding() {
			self.push(&binding.ident, Kind::Value, self.shape);
		}
		visit::visit_pat_ident(self, binding);
	}

	fn visit_pat_type(&mut self, typed: &'ast PatType) {
		let outer = self.shape;
		let shape = Shape::of_pattern(typed);
		self.shape = shape;
		self.visit_pat(&typed.pat);
		self.shape = outer;
		self.visit_type(&typed.ty);
	}

	fn visit_expr_for_loop(&mut self, each: &'ast ExprForLoop) {
		if each.expr.is_range() {
			self.mark_index(&each.pat);
		}
		if each.expr.has_enumerate() {
			self.mark_enumerate_index(&each.pat);
		}
		visit::visit_expr_for_loop(self, each);
	}

	fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
		if call.receiver.has_enumerate() {
			self.mark_closures(call);
		}
		visit::visit_expr_method_call(self, call);
	}

	fn visit_field(&mut self, field: &'ast Field) {
		let shape = Shape::of(&field.ty);
		if let Some(ident) = &field.ident {
			self.push(ident, Kind::Value, shape);
		}
		visit::visit_field(self, field);
	}

	fn visit_item_const(&mut self, item: &'ast ItemConst) {
		let shape = Shape::of(&item.ty);
		self.push(&item.ident, Kind::Value, shape);
		visit::visit_item_const(self, item);
	}

	fn visit_item_static(&mut self, item: &'ast ItemStatic) {
		let shape = Shape::of(&item.ty);
		self.push(&item.ident, Kind::Value, shape);
		visit::visit_item_static(self, item);
	}

	fn visit_impl_item_const(&mut self, item: &'ast ImplItemConst) {
		let shape = Shape::of(&item.ty);
		self.push(&item.ident, Kind::Value, shape);
		visit::visit_impl_item_const(self, item);
	}

	fn visit_trait_item_const(&mut self, item: &'ast TraitItemConst) {
		let shape = Shape::of(&item.ty);
		self.push(&item.ident, Kind::Value, shape);
		visit::visit_trait_item_const(self, item);
	}

	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		let shape = Shape::of_return(&item.sig.output);
		self.push(&item.sig.ident, Kind::Function, shape);
		visit::visit_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		let shape = Shape::of_return(&item.sig.output);
		self.push(&item.sig.ident, Kind::Function, shape);
		visit::visit_trait_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		let shape = Shape::of_return(&item.sig.output);
		if self.is_inherent() {
			self.push(&item.sig.ident, Kind::Function, shape);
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
