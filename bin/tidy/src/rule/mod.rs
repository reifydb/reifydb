// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod c1;
mod c3;
mod comment;
mod d2;
mod d3;
mod d4;
mod e4;
mod f1;
mod f10;
mod f11;
mod f2;
mod f3;
mod f4;
mod f5;
mod f6;
mod f7;
mod f9;
mod g1;
mod g4;
mod i4;
mod m1;
mod m2;
mod m3;
mod m4;
mod n1;
mod n2;
mod n4;
mod n5;
mod n6;
mod n7;
mod name;
mod p1;
mod p2;
mod position;
mod syntax;
mod t2;
mod t3;
mod v1;
mod v2;
mod v3;

use std::path::{Component, Path};

use syn::{
	Abi, Block, Error, File, ForeignItemFn, ImplItemFn, ItemFn, ItemForeignMod, ItemImpl, Signature, TraitItemFn,
	parse_file,
	visit::{self, Visit},
};

use crate::rule::{
	comment::{Scan, Text},
	name::Name,
	position::Line,
	syntax::Convention,
};

const RULES: [(&str, Rule); 7] = [
	("F2", f2::breaches),
	("F3", f3::breaches),
	("F4", f4::breaches),
	("F5", f5::breaches),
	("F7", f7::breaches),
	("G4", g4::breaches),
	("F10", f10::breaches),
];

const FILE_RULES: [(&str, FileRule); 30] = [
	("M1", m1::breaches),
	("M2", m2::breaches),
	("M3", m3::breaches),
	("M4", m4::breaches),
	("G1", g1::breaches),
	("D2", d2::breaches),
	("D3", d3::breaches),
	("C1", c1::breaches),
	("C3", c3::breaches),
	("T2", t2::breaches),
	("T3", t3::breaches),
	("V3", v3::breaches),
	("D4", d4::breaches),
	("E4", e4::breaches),
	("V1", v1::breaches),
	("F6", f6::breaches),
	("N1", n1::breaches),
	("N2", n2::breaches),
	("N4", n4::breaches),
	("N5", n5::breaches),
	("N6", n6::breaches),
	("N7", n7::breaches),
	("V2", v2::breaches),
	("P1", p1::breaches),
	("P2", p2::breaches),
	("F9", f9::breaches),
	("F1", f1::breaches),
	("F11", f11::breaches),
	("I4", i4::breaches),
	("G4", g4::alias_breaches),
];

const FINISHED: [&str; 11] = ["M1", "M2", "M3", "M4", "T2", "T3", "P1", "P2", "V2", "V3", "I4"];

pub(crate) struct Function<'ast> {
	signature: &'ast Signature,
	abi: Option<&'ast Abi>,
	body: Option<&'ast Block>,
	signature_owner: SignatureOwner,
}

pub(crate) struct SourceFile<'file> {
	path: &'file Path,
	text: &'file str,
	tree: &'file File,
	scan: &'file Scan,
	names: &'file [Name],
}

pub(crate) struct Breach {
	pub(crate) rule: &'static str,
	pub(crate) line: Line,
	pub(crate) function: Option<String>,
}

type Rule = fn(&Function) -> Vec<Line>;

type FileRule = fn(&SourceFile) -> Vec<Line>;

pub(crate) fn check(path: &Path, text: &str) -> Result<Vec<Breach>, Error> {
	let tree = parse_file(text)?;
	let scan = comment::scan(text)?;
	let names = name::collect(&tree);
	let mut checker = Checker {
		breaches: Vec::new(),
		signature_owner: SignatureOwner::Function,
		foreign_abi: None,
	};
	checker.visit_file(&tree);
	let mut breaches = checker.breaches;
	let file = SourceFile {
		path,
		text,
		tree: &tree,
		scan: &scan,
		names: &names,
	};
	for (rule, breaches_of) in FILE_RULES {
		breaches.extend(breaches_of(&file).into_iter().map(|line| Breach {
			rule,
			line,
			function: None,
		}));
	}
	Ok(breaches)
}

trait TestDirectory {
	fn is_test_directory(self) -> bool;
}

impl TestDirectory for Component<'_> {
	fn is_test_directory(self) -> bool {
		let name = self.as_os_str();
		name == "tests" || name == "benches"
	}
}

impl Breach {
	pub(crate) fn is_finished(&self) -> bool {
		FINISHED.contains(&self.rule)
	}
}

impl Function<'_> {
	fn line(&self) -> Line {
		Line::from(self.signature.ident.span().start())
	}

	fn has_fixed_signature(&self) -> bool {
		if self.signature_owner.is_trait() {
			return true;
		}
		self.abi.is_some_and(Convention::is_c)
	}
}

impl SourceFile<'_> {
	fn is_test_file(&self) -> bool {
		if self.path.ends_with("tests.rs") {
			return true;
		}
		self.path.components().any(TestDirectory::is_test_directory)
	}

	fn is_source_file(&self) -> bool {
		!self.is_test_file()
	}

	fn has_path_part(&self, part: &str) -> bool {
		self.path.to_string_lossy().contains(part)
	}

	fn has_any_path_part(&self, parts: &[&str]) -> bool {
		parts.iter().any(|part| self.has_path_part(part))
	}

	fn name_lines_where(&self, asks: fn(&Name) -> bool) -> Vec<Line> {
		self.names.iter().filter(|name| asks(name)).map(|name| name.line).collect()
	}

	fn name_lines(&self, banned: &[&str]) -> Vec<Line> {
		let names = self.names.iter().filter(|name| name.words.has_any(banned));
		names.map(|name| name.line).collect()
	}

	fn text_lines(&self, banned: &[&str]) -> Vec<Line> {
		let strings = self.scan.strings.iter().map(|string| (string.line, string.text.as_str()));
		let comments = self.scan.comments.iter().map(|comment| (comment.line, comment.text.as_str()));
		let texts = strings.chain(comments).filter(|(_, text)| name::split_text(text).has_any(banned));
		texts.map(|(line, _)| line).collect()
	}

	fn text_lines_where(&self, banned: &[&str], judges: fn(&Text) -> bool) -> Vec<Line> {
		let judged = self.scan.strings.iter().filter(|string| judges(string));
		let strings = judged.map(|string| (string.line, string.text.as_str()));
		let comments = self.scan.comments.iter().map(|comment| (comment.line, comment.text.as_str()));
		let texts = strings.chain(comments).filter(|(_, text)| name::split_text(text).has_any(banned));
		texts.map(|(line, _)| line).collect()
	}
}

#[derive(Clone, Copy, PartialEq)]
enum SignatureOwner {
	Function,
	Trait,
}

impl SignatureOwner {
	fn is_function(self) -> bool {
		self == SignatureOwner::Function
	}

	fn is_trait(self) -> bool {
		self == SignatureOwner::Trait
	}
}

struct Checker<'ast> {
	breaches: Vec<Breach>,
	signature_owner: SignatureOwner,
	foreign_abi: Option<&'ast Abi>,
}

impl<'ast> Visit<'ast> for Checker<'ast> {
	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		let abi = item.sig.abi.as_ref();
		let body: Option<&Block> = Some(&item.block);
		let function = Function {
			signature: &item.sig,
			abi,
			body,
			signature_owner: SignatureOwner::Function,
		};
		self.check_function(function);
		visit::visit_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		let abi = item.sig.abi.as_ref();
		let body = item.default.as_ref();
		let function = Function {
			signature: &item.sig,
			abi,
			body,
			signature_owner: SignatureOwner::Function,
		};
		self.check_function(function);
		visit::visit_trait_item_fn(self, item);
	}

	fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
		let outer = self.signature_owner;
		self.signature_owner = match item.trait_ {
			Some(_) => SignatureOwner::Trait,
			None => SignatureOwner::Function,
		};
		visit::visit_item_impl(self, item);
		self.signature_owner = outer;
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		let abi = item.sig.abi.as_ref();
		let body = Some(&item.block);
		let function = Function {
			signature: &item.sig,
			abi,
			body,
			signature_owner: self.signature_owner,
		};
		self.check_function(function);
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_item_foreign_mod(&mut self, item: &'ast ItemForeignMod) {
		let outer = self.foreign_abi;
		self.foreign_abi = Some(&item.abi);
		visit::visit_item_foreign_mod(self, item);
		self.foreign_abi = outer;
	}

	fn visit_foreign_item_fn(&mut self, item: &'ast ForeignItemFn) {
		let function = Function {
			signature: &item.sig,
			abi: self.foreign_abi,
			body: None,
			signature_owner: SignatureOwner::Function,
		};
		self.check_function(function);
		visit::visit_foreign_item_fn(self, item);
	}
}

impl<'ast> Checker<'ast> {
	fn check_function(&mut self, function: Function<'ast>) {
		for (rule, breaches_of) in RULES {
			for line in breaches_of(&function) {
				self.breaches.push(Breach {
					rule,
					line,
					function: Some(function.signature.ident.to_string()),
				});
			}
		}
	}
}

#[cfg(test)]
mod tests;
