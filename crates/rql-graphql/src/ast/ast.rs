// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

#[derive(Debug)]
pub struct AstOperation {
	pub token: Fragment,
	pub name: Option<Fragment>,
	pub selections: Vec<AstSelection>,
}

#[derive(Debug)]
pub enum AstSelection {
	Field(Box<AstField>),
}

#[derive(Debug)]
pub struct AstField {
	pub token: Fragment,
	pub alias: Option<Fragment>,
	pub name: Fragment,
	pub arguments: Option<Vec<AstArgument>>,
	pub selections: Option<Vec<AstSelection>>,
}

#[derive(Debug)]
pub struct AstArgument {
	pub token: Fragment,
	pub name: Fragment,
	pub value: AstValue,
}

#[derive(Debug)]
pub enum AstValue {
	Variable(Fragment),
	Int(Fragment),
	Float(Fragment),
	String(Fragment),
	Bool(Fragment),
	Enum(Fragment),
	List(Vec<AstValue>),
	Object(Vec<AstObjectField>),
	Null(Fragment),
}

#[derive(Debug)]
pub struct AstObjectField {
	pub token: Fragment,
	pub name: Fragment,
	pub value: AstValue,
}
