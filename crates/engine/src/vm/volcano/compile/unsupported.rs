// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::error::diagnostic::operation::lookup_outside_deferred_view;
use reifydb_rql::nodes::{
	AppendQueryNode as RqlAppendNode, ApplyNode as RqlApplyNode, ChangesNode as RqlChangesNode,
	LookupNode as RqlLookupNode, WindowNode as RqlWindowNode,
};
use reifydb_value::{error::ValueError, fragment::Fragment};

use super::Mode;
use crate::vm::volcano::{
	append::UnsupportedAppendNode, apply::UnsupportedApplyNode, changes::UnsupportedChangesNode,
	lookup::UnsupportedLookupNode, query::QueryNode, window::UnsupportedWindowNode,
};

pub(crate) fn compile_lookup(node: RqlLookupNode, mode: Mode<'_>) -> Result<Box<dyn QueryNode>, ValueError> {
	let alias = node.alias.unwrap_or(Fragment::None);
	match mode {
		Mode::Run => Err(ValueError(Box::new(lookup_outside_deferred_view(alias)))),
		Mode::Type(_) => Ok(Box::new(UnsupportedLookupNode::new(alias))),
	}
}

pub(crate) fn compile_apply(node: RqlApplyNode) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(UnsupportedApplyNode::new(node.operator)))
}

pub(crate) fn compile_window(node: RqlWindowNode) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(UnsupportedWindowNode::new(node.fragment)))
}

pub(crate) fn compile_changes(node: RqlChangesNode) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(UnsupportedChangesNode::new(node.fragment)))
}

pub(crate) fn compile_append(node: RqlAppendNode) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(UnsupportedAppendNode::new(node.fragment)))
}
