// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::resolved::object::ResolvedObject;

use crate::{
	logical::{LogicalPlan, ScanPolicy},
	nodes::ImageHalf,
};

#[derive(Debug)]
pub struct ReturningScanNode {
	pub source: ResolvedObject,
	pub half: ImageHalf,
	pub policy: ScanPolicy,
}

#[derive(Debug)]
pub struct ReturningNode {
	pub post: Vec<LogicalPlan>,
	pub pre: Option<Vec<LogicalPlan>>,
}
