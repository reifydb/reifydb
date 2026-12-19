// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::collections::Vec as BumpVec;
use reifydb_core::interface::resolved::object::ResolvedObject;
use reifydb_rql_plan::nodes::ImageHalf;

use crate::plan::logical::{LogicalPlan, ScanPolicy};

#[derive(Debug)]
pub struct ReturningScanNode {
	pub source: ResolvedObject,
	pub half: ImageHalf,
	pub policy: ScanPolicy,
}

#[derive(Debug)]
pub struct ReturningNode<'bump> {
	pub post: BumpVec<'bump, LogicalPlan<'bump>>,
	pub pre: Option<BumpVec<'bump, LogicalPlan<'bump>>>,
}
