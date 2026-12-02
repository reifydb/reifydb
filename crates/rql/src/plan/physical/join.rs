// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::JoinType,
	error::diagnostic::operation::lookup_right_unsupported,
	expression::Expression,
	operator_with::{JoinWith, LookupWith},
};
use reifydb_rql_frontend::bump::{BumpBox, BumpFragment};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, return_error};

use crate::plan::{
	logical::tree::QueryTree,
	physical::{Compiler, JoinInnerNode, JoinLeftNode, JoinNaturalNode, LookupNode, PhysicalPlan},
};

impl<'bump> Compiler<'bump> {
	#[inline(never)]
	pub(crate) fn compile_join_inner(
		&mut self,
		rx: &mut Transaction<'_>,
		on: Vec<Expression>,
		alias: Option<BumpFragment<'bump>>,
		with: JoinWith,
		rql: String,
		input: BumpBox<'bump, QueryTree<'bump>>,
		right: BumpBox<'bump, QueryTree<'bump>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let left = self.compile_tree(rx, BumpBox::into_inner(input))?;
		let right = self.compile_tree(rx, BumpBox::into_inner(right))?;

		if let (PhysicalPlan::RemoteScan(l), PhysicalPlan::RemoteScan(r)) = (&left, &right)
			&& l.address == r.address
		{
			let mut pushed = l.clone();
			pushed.remote_rql = format!("{} | {}", pushed.remote_rql, rql);
			pushed.variables.extend(r.variables.iter().cloned());
			return Ok(PhysicalPlan::RemoteScan(pushed));
		}

		let alias = alias.map(|a| self.interner.intern_fragment(&a));
		return Ok(PhysicalPlan::JoinInner(JoinInnerNode {
			left: self.bump_box(left),
			right: self.bump_box(right),
			on,
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_join_left(
		&mut self,
		rx: &mut Transaction<'_>,
		on: Vec<Expression>,
		alias: Option<BumpFragment<'bump>>,
		with: JoinWith,
		rql: String,
		input: BumpBox<'bump, QueryTree<'bump>>,
		right: BumpBox<'bump, QueryTree<'bump>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let left = self.compile_tree(rx, BumpBox::into_inner(input))?;
		let right = self.compile_tree(rx, BumpBox::into_inner(right))?;

		if let (PhysicalPlan::RemoteScan(l), PhysicalPlan::RemoteScan(r)) = (&left, &right)
			&& l.address == r.address
		{
			let mut pushed = l.clone();
			pushed.remote_rql = format!("{} | {}", pushed.remote_rql, rql);
			pushed.variables.extend(r.variables.iter().cloned());
			return Ok(PhysicalPlan::RemoteScan(pushed));
		}

		let alias = alias.map(|a| self.interner.intern_fragment(&a));
		return Ok(PhysicalPlan::JoinLeft(JoinLeftNode {
			left: self.bump_box(left),
			right: self.bump_box(right),
			on,
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_join_natural(
		&mut self,
		rx: &mut Transaction<'_>,
		join_type: JoinType,
		fragment: BumpFragment<'bump>,
		alias: Option<BumpFragment<'bump>>,
		with: JoinWith,
		rql: String,
		input: BumpBox<'bump, QueryTree<'bump>>,
		right: BumpBox<'bump, QueryTree<'bump>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let left = self.compile_tree(rx, BumpBox::into_inner(input))?;
		let right = self.compile_tree(rx, BumpBox::into_inner(right))?;

		if let (PhysicalPlan::RemoteScan(l), PhysicalPlan::RemoteScan(r)) = (&left, &right)
			&& l.address == r.address
		{
			let mut pushed = l.clone();
			pushed.remote_rql = format!("{} | {}", pushed.remote_rql, rql);
			pushed.variables.extend(r.variables.iter().cloned());
			return Ok(PhysicalPlan::RemoteScan(pushed));
		}

		let alias = alias.map(|a| self.interner.intern_fragment(&a));
		return Ok(PhysicalPlan::JoinNatural(JoinNaturalNode {
			left: self.bump_box(left),
			right: self.bump_box(right),
			join_type,
			fragment: self.interner.intern_fragment(&fragment),
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_lookup(
		&mut self,
		rx: &mut Transaction<'_>,
		join_type: JoinType,
		on: Vec<Expression>,
		alias: BumpFragment<'bump>,
		with: LookupWith,
		input: BumpBox<'bump, QueryTree<'bump>>,
		right: BumpBox<'bump, QueryTree<'bump>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let alias = self.interner.intern_fragment(&alias);
		let left = self.compile_tree(rx, BumpBox::into_inner(input))?;
		let right = self.compile_tree(rx, BumpBox::into_inner(right))?;
		if let PhysicalPlan::RemoteScan(remote) = &right {
			return_error!(lookup_right_unsupported(alias, &remote.remote_name));
		}

		return Ok(PhysicalPlan::Lookup(LookupNode {
			left: self.bump_box(left),
			right: self.bump_box(right),
			on,
			alias,
			join_type,
			with,
		}));
	}
}
