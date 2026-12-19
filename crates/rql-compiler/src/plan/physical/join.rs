// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::JoinType,
	error::diagnostic::operation::lookup_right_unsupported,
	operator_with::{JoinWith, LookupWith},
};
use reifydb_rql_expression::Expression;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::plan::{
	logical::tree::QueryTree,
	physical::{Compiler, JoinInnerNode, JoinLeftNode, JoinNaturalNode, LookupNode, PhysicalPlan},
};

impl Compiler {
	#[inline(never)]
	pub(crate) fn compile_join_inner<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		on: Vec<Expression>,
		alias: Option<Fragment>,
		with: JoinWith,
		rql: String,
		input: Box<QueryTree<'bump>>,
		right: Box<QueryTree<'bump>>,
	) -> Result<PhysicalPlan, ValueError> {
		let left = self.compile_tree(rx, *input)?;
		let right = self.compile_tree(rx, *right)?;

		if let (PhysicalPlan::RemoteScan(l), PhysicalPlan::RemoteScan(r)) = (&left, &right)
			&& l.address == r.address
		{
			let mut pushed = l.clone();
			pushed.remote_rql = format!("{} | {}", pushed.remote_rql, rql);
			pushed.variables.extend(r.variables.iter().cloned());
			return Ok(PhysicalPlan::RemoteScan(pushed));
		}

		let alias = alias.map(|a| a.to_owned());
		return Ok(PhysicalPlan::JoinInner(JoinInnerNode {
			left: Box::new(left),
			right: Box::new(right),
			on,
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_join_left<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		on: Vec<Expression>,
		alias: Option<Fragment>,
		with: JoinWith,
		rql: String,
		input: Box<QueryTree<'bump>>,
		right: Box<QueryTree<'bump>>,
	) -> Result<PhysicalPlan, ValueError> {
		let left = self.compile_tree(rx, *input)?;
		let right = self.compile_tree(rx, *right)?;

		if let (PhysicalPlan::RemoteScan(l), PhysicalPlan::RemoteScan(r)) = (&left, &right)
			&& l.address == r.address
		{
			let mut pushed = l.clone();
			pushed.remote_rql = format!("{} | {}", pushed.remote_rql, rql);
			pushed.variables.extend(r.variables.iter().cloned());
			return Ok(PhysicalPlan::RemoteScan(pushed));
		}

		let alias = alias.map(|a| a.to_owned());
		return Ok(PhysicalPlan::JoinLeft(JoinLeftNode {
			left: Box::new(left),
			right: Box::new(right),
			on,
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_join_natural<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		join_type: JoinType,
		fragment: Fragment,
		alias: Option<Fragment>,
		with: JoinWith,
		rql: String,
		input: Box<QueryTree<'bump>>,
		right: Box<QueryTree<'bump>>,
	) -> Result<PhysicalPlan, ValueError> {
		let left = self.compile_tree(rx, *input)?;
		let right = self.compile_tree(rx, *right)?;

		if let (PhysicalPlan::RemoteScan(l), PhysicalPlan::RemoteScan(r)) = (&left, &right)
			&& l.address == r.address
		{
			let mut pushed = l.clone();
			pushed.remote_rql = format!("{} | {}", pushed.remote_rql, rql);
			pushed.variables.extend(r.variables.iter().cloned());
			return Ok(PhysicalPlan::RemoteScan(pushed));
		}

		let alias = alias.map(|a| a.to_owned());
		return Ok(PhysicalPlan::JoinNatural(JoinNaturalNode {
			left: Box::new(left),
			right: Box::new(right),
			join_type,
			fragment: fragment.to_owned(),
			alias,
			with,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_lookup<'bump>(
		&mut self,
		rx: &mut Transaction<'_>,
		join_type: JoinType,
		on: Vec<Expression>,
		alias: Fragment,
		with: LookupWith,
		input: Box<QueryTree<'bump>>,
		right: Box<QueryTree<'bump>>,
	) -> Result<PhysicalPlan, ValueError> {
		let alias = alias.to_owned();
		let left = self.compile_tree(rx, *input)?;
		let right = self.compile_tree(rx, *right)?;
		if let PhysicalPlan::RemoteScan(remote) = &right {
			return_error!(lookup_right_unsupported(alias, &remote.remote_name));
		}

		return Ok(PhysicalPlan::Lookup(LookupNode {
			left: Box::new(left),
			right: Box::new(right),
			on,
			alias,
			join_type,
			with,
		}));
	}
}
