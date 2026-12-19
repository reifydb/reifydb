// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::reference::VariableExpression,
	interface::resolved::{object::ResolvedObject, view::ResolvedView},
	internal_err,
};
use reifydb_rql_frontend::bump::{BumpBox, BumpFragment};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	nodes,
	nodes::{
		DictionaryScanNode, IndexScanNode, QueueScanNode, ReturningScanNode, RingBufferScanNode,
		SeriesScanNode, TableScanNode, TableVirtualScanNode, VariableNode, ViewScanNode,
	},
	plan::{
		logical,
		logical::{ScanPolicy, tree::QueryTree},
		physical::{AppendPhysicalNode, Compiler, PhysicalPlan, ReturningNode},
	},
};

fn require_policy(policy: ScanPolicy, source: &ResolvedObject) -> Result<(), ValueError> {
	match policy {
		ScanPolicy::Applied | ScanPolicy::Privileged => Ok(()),
		ScanPolicy::Pending => internal_err!(
			"scan of {} reached physical compile without a policy walk",
			source.fully_qualified_name().unwrap_or_else(|| source.name().to_string())
		),
	}
}

impl<'bump> Compiler<'bump> {
	#[inline(never)]
	pub(crate) fn compile_source_scan(
		&mut self,
		scan: logical::ObjectScanNode,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		require_policy(scan.policy, &scan.source)?;
		match &scan.source {
			ResolvedObject::Table(resolved_table) => {
				if let Some(index) = &scan.index {
					return Ok(PhysicalPlan::IndexScan(IndexScanNode {
						source: resolved_table.clone(),
						index_name: index.identifier().text().to_string(),
					}));
				} else {
					return Ok(PhysicalPlan::TableScan(TableScanNode {
						source: resolved_table.clone(),
						partition: None,
					}));
				}
			}
			ResolvedObject::View(resolved_view) => {
				if scan.index.is_some() {
					unimplemented!("views do not support indexes yet");
				}
				return Ok(PhysicalPlan::ViewScan(ViewScanNode {
					source: resolved_view.clone(),
					partition: None,
				}));
			}
			ResolvedObject::DeferredView(resolved_view) => {
				if scan.index.is_some() {
					unimplemented!("views do not support indexes yet");
				}
				let view = ResolvedView::new(
					resolved_view.identifier().clone(),
					resolved_view.namespace().clone(),
					resolved_view.def().clone(),
				);
				return Ok(PhysicalPlan::ViewScan(ViewScanNode {
					source: view,
					partition: None,
				}));
			}
			ResolvedObject::TransactionalView(resolved_view) => {
				if scan.index.is_some() {
					unimplemented!("views do not support indexes yet");
				}
				let view = ResolvedView::new(
					resolved_view.identifier().clone(),
					resolved_view.namespace().clone(),
					resolved_view.def().clone(),
				);
				return Ok(PhysicalPlan::ViewScan(ViewScanNode {
					source: view,
					partition: None,
				}));
			}

			ResolvedObject::TableVirtual(resolved_virtual) => {
				if scan.index.is_some() {
					unimplemented!("virtual tables do not support indexes yet");
				}
				return Ok(PhysicalPlan::TableVirtualScan(TableVirtualScanNode {
					source: resolved_virtual.clone(),
					pushdown_context: None,
				}));
			}
			ResolvedObject::RingBuffer(resolved_ringbuffer) => {
				if scan.index.is_some() {
					unimplemented!("ring buffers do not support indexes yet");
				}
				return Ok(PhysicalPlan::RingBufferScan(RingBufferScanNode {
					source: resolved_ringbuffer.clone(),
					partition: None,
				}));
			}

			ResolvedObject::Dictionary(resolved_dictionary) => {
				if scan.index.is_some() {
					unimplemented!("dictionaries do not support indexes");
				}
				return Ok(PhysicalPlan::DictionaryScan(DictionaryScanNode {
					source: resolved_dictionary.clone(),
				}));
			}
			ResolvedObject::Series(resolved_series) => {
				if scan.index.is_some() {
					unimplemented!("series do not support indexes");
				}
				return Ok(PhysicalPlan::SeriesScan(SeriesScanNode {
					source: resolved_series.clone(),
					key_range_start: None,
					key_range_end: None,
					variant_tag: None,
					partition: None,
					column_bounds: Vec::new(),
				}));
			}
			ResolvedObject::Queue(resolved_queue) => {
				if scan.index.is_some() {
					unimplemented!("queues do not support indexes");
				}
				return Ok(PhysicalPlan::QueueScan(QueueScanNode {
					source: resolved_queue.clone(),
				}));
			}
		}
	}

	#[inline(never)]
	pub(crate) fn compile_remote_scan(
		&mut self,
		scan: logical::RemoteScanNode,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::RemoteScan(nodes::RemoteScanNode {
			address: scan.address,
			token: scan.token,
			remote_rql: format!("FROM {}::{}", scan.local_namespace, scan.remote_name),
			local_namespace: scan.local_namespace,
			remote_name: scan.remote_name,
			variables: Vec::new(),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_returning_scan(
		&mut self,
		image: logical::returning::ReturningScanNode,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		require_policy(image.policy, &image.source)?;
		Ok(PhysicalPlan::ReturningScan(ReturningScanNode {
			source: image.source,
			half: image.half,
		}))
	}

	pub(crate) fn compile_returning(
		&mut self,
		rx: &mut Transaction<'_>,
		post: BumpBox<'bump, QueryTree<'bump>>,
		pre: Option<BumpBox<'bump, QueryTree<'bump>>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let post = self.compile_tree(rx, BumpBox::into_inner(post))?;
		let pre = pre.map(|pre| self.compile_tree(rx, BumpBox::into_inner(pre))).transpose()?;
		Ok(PhysicalPlan::Returning(ReturningNode {
			post: self.bump_box(post),
			pre: pre.map(|pre| self.bump_box(pre)),
		}))
	}

	pub(crate) fn compile_variable_source(
		&mut self,
		source: logical::VariableSourceNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let variable_expr = VariableExpression {
			fragment: self.interner.intern_fragment(&source.name),
		};

		return Ok(PhysicalPlan::Variable(VariableNode {
			variable_expr,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_scalar(
		&mut self,
		scalar: logical::ScalarNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		Ok(PhysicalPlan::Scalar(match scalar {
			logical::ScalarNode::Expression(expression) => nodes::ScalarNode::Expression(expression),
			logical::ScalarNode::Variable(source) => nodes::ScalarNode::Variable(VariableNode {
				variable_expr: VariableExpression {
					fragment: self.interner.intern_fragment(&source.name),
				},
			}),
		}))
	}

	#[inline(never)]
	pub(crate) fn compile_append_query(
		&mut self,
		rx: &mut Transaction<'_>,
		fragment: BumpFragment<'bump>,
		input: BumpBox<'bump, QueryTree<'bump>>,
		right: BumpBox<'bump, QueryTree<'bump>>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let left = self.compile_tree(rx, BumpBox::into_inner(input))?;
		let right = self.compile_tree(rx, BumpBox::into_inner(right))?;
		return Ok(PhysicalPlan::Append(AppendPhysicalNode::Query {
			fragment: self.interner.intern_fragment(&fragment),
			left: self.bump_box(left),
			right: self.bump_box(right),
		}));
	}
}
