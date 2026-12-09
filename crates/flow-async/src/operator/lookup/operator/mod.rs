// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::HashMap, sync::Arc};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use reifydb_codec::row::{bytes::EncodedBytes, shape::RowShape};
use reifydb_core::{
	commit::tracker::TrackerLease,
	common::JoinType,
	expression::Expression,
	flow::operator::LookupObject,
	interface::{
		catalog::{column::Column, flow::OperatorId, storage::StorageId},
		change::{Change, ChangeOrigin, Diff},
		flow::OperatorCapability,
	},
	value::batch::select::filter,
};
use reifydb_evaluate::tree::ResolvedExpr;
use reifydb_flow::{
	context::FlowContext,
	operator::source::{decode_dictionary_columns_except, schema_sumtypes},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	value::{
		datetime::DateTime, dictionary::DictionaryId, duration::Duration, partition::Partition,
		row_number::RowNumber, sumtype::SumTypeId, system_columns::SystemColumn,
	},
};

use super::{
	cache::LookupCache,
	forget::LookupForget,
	partition::{DictionaryMemo, PartitionLookup, RowKey},
};
use crate::{
	operator::{
		drops::DropCounter,
		host::HostContext,
		join::{
			column::{JoinedColumnsBuilder, JoinedColumnsCache, SequenceColumn},
			kept::dictionary_columns,
			state::JoinSide,
			store::Store,
		},
		state::seal::check::{SEALED_INSERTS, SEALED_REMOVES, SEALED_UPDATES, first_admitted_once, kept_from},
	},
	transaction::LookupAt,
};

mod apply;
mod emit;
mod host;
mod read;

const CAPABILITIES: &[OperatorCapability] = OperatorCapability::STANDARD;

const RE_EMIT_PAGE: usize = 1024;

fn key_partition(
	host: &mut dyn HostContext,
	partitions: &PartitionLookup,
	reads: &mut ChangeReads,
	key: &RowKey,
) -> Result<Option<Partition>, ValueError> {
	match key {
		RowKey::Missing | RowKey::Unmatched => Ok(None),
		RowKey::Found(partition) => Ok(Some(*partition)),
		RowKey::Values(values) => partitions.partition(host, &mut reads.dictionary, values),
	}
}

pub struct LookupConfig {
	pub operator: OperatorId,
	pub left_node: OperatorId,
	pub right_node: Option<OperatorId>,
	pub right_kept: Vec<(String, DictionaryId)>,
	pub emit_after: Option<Duration>,
	pub exact: bool,
	pub join_type: JoinType,
	pub right: LookupObject,
	pub deferred: bool,
	pub storage: StorageId,
	pub columns: Vec<Column>,
	pub partition_by: Vec<String>,
	pub shape: RowShape,
	pub left: Vec<Expression>,
	pub left_schema: SchemaRef,
	pub right_schema: SchemaRef,
	pub alias: Option<String>,
	pub left_drop: Option<Duration>,
	pub left_forget: Option<Duration>,
	pub routines: Routines,
	pub runtime_context: RuntimeContext,
	pub ctx: Arc<FlowContext>,
	pub writes: TrackerLease,
	pub cache_entries: usize,
}

pub struct LookupOperator {
	config: LookupConfig,
	cache: RefCell<LookupCache>,
	lowered_left: Vec<ResolvedExpr>,
	forget: LookupForget,
	columns: JoinedColumnsCache,
	output_sumtypes: HashMap<String, SumTypeId>,
	left_kept: Vec<(String, DictionaryId)>,
	left_store: Store,
	left_system: Vec<SystemColumn>,
	waiting: HashMap<Partition, DateTime>,
	sealed_inserts: DropCounter,
	sealed_updates: DropCounter,
	sealed_removes: DropCounter,
}

#[derive(Default)]
pub(crate) struct ChangeReads {
	version: Option<LookupAt>,
	dictionary: DictionaryMemo,
	rows: HashMap<(Partition, LookupAt), Option<(RowNumber, EncodedBytes)>>,
}

pub(crate) struct Resolved {
	right: Option<(RowNumber, EncodedBytes)>,
	key: Option<Partition>,
}

#[derive(Clone, Copy)]
enum Published {
	Matched {
		left_idx: usize,
		output_id: RowNumber,
		right: usize,
	},
	Unmatched {
		left_idx: usize,
		output_id: RowNumber,
	},
}

impl Published {
	fn kind(&self) -> usize {
		match self {
			Published::Matched {
				..
			} => 0,
			Published::Unmatched {
				..
			} => 1,
		}
	}
}

type Side<'a> = Option<(&'a RecordBatch, &'a JoinedColumnsBuilder)>;

#[derive(Default)]
pub(crate) struct Output {
	removed: [Vec<Published>; 2],
	updated: [(Vec<Published>, Vec<Published>); 2],
	inserted: [Vec<Published>; 2],
	right_numbers: Vec<RowNumber>,
	right_rows: Vec<EncodedBytes>,
	cleared: Vec<RowNumber>,
	armed: Vec<(RowNumber, DateTime)>,
	held: Vec<(usize, Partition)>,
}

impl Output {
	fn published(
		&mut self,
		left_idx: usize,
		output_id: RowNumber,
		right: Option<(RowNumber, EncodedBytes)>,
	) -> Published {
		match right {
			Some((right_number, bytes)) => {
				self.right_numbers.push(right_number);
				self.right_rows.push(bytes);
				Published::Matched {
					left_idx,
					output_id,
					right: self.right_rows.len() - 1,
				}
			}
			None => Published::Unmatched {
				left_idx,
				output_id,
			},
		}
	}

	fn remove(&mut self, published: Published) {
		self.removed[published.kind()].push(published);
	}

	fn insert(&mut self, published: Published) {
		self.inserted[published.kind()].push(published);
	}

	fn publish(&mut self, pre: Option<Published>, post: Option<Published>) {
		match (pre, post) {
			(Some(pre), Some(post)) => self.update(pre, post),
			(Some(pre), None) => self.remove(pre),
			(None, Some(post)) => self.insert(post),
			(None, None) => {}
		}
	}

	fn update(&mut self, pre: Published, post: Published) {
		if pre.kind() != post.kind() {
			self.remove(pre);
			self.insert(post);
			return;
		}
		let kind = pre.kind();
		self.updated[kind].0.push(pre);
		self.updated[kind].1.push(post);
	}
}

impl LookupOperator {
	pub fn new(config: LookupConfig) -> Result<Self, ValueError> {
		let lowered_left = config.left.iter().map(|expression| ResolvedExpr::new(expression.clone())).collect();
		let forget = LookupForget::new(config.left_forget);
		let columns = JoinedColumnsCache::new(config.alias.clone(), false, SequenceColumn::Forward);
		let output_sumtypes = schema_sumtypes(
			&columns.builder(&config.left_schema, &config.right_schema)
				.schema(&config.left_schema, &config.right_schema),
		)?;
		let left_kept = dictionary_columns(&config.left_schema)?.into_iter().collect();
		let cache = RefCell::new(LookupCache::new(config.cache_entries));
		let operator = config.operator;
		Ok(Self {
			config,
			cache,
			lowered_left,
			forget,
			columns,
			output_sumtypes,
			left_kept,
			left_store: Store::new(JoinSide::Left),
			left_system: Vec::new(),
			waiting: HashMap::new(),
			sealed_inserts: DropCounter::new(operator, SEALED_INSERTS),
			sealed_updates: DropCounter::new(operator, SEALED_UPDATES),
			sealed_removes: DropCounter::new(operator, SEALED_REMOVES),
		})
	}

	pub fn with_left_system(mut self, left_system: Vec<SystemColumn>) -> Self {
		self.left_system = left_system;
		self
	}

	fn drop_sealed(
		&self,
		host: &mut dyn HostContext,
		admitted: &mut Option<DateTime>,
		paired: Option<RecordBatch>,
		timed: RecordBatch,
		drops: &DropCounter,
	) -> Result<Option<(Option<RecordBatch>, RecordBatch)>, ValueError> {
		let Some(drop_span) = self.config.left_drop else {
			return Ok(Some((paired, timed)));
		};
		let kept = kept_from(first_admitted_once(admitted, host, drop_span)?, &timed)?;
		if kept.dropped == 0 {
			return Ok(Some((paired, timed)));
		}
		drops.note(kept.dropped);
		if kept.dropped as usize == timed.num_rows() {
			return Ok(None);
		}
		let paired = paired.map(|paired| filter(&paired, kept.mask.values())).transpose()?;
		Ok(Some((paired, filter(&timed, kept.mask.values())?)))
	}

	fn re_emits(&self) -> bool {
		self.config.right_node.is_some()
	}

	fn is_right(&self, origin: &ChangeOrigin) -> bool {
		matches!((origin, self.config.right_node), (ChangeOrigin::Flow(node), Some(right)) if *node == right)
	}

	fn visible(&self, published: Published) -> Option<Published> {
		match (published, self.config.join_type) {
			(
				Published::Unmatched {
					..
				},
				JoinType::Inner,
			) => None,
			_ => Some(published),
		}
	}

	fn partitions(&self) -> PartitionLookup<'_> {
		PartitionLookup::new(&self.config.columns, &self.config.partition_by, self.re_emits())
	}

	fn decode_left(&self, host: &mut dyn HostContext, mut change: Change) -> Result<Change, ValueError> {
		let parent = change.origin.clone();
		for diff in change.diffs.iter_mut() {
			if self.is_right(diff.origin().unwrap_or(&parent)) {
				continue;
			}
			match diff {
				Diff::Insert {
					post,
					..
				} => decode_dictionary_columns_except(post, host, &self.left_kept)?,
				Diff::Update {
					pre,
					post,
					..
				} => {
					decode_dictionary_columns_except(pre, host, &self.left_kept)?;
					decode_dictionary_columns_except(post, host, &self.left_kept)?;
				}
				Diff::Remove {
					pre,
					..
				} => decode_dictionary_columns_except(pre, host, &self.left_kept)?,
			}
		}
		Ok(change)
	}

	fn builder(&self, left: &SchemaRef) -> Arc<JoinedColumnsBuilder> {
		self.columns.builder(left, &self.config.right_schema)
	}
}

#[cfg(test)]
mod tests;
