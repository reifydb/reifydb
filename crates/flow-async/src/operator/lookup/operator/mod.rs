// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::HashMap, sync::Arc};

use reifydb_codec::row::{
	bytes::EncodedBytes,
	layout::{LayoutColumn, RowLayout},
	shape::RowShape,
	view::{Row, RowBase, RowSlot},
};
use reifydb_core::commit::tracker::TrackerLease;
use reifydb_flow::{context::FlowContext, time_domain::JoinTime};
use reifydb_flow_window::drops::DropCounter;
use reifydb_model::{
	common::JoinType,
	flow::operator::LookupObject,
	interface::{
		catalog::{column::Column, flow::OperatorId, partition::PartitionColumn, storage::StorageId},
		change::ChangeOrigin,
		flow::OperatorCapability,
	},
	internal_err,
	key::operator::state::group::GroupId,
};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_expression::Expression;
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	util::hash::xxh3_128,
	value::{
		constraint::Constraint, datetime::DateTime, dictionary::DictionaryId, duration::Duration,
		partition::Partition, row_number::RowNumber, system_columns::SystemColumn,
		value_type::field::FieldType,
	},
};
use smallvec::SmallVec;

use super::{
	cache::LookupCache,
	forget::LookupForget,
	partition::{DictionaryMemo, PartitionLookup, RowKey},
};
use crate::{
	operator::{
		host::HostContext,
		join::{
			column::JoinedRowsCache,
			kept::dictionary_columns,
			rows::{KeyRead, SideRows, kept_rows},
			state::JoinSide,
			store::Store,
		},
		state::seal::check::{SEALED_INSERTS, SEALED_REMOVES, SEALED_UPDATES, first_admitted_once},
		take::enum_columns,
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
		RowKey::Found(partition) => Ok(Some(partition.clone())),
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
	pub partition_by: Vec<PartitionColumn>,
	pub shape: RowShape,
	pub left: Vec<Expression>,
	pub left_user_layout: RowLayout,
	pub right_user_layout: RowLayout,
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
	forget: LookupForget,
	columns: JoinedRowsCache,
	stored_right: RowLayout,
	left_kept: Vec<(String, DictionaryId)>,
	left_store: Store,
	left_system: Vec<SystemColumn>,
	left_layout: Option<RowLayout>,
	right_layout: Option<RowLayout>,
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
	bound: Vec<(RowLayout, Vec<KeyRead>)>,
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

#[derive(Default)]
pub(crate) struct Output {
	removed: [Vec<Published>; 2],
	updated: [(Vec<Published>, Vec<Published>); 2],
	inserted: [Vec<Published>; 2],
	right_numbers: Vec<RowNumber>,
	right_rows: Vec<EncodedBytes>,
	cleared: Vec<(GroupId, RowNumber)>,
	armed: Vec<(GroupId, RowNumber, DateTime)>,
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
		let forget = LookupForget::new(config.left_forget);
		let columns = JoinedRowsCache::new(config.alias.clone(), false, JoinTime::Left);
		let left_kept = dictionary_columns(&config.left_user_layout)?.into_iter().collect();
		let cache = RefCell::new(LookupCache::new(config.cache_entries));
		let operator = config.operator;
		let left_layout = Some(config.left_user_layout.clone());
		let right_layout = Some(config.right_user_layout.clone());
		let stored_right = stored_layout(&config.shape)?;
		Ok(Self {
			config,
			cache,
			forget,
			columns,
			stored_right,
			left_kept,
			left_store: Store::new(JoinSide::Left, enum_columns(left_layout.as_ref())),
			left_system: Vec::new(),
			left_layout,
			right_layout,
			waiting: HashMap::new(),
			sealed_inserts: DropCounter::new(operator, SEALED_INSERTS),
			sealed_updates: DropCounter::new(operator, SEALED_UPDATES),
			sealed_removes: DropCounter::new(operator, SEALED_REMOVES),
		})
	}

	pub fn with_input_layouts(mut self, left: Option<RowLayout>, right: Option<RowLayout>) -> Self {
		self.left_store = Store::new(JoinSide::Left, enum_columns(left.as_ref()));
		self.left_layout = left;
		self.right_layout = right;
		self
	}

	pub(crate) fn input_layout(&self, origin: &ChangeOrigin) -> Option<&RowLayout> {
		if self.is_right(origin) {
			self.right_layout.as_ref()
		} else {
			self.left_layout.as_ref()
		}
	}

	pub fn with_left_system(mut self, left_system: Vec<SystemColumn>) -> Self {
		self.left_system = left_system;
		self
	}

	fn drop_sealed(
		&self,
		host: &mut dyn HostContext,
		admitted: &mut Option<DateTime>,
		paired: Option<SideRows>,
		timed: SideRows,
		drops: &DropCounter,
	) -> Result<Option<(Option<SideRows>, SideRows)>, ValueError> {
		let Some(drop_span) = self.config.left_drop else {
			return Ok(Some((paired, timed)));
		};
		let kept = kept_rows(first_admitted_once(admitted, host, drop_span)?, &timed);
		let dropped = timed.num_rows() - kept.len();
		if dropped == 0 {
			return Ok(Some((paired, timed)));
		}
		drops.note(dropped as u64);
		if kept.is_empty() {
			return Ok(None);
		}
		Ok(Some((paired.map(|paired| paired.take(&kept)), timed.take(&kept))))
	}

	fn left_group(&self, key: Option<&Partition>) -> GroupId {
		key.map_or(GroupId::ROOT, |key| self.left_store.group_of(&xxh3_128(key.as_bytes())))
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

	fn stored_right_rows(&self, numbers: &[RowNumber], rows: &[EncodedBytes]) -> Arc<[Row]> {
		numbers.iter()
			.zip(rows)
			.map(|(number, bytes)| {
				Row::new(
					SmallVec::from_iter([RowBase::new(
						bytes.clone(),
						self.config.shape.clone(),
						*number,
					)]),
					SmallVec::new(),
				)
			})
			.collect()
	}
}

fn stored_layout(shape: &RowShape) -> Result<RowLayout, ValueError> {
	let columns = shape
		.fields()
		.iter()
		.enumerate()
		.map(|(index, field)| {
			Ok(LayoutColumn {
				name: field.name.clone(),
				field_type: FieldType {
					value_type: field.constraint.get_type(),
					optional: field.constraint.is_optional(),
					bytes_max: None,
					dictionary_id: match field.constraint.constraint() {
						Some(Constraint::Dictionary(id, _)) => Some(*id),
						_ => None,
					},
					sumtype: None,
					none_only: false,
				},
				slot: RowSlot::Base {
					base: 0,
					index: u16::try_from(index).or_else(|_| {
						internal_err!(
							"lookup right column {} is past what a row slot can name",
							index
						)
					})?,
				},
			})
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	Ok(RowLayout::new(columns))
}

#[cfg(test)]
mod tests;
