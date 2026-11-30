// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::RefCell,
	collections::{HashMap, HashSet},
	mem,
	sync::Arc,
};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{FieldRef, SchemaRef};
use reifydb_codec::row::{bytes::EncodedBytes, shape::RowShape};
use reifydb_core::{
	commit::tracker::TrackerLease,
	common::{CommitVersion, JoinType, SourceVersion},
	expression::Expression,
	flow::operator::LookupObject,
	interface::{
		catalog::{column::Column, flow::OperatorId, storage::StorageId},
		change::{Change, ChangeOrigin, Diff},
		flow::OperatorCapability,
	},
	internal_err,
	metrics::heap::OperatorSample,
	state::timer::TimerKind,
	value::{
		batch::{empty_batch, filter, from_encoded_bytes},
		column::factory::none,
	},
};
use reifydb_evaluate::{expression::context::EvalContext, lower::LoweredExpr};
use reifydb_flow::{
	context::FlowContext,
	error::FlowGraphError,
	operator::source::{decode_dictionary_columns_except, mark_diffs, schema_sumtypes},
};
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::RuntimeContext;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		datetime::DateTime,
		dictionary::DictionaryId,
		duration::Duration,
		partition::Partition,
		row_number::RowNumber,
		sumtype::SumTypeId,
		system_columns::{require_row_numbers, resolve_column, row_numbers},
	},
};

use super::{
	cache::LookupCache,
	forget::LookupForget,
	partition::{DictionaryMemo, PartitionLookup, RowKey},
	store::{ReadLedger, StoredRead},
};
use crate::{
	operator::{
		HostOperator, InputOrder, TimedOutput,
		drops::{DropCounter, seal_drops},
		host::HostContext,
		join::{
			column::{JoinedColumnsBuilder, JoinedColumnsCache, SequenceColumn},
			kept::dictionary_columns,
			state::JoinSide,
			store::Store,
			strategy::hash::{JoinRows, decode_runs},
		},
		row_times,
		state::seal::{
			check::{SEALED_INSERTS, SEALED_REMOVES, SEALED_UPDATES, first_admitted_once, kept_from},
			ledger::{FiredAt, SealLedger},
		},
	},
	timer::Timer,
	transaction::LookupAt,
};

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
	lowered_left: Vec<LoweredExpr>,
	forget: LookupForget,
	columns: JoinedColumnsCache,
	output_sumtypes: HashMap<String, SumTypeId>,
	left_kept: Vec<(String, DictionaryId)>,
	left_store: Store,
	waiting: HashMap<Partition, DateTime>,
	sealed_inserts: DropCounter,
	sealed_updates: DropCounter,
	sealed_removes: DropCounter,
}

#[derive(Default)]
struct ChangeReads {
	version: Option<LookupAt>,
	dictionary: DictionaryMemo,
	rows: HashMap<(Partition, LookupAt), Option<(RowNumber, EncodedBytes)>>,
}

struct Resolved {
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
struct Output {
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
		let lowered_left = config
			.left
			.iter()
			.map(|expression| LoweredExpr::new(expression.clone(), "lookup_key"))
			.collect();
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
			waiting: HashMap::new(),
			sealed_inserts: DropCounter::new(operator, SEALED_INSERTS),
			sealed_updates: DropCounter::new(operator, SEALED_UPDATES),
			sealed_removes: DropCounter::new(operator, SEALED_REMOVES),
		})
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

	fn key_values(
		&self,
		host: &mut dyn HostContext,
		partitions: &PartitionLookup,
		reads: &mut ChangeReads,
		columns: &RecordBatch,
	) -> Result<Vec<RowKey>, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(Vec::new());
		}
		let session = EvalContext {
			params: &self.config.ctx.params,
			symbols: &self.config.ctx.symbols,
			routines: &self.config.routines,
			runtime_context: &self.config.runtime_context,
			identity: self.config.ctx.identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		};
		let exec_ctx = session.with_eval(columns.clone(), row_count);

		let mut key_columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(self.lowered_left.len());
		for lowered in &self.lowered_left {
			let column = match lowered.access_column_name() {
				Some(name) => match resolve_column(columns, name) {
					Some(index) => (
						columns.schema_ref().fields()[index].clone(),
						columns.column(index).clone(),
					),
					None => none(name, row_count),
				},
				None => lowered.evaluate(&exec_ctx)?,
			};
			key_columns.push(column);
		}
		partitions.keys(host, &mut reads.dictionary, &key_columns, row_count)
	}

	fn read_version(&self, host: &dyn HostContext, source: SourceVersion, reads: &mut ChangeReads) -> LookupAt {
		*reads.version.get_or_insert_with(|| match self.config.right {
			_ if !self.config.exact => LookupAt::Commit(host.snapshot_version()),
			LookupObject::View(view) if self.config.deferred => host.lookup_view_read(view, source),
			LookupObject::Table(_) | LookupObject::RingBuffer(_) | LookupObject::View(_) => {
				let at = CommitVersion(source.0).min(host.version());
				LookupAt::Commit(host.lookup_floor().map_or(at, |version_floor| at.max(version_floor)))
			}
		})
	}

	fn read_right(
		&self,
		host: &mut dyn HostContext,
		partitions: &PartitionLookup,
		reads: &mut ChangeReads,
		key: &RowKey,
		version: LookupAt,
	) -> Result<Option<(RowNumber, EncodedBytes)>, ValueError> {
		let Some(partition) = key_partition(host, partitions, reads, key)? else {
			return Ok(None);
		};
		if !reads.rows.contains_key(&(partition, version)) {
			self.prefetch(host, reads, vec![(partition, version)])?;
		}
		Ok(reads.rows.get(&(partition, version)).cloned().flatten())
	}

	fn prefetch(
		&self,
		host: &mut dyn HostContext,
		reads: &mut ChangeReads,
		wanted: Vec<(Partition, LookupAt)>,
	) -> Result<(), ValueError> {
		let mut queued = HashSet::new();
		let mut groups: Vec<(LookupAt, Vec<Partition>)> = Vec::new();
		for (partition, version) in wanted {
			if reads.rows.contains_key(&(partition, version)) || !queued.insert((partition, version)) {
				continue;
			}
			match groups.iter_mut().find(|(at, _)| *at == version) {
				Some((_, partitions)) => partitions.push(partition),
				None => groups.push((version, vec![partition])),
			}
		}
		for (version, partitions) in groups {
			let partitions = self.cached(host, reads, version, partitions);
			if partitions.is_empty() {
				continue;
			}
			let rows = host.lookup_read_at(self.config.storage, version, &partitions)?;
			if let LookupAt::Commit(read) = version {
				let mut cache = self.cache.borrow_mut();
				for (partition, row) in partitions.iter().zip(&rows) {
					cache.store(read, *partition, row.clone());
				}
			}
			reads.rows.extend(partitions.into_iter().map(|partition| (partition, version)).zip(rows));
		}
		Ok(())
	}

	fn cached(
		&self,
		host: &dyn HostContext,
		reads: &mut ChangeReads,
		version: LookupAt,
		partitions: Vec<Partition>,
	) -> Vec<Partition> {
		let hits = self.cache.borrow().hits(&self.config.writes, version, host.lookup_floor(), &partitions);
		let mut missed = Vec::with_capacity(partitions.len());
		for (partition, hit) in partitions.into_iter().zip(hits) {
			match hit {
				Some(row) => {
					reads.rows.insert((partition, version), row);
				}
				None => missed.push(partition),
			}
		}
		missed
	}

	fn left_version(
		&self,
		host: &dyn HostContext,
		source: SourceVersion,
		reads: &mut ChangeReads,
		key: &RowKey,
	) -> LookupAt {
		match key {
			RowKey::Found(partition) if self.waiting.contains_key(partition) => {
				LookupAt::Commit(host.version().max(self.read_version(host, source, reads).commit()))
			}
			_ => self.read_version(host, source, reads),
		}
	}

	fn wanted(
		&self,
		host: &dyn HostContext,
		reads: &mut ChangeReads,
		keys: &[RowKey],
		source: SourceVersion,
	) -> Vec<(Partition, LookupAt)> {
		keys.iter()
			.filter_map(|key| match key {
				RowKey::Found(partition) => {
					Some((*partition, self.left_version(host, source, reads, key)))
				}
				_ => None,
			})
			.collect()
	}

	fn resolve(
		&self,
		host: &mut dyn HostContext,
		partitions: &PartitionLookup,
		reads: &mut ChangeReads,
		key: &RowKey,
		source: SourceVersion,
	) -> Result<Option<Resolved>, ValueError> {
		if matches!(key, RowKey::Missing) && self.config.join_type == JoinType::Inner {
			return Ok(None);
		}
		let version = self.left_version(host, source, reads, key);
		let right = self.read_right(host, partitions, reads, key, version)?;
		if right.is_none() && self.config.join_type == JoinType::Inner && !self.re_emits() {
			return Ok(None);
		}
		let key = match self.re_emits() {
			true => key_partition(host, partitions, reads, key)?,
			false => None,
		};
		Ok(Some(Resolved {
			right,
			key,
		}))
	}

	#[allow(clippy::too_many_arguments)]
	fn publish(
		&self,
		ledger: &mut ReadLedger,
		left_idx: usize,
		times: &[Option<DateTime>],
		row_number: RowNumber,
		resolved: Resolved,
		output: &mut Output,
	) -> Result<Published, ValueError> {
		ledger.store(row_number, StoredRead::new(resolved.right.as_ref(), resolved.key))?;
		if let Some(key) = resolved.key {
			output.held.push((left_idx, key));
		}
		let published = output.published(left_idx, row_number, resolved.right);
		if let Some(at) = times.get(left_idx).copied().flatten() {
			output.armed.push((row_number, at));
		}
		Ok(published)
	}

	fn undo(
		&self,
		host: &mut dyn HostContext,
		ledger: &mut ReadLedger,
		pre: &RecordBatch,
		left_idx: usize,
		output: &mut Output,
	) -> Result<Option<Published>, ValueError> {
		let row_number = require_row_numbers(pre)?[left_idx];
		let Some(read) = ledger.take(row_number)? else {
			return Ok(None);
		};
		output.cleared.push(row_number);
		if let Some(key) = read.key {
			self.left_store.remove_row_in(
				host,
				self.left_store.group_of(&Hash128(key.0)),
				&[row_number],
			)?;
		}
		Ok(Some(output.published(left_idx, row_number, read.right())))
	}

	fn apply_insert(
		&mut self,
		host: &mut dyn HostContext,
		post: &RecordBatch,
		source: SourceVersion,
		reads: &mut ChangeReads,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let partitions = self.partitions();
		let keys = self.key_values(host, &partitions, reads, post)?;
		let wanted = self.wanted(host, reads, &keys, source);
		self.prefetch(host, reads, wanted)?;
		let mut resolved = Vec::with_capacity(keys.len());
		for (left_idx, key) in keys.iter().enumerate() {
			if let Some(read) = self.resolve(host, &partitions, reads, key, source)? {
				resolved.push((left_idx, read));
			}
		}
		let mut output = Output::default();
		if !resolved.is_empty() {
			let times = row_times(post)?;
			let row_numbers = require_row_numbers(post)?;
			let mut ledger =
				ReadLedger::read(host, resolved.iter().map(|(left_idx, _)| row_numbers[*left_idx]))?;
			for (left_idx, read) in resolved {
				let published = self.publish(
					&mut ledger,
					left_idx,
					&times,
					row_numbers[left_idx],
					read,
					&mut output,
				)?;
				if let Some(published) = self.visible(published) {
					output.insert(published);
				}
			}
			ledger.commit(host)?;
			self.hold_left(host, post, &mut output)?;
		}
		let builder = self.builder(post.schema_ref());
		self.finish(host, output, None, Some((post, &builder)), result)
	}

	fn apply_remove(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let builder = self.builder(pre.schema_ref());
		let mut ledger = ReadLedger::read(host, row_numbers(pre)?.iter().copied())?;
		let mut output = Output::default();
		for left_idx in 0..pre.num_rows() {
			if let Some(published) = self.undo(host, &mut ledger, pre, left_idx, &mut output)?
				&& let Some(published) = self.visible(published)
			{
				output.remove(published);
			}
		}
		ledger.commit(host)?;
		self.finish(host, output, Some((pre, &builder)), None, result)
	}

	fn apply_update(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		post: &RecordBatch,
		source: SourceVersion,
		reads: &mut ChangeReads,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let partitions = self.partitions();
		let post_keys = self.key_values(host, &partitions, reads, post)?;
		let pre_builder = self.builder(pre.schema_ref());
		let post_builder = self.builder(post.schema_ref());
		let times = row_times(post)?;
		let mut ledger = ReadLedger::read(host, row_numbers(pre)?.iter().chain(row_numbers(post)?).copied())?;
		let wanted = self.wanted(host, reads, &post_keys, source);
		self.prefetch(host, reads, wanted)?;
		let mut output = Output::default();
		for left_idx in 0..post.num_rows() {
			let undone = self.undo(host, &mut ledger, pre, left_idx, &mut output)?;
			let published = match self.resolve(
				host,
				&partitions,
				reads,
				post_keys.get(left_idx).unwrap_or(&RowKey::Missing),
				source,
			)? {
				Some(read) => {
					let row_number = require_row_numbers(post)?[left_idx];
					Some(self.publish(
						&mut ledger,
						left_idx,
						&times,
						row_number,
						read,
						&mut output,
					)?)
				}
				None => None,
			};
			let pre = undone.and_then(|pre| self.visible(pre));
			let post = published.and_then(|post| self.visible(post));
			output.publish(pre, post);
		}
		ledger.commit(host)?;
		self.hold_left(host, post, &mut output)?;
		self.finish(host, output, Some((pre, &pre_builder)), Some((post, &post_builder)), result)
	}

	fn hold_left(
		&self,
		host: &mut dyn HostContext,
		rows: &RecordBatch,
		output: &mut Output,
	) -> Result<(), ValueError> {
		let held = mem::take(&mut output.held);
		if held.is_empty() {
			return Ok(());
		}
		let mut left = JoinRows::new(rows, JoinSide::Left, host.batch_time());
		let encoded = left.encoded(host, &self.left_store)?;
		let rows = held
			.into_iter()
			.map(|(left_idx, key)| {
				(
					self.left_store.group_of(&Hash128(key.0)),
					encoded.number(left_idx),
					encoded.row(left_idx).clone(),
				)
			})
			.collect();
		self.left_store.write_rows(host, rows)
	}

	fn changed_keys(
		&self,
		host: &mut dyn HostContext,
		partitions: &PartitionLookup,
		reads: &mut ChangeReads,
		rows: &RecordBatch,
		changed: &mut Vec<Partition>,
	) -> Result<(), ValueError> {
		let mut columns: Vec<(FieldRef, ArrayRef)> = Vec::with_capacity(self.config.partition_by.len());
		for name in &self.config.partition_by {
			let Some(index) = resolve_column(rows, name) else {
				return internal_err!("lookup right change carries no partition column {}", name);
			};
			columns.push((rows.schema_ref().fields()[index].clone(), rows.column(index).clone()));
		}
		for key in partitions.keys(host, &mut reads.dictionary, &columns, rows.num_rows())? {
			if let Some(partition) = key_partition(host, partitions, reads, &key)?
				&& !changed.contains(&partition)
			{
				changed.push(partition);
			}
		}
		Ok(())
	}

	fn apply_right(
		&mut self,
		host: &mut dyn HostContext,
		diff: &Diff,
		source: SourceVersion,
		reads: &mut ChangeReads,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let mut changed = Vec::new();
		{
			let partitions = self.partitions();
			match diff {
				Diff::Insert {
					post,
					..
				} => self.changed_keys(host, &partitions, reads, post, &mut changed)?,
				Diff::Update {
					pre,
					post,
					..
				} => {
					self.changed_keys(host, &partitions, reads, pre, &mut changed)?;
					self.changed_keys(host, &partitions, reads, post, &mut changed)?;
				}
				Diff::Remove {
					pre,
					..
				} => self.changed_keys(host, &partitions, reads, pre, &mut changed)?,
			}
		}
		if let Some(delay) = self.config.emit_after {
			let due = host.now().add_duration(&delay).map_err(|error| ValueError::from(*error))?;
			for partition in changed {
				self.waiting.entry(partition).or_insert(due);
			}
			return Ok(());
		}
		let version = self.read_version(host, source, reads);
		self.prefetch(host, reads, changed.iter().map(|partition| (*partition, version)).collect())?;
		for partition in changed {
			let right = reads.rows.get(&(partition, version)).cloned().flatten();
			self.re_emit(host, partition, right, result)?;
		}
		Ok(())
	}

	fn flush_due(&mut self, host: &mut dyn HostContext, result: &mut Vec<Diff>) -> Result<(), ValueError> {
		if self.waiting.is_empty() {
			return Ok(());
		}
		let now = host.now();
		let due: Vec<Partition> =
			self.waiting.iter().filter(|(_, at)| **at <= now).map(|(partition, _)| *partition).collect();
		if due.is_empty() {
			return Ok(());
		}
		let rows = host.lookup_read(self.config.storage, host.version(), &due)?;
		for (partition, right) in due.into_iter().zip(rows) {
			self.waiting.remove(&partition);
			self.re_emit(host, partition, right, result)?;
		}
		Ok(())
	}

	fn re_emit(
		&mut self,
		host: &mut dyn HostContext,
		partition: Partition,
		right: Option<(RowNumber, EncodedBytes)>,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let group = self.left_store.group_of(&Hash128(partition.0));
		let mut after = None;
		loop {
			let block = self.left_store.rows_for_group(host, group, after.as_ref(), RE_EMIT_PAGE)?;
			let Some((last, _)) = block.last() else {
				return Ok(());
			};
			let last = *last;
			let more = block.len() == RE_EMIT_PAGE;
			for run in decode_runs(host, &self.left_store, block)? {
				self.re_emit_run(host, &run, right.as_ref(), result)?;
			}
			if !more {
				return Ok(());
			}
			after = Some(last);
		}
	}

	fn re_emit_run(
		&mut self,
		host: &mut dyn HostContext,
		run: &RecordBatch,
		right: Option<&(RowNumber, EncodedBytes)>,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let numbers = require_row_numbers(run)?;
		let mut ledger = ReadLedger::read(host, numbers.iter().copied())?;
		let mut output = Output::default();
		for (left_idx, row) in numbers.iter().enumerate() {
			let Some(stored) = ledger.take(*row)? else {
				return internal_err!("lookup holds left row {} with no read", row.value());
			};
			if stored.holds(right) {
				ledger.store(*row, stored)?;
				continue;
			}
			let pre = output.published(left_idx, *row, stored.right());
			let post = output.published(left_idx, *row, right.cloned());
			ledger.store(*row, StoredRead::new(right, stored.key))?;
			output.publish(self.visible(pre), self.visible(post));
		}
		ledger.commit(host)?;
		let builder = self.builder(run.schema_ref());
		self.finish(host, output, Some((run, &builder)), Some((run, &builder)), result)
	}

	fn finish(
		&mut self,
		host: &mut dyn HostContext,
		mut output: Output,
		pre: Side<'_>,
		post: Side<'_>,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let cleared = mem::take(&mut output.cleared);
		let armed = mem::take(&mut output.armed);
		self.forget.move_rows(host, &cleared, &armed)?;
		let right = match output.right_rows.is_empty() {
			true => None,
			false => {
				let mut right = from_encoded_bytes(
					&self.config.shape,
					&output.right_numbers,
					&output.right_rows,
				)?;
				decode_dictionary_columns_except(&mut right, host, &self.config.right_kept)?;
				Some(right)
			}
		};
		let right = right.as_ref();
		for rows in &output.removed {
			if !rows.is_empty() {
				result.push(Diff::remove(self.joined(rows, pre, right)?));
			}
		}
		for (pre_rows, post_rows) in &output.updated {
			if !pre_rows.is_empty() {
				result.push(Diff::update(
					self.joined(pre_rows, pre, right)?,
					self.joined(post_rows, post, right)?,
				));
			}
		}
		for rows in &output.inserted {
			if !rows.is_empty() {
				result.push(Diff::insert(self.joined(rows, post, right)?));
			}
		}
		Ok(())
	}

	fn joined(
		&self,
		rows: &[Published],
		side: Side<'_>,
		right: Option<&RecordBatch>,
	) -> Result<RecordBatch, ValueError> {
		let Some((left, builder)) = side else {
			return internal_err!(
				"lookup published {} rows from a side its change does not carry",
				rows.len()
			);
		};
		let mut output_ids = Vec::with_capacity(rows.len());
		let mut left_indices = Vec::with_capacity(rows.len());
		let mut right_indices = Vec::with_capacity(rows.len());
		for row in rows {
			match *row {
				Published::Matched {
					left_idx,
					output_id,
					right,
				} => {
					output_ids.push(output_id);
					left_indices.push(left_idx);
					right_indices.push(right);
				}
				Published::Unmatched {
					left_idx,
					output_id,
				} => {
					output_ids.push(output_id);
					left_indices.push(left_idx);
				}
			}
		}
		match (rows[0], right) {
			(
				Published::Matched {
					..
				},
				Some(right),
			) => builder.join_pairs(&output_ids, left, &left_indices, right, &right_indices),
			(
				Published::Matched {
					..
				},
				None,
			) => internal_err!("lookup matched {} rows without a decoded right side", rows.len()),
			(
				Published::Unmatched {
					..
				},
				_,
			) => builder.unmatched_left(&output_ids, left, &left_indices, &self.config.right_schema),
		}
	}
}

impl HostOperator for LookupOperator {
	fn id(&self) -> OperatorId {
		self.config.operator
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		CAPABILITIES
	}

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default().with_drops(seal_drops(
			self.config.left_drop.is_some(),
			&self.sealed_inserts,
			&self.sealed_updates,
			&self.sealed_removes,
		)))
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<Change, ValueError> {
		let change = self.decode_left(host, change)?;
		if let ChangeOrigin::Flow(from_node) = &change.origin
			&& *from_node == self.config.operator
		{
			return Ok(Change::from_flow(
				self.config.operator,
				change.version,
				Vec::new(),
				DateTime::default(),
			));
		}

		let version = change.version;
		let source = version.source;
		let parent_origin = change.origin.clone();
		let mut result = Vec::with_capacity(change.diffs.len());
		let mut reads = ChangeReads::default();
		let mut admitted = None;
		for diff in change.diffs {
			let origin = diff.origin().cloned().unwrap_or_else(|| parent_origin.clone());
			if self.is_right(&origin) {
				self.apply_right(host, &diff, source, &mut reads, &mut result)?;
				continue;
			}
			if !matches!(origin, ChangeOrigin::Flow(from_node) if from_node == self.config.left_node) {
				return Err(ValueError::from(FlowGraphError::UnknownDiffOrigin {
					operator: "Lookup",
					origin: None,
				}));
			}
			match diff {
				Diff::Insert {
					post,
					..
				} => {
					if let Some((_, post)) =
						self.drop_sealed(host, &mut admitted, None, post, &self.sealed_inserts)?
					{
						self.apply_insert(host, &post, source, &mut reads, &mut result)?
					}
				}
				Diff::Remove {
					pre,
					..
				} => {
					if let Some((_, pre)) =
						self.drop_sealed(host, &mut admitted, None, pre, &self.sealed_removes)?
					{
						self.apply_remove(host, &pre, &mut result)?
					}
				}
				Diff::Update {
					pre,
					post,
					..
				} => {
					if let Some((Some(pre), post)) = self.drop_sealed(
						host,
						&mut admitted,
						Some(pre),
						post,
						&self.sealed_updates,
					)? {
						self.apply_update(host, &pre, &post, source, &mut reads, &mut result)?
					}
				}
			}
		}

		self.flush_due(host, &mut result)?;
		mark_diffs(&mut result, &self.output_sumtypes)?;
		Ok(Change::from_flow(self.config.operator, version, result, change.changed_at))
	}

	fn on_timer(&mut self, host: &mut dyn HostContext, timer: Timer) -> Result<Option<TimedOutput>, ValueError> {
		if timer.kind == TimerKind::ForgetPass {
			SealLedger::advance(host, FiredAt::of(&timer))?;
			self.forget.free_due(host, FiredAt::of(&timer))?;
		}
		Ok(None)
	}

	fn on_tick(&mut self, host: &mut dyn HostContext) -> Result<Option<TimedOutput>, ValueError> {
		let mut result = Vec::new();
		self.flush_due(host, &mut result)?;
		if result.is_empty() {
			return Ok(None);
		}
		mark_diffs(&mut result, &self.output_sumtypes)?;
		Ok(Some(TimedOutput::new(result, host.now())))
	}

	fn input_order(&self) -> InputOrder {
		InputOrder::Reversed
	}

	fn seal_span(&self) -> Option<Duration> {
		self.config.left_drop
	}

	fn output_schema(&self) -> Option<SchemaRef> {
		Some(self.builder(&self.config.left_schema).schema(&self.config.left_schema, &self.config.right_schema))
	}
}

#[cfg(test)]
mod tests;
