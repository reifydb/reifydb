// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{common::SourceVersion, interface::change::Diff, internal_err};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	util::hash::Hash128,
	value::{
		datetime::DateTime,
		partition::Partition,
		row_number::RowNumber,
		system_columns::{require_row_numbers, resolve_column, row_numbers},
	},
};

use crate::operator::{
	host::HostContext,
	join::{state::JoinSide, strategy::hash::JoinRows},
	lookup::{
		operator::{ChangeReads, LookupOperator, Output, Published, Resolved, key_partition},
		partition::{PartitionLookup, RowKey},
		store::{ReadLedger, StoredRead},
	},
	row_times,
};

impl LookupOperator {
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

	pub(crate) fn apply_insert(
		&mut self,
		host: &mut dyn HostContext,
		post: &RecordBatch,
		source: SourceVersion,
		reads: &mut ChangeReads,
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let partitions = self.partitions();
		let keys = self.key_values(host, &partitions, reads, post, statement)?;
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

	pub(crate) fn apply_remove(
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

	pub(crate) fn apply_update(
		&mut self,
		host: &mut dyn HostContext,
		pre: &RecordBatch,
		post: &RecordBatch,
		source: SourceVersion,
		reads: &mut ChangeReads,
		statement: &StatementContext,
		result: &mut Vec<Diff>,
	) -> Result<(), ValueError> {
		let partitions = self.partitions();
		let post_keys = self.key_values(host, &partitions, reads, post, statement)?;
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

	pub(crate) fn apply_right(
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
}
