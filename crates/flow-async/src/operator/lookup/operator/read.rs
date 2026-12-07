// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	common::{CommitVersion, JoinType, SourceVersion},
	flow::operator::LookupObject,
	value::{batch::empty_batch, column::factory::none},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, row_number::RowNumber, system_columns::resolve_column},
};

use crate::{
	operator::{
		host::HostContext,
		lookup::{
			operator::{ChangeReads, LookupOperator, Resolved, key_partition},
			partition::{PartitionLookup, RowKey},
		},
	},
	transaction::LookupAt,
};

impl LookupOperator {
	pub(crate) fn key_values(
		&self,
		host: &mut dyn HostContext,
		partitions: &PartitionLookup,
		reads: &mut ChangeReads,
		columns: &RecordBatch,
		statement: &StatementContext,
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
			statement,
			identity: self.config.ctx.identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		};
		let exec_ctx = session.with_eval(columns.clone(), row_count);

		let computed: Vec<&ResolvedExpr> =
			self.lowered_left.iter().filter(|lowered| lowered.access_column_name().is_none()).collect();
		let mut computed = ResolvedExpr::evaluate_each(&exec_ctx, &computed)?.into_iter();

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
				None => computed.next().expect("every computed lookup key was evaluated above"),
			};
			key_columns.push(column);
		}
		partitions.keys(host, &mut reads.dictionary, &key_columns, row_count)
	}

	pub(crate) fn read_version(
		&self,
		host: &dyn HostContext,
		source: SourceVersion,
		reads: &mut ChangeReads,
	) -> LookupAt {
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

	pub(crate) fn prefetch(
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

	pub(crate) fn wanted(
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

	pub(crate) fn resolve(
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
}
