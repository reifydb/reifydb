// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout};
use reifydb_model::{
	common::{CommitVersion, JoinType, SourceVersion},
	flow::operator::LookupObject,
};
use reifydb_rql_evaluate::{expression::context::EvalContext, tree::row::RowExpr};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	value::{Value, partition::Partition, row_number::RowNumber, value_type::field::FieldType},
};

use crate::{
	operator::{
		host::HostContext,
		join::rows::{KeyRead, SideRows, access_column_name},
		lookup::{
			operator::{ChangeReads, LookupOperator, Resolved, key_partition},
			partition::{PartitionLookup, RowKey},
		},
	},
	transaction::LookupAt,
};

impl LookupOperator {
	fn bind_keys(&self, layout: &RowLayout, statement: &StatementContext) -> Result<Vec<KeyRead>, ValueError> {
		let session = EvalContext {
			params: &self.config.ctx.params,
			symbols: &self.config.ctx.symbols,
			routines: &self.config.routines,
			runtime_context: &self.config.runtime_context,
			statement,
			identity: self.config.ctx.identity,
			target: None,
			take: None,
		};
		self.config
			.left
			.iter()
			.map(|expression| {
				Ok(match access_column_name(expression) {
					Some(name) => KeyRead::Column(
						name.to_string(),
						layout.resolve(name)
							.map(|index| &layout.columns()[index])
							.map(|column| (column.slot, column.field_type.clone())),
					),
					None => KeyRead::Expr(RowExpr::bind(expression, layout, &session)?),
				})
			})
			.collect()
	}

	pub(crate) fn key_values(
		&self,
		host: &mut dyn HostContext,
		partitions: &PartitionLookup,
		reads: &mut ChangeReads,
		rows: &SideRows,
		statement: &StatementContext,
	) -> Result<Vec<RowKey>, ValueError> {
		let row_count = rows.num_rows();
		if row_count == 0 {
			return Ok(Vec::new());
		}
		let index = match reads.bound.iter().position(|(known, _)| known == rows.layout()) {
			Some(index) => index,
			None => {
				let bound = self.bind_keys(rows.layout(), statement)?;
				reads.bound.push((rows.layout().clone(), bound));
				reads.bound.len() - 1
			}
		};
		let mut key_columns: Vec<(Option<FieldType>, Vec<Value>)> = Vec::with_capacity(self.config.left.len());
		for read in &reads.bound[index].1 {
			key_columns.push(match read {
				KeyRead::Column(_, Some((slot, field_type))) => (
					Some(field_type.clone()),
					rows.rows().iter().map(|row| row.value(*slot)).collect(),
				),
				KeyRead::Column(_, None) => (None, vec![Value::none(); row_count]),
				KeyRead::Expr(expr) => (
					Some(expr.field_type()?),
					rows.rows()
						.iter()
						.map(|row| expr.eval(row, statement))
						.collect::<Result<Vec<_>, ValueError>>()?,
				),
			});
		}
		partitions.keys(host, &mut reads.dictionary, &key_columns, row_count)
	}

	pub(crate) fn position_read(&self, host: &dyn HostContext) -> LookupAt {
		match self.config.right {
			LookupObject::View(view) if self.config.deferred => {
				host.lookup_view_read(view, SourceVersion(host.position().0))
			}
			LookupObject::Table(_) | LookupObject::RingBuffer(_) | LookupObject::View(_) => {
				LookupAt::Commit(host.position())
			}
		}
	}

	pub(crate) fn read_version(
		&self,
		host: &dyn HostContext,
		source: SourceVersion,
		reads: &mut ChangeReads,
	) -> LookupAt {
		*reads.version.get_or_insert_with(|| match self.config.right {
			_ if self.re_emits() => self.position_read(host),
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
		if !reads.rows.contains_key(&(partition.clone(), version)) {
			self.prefetch(host, reads, vec![(partition.clone(), version)])?;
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
			if reads.rows.contains_key(&(partition.clone(), version))
				|| !queued.insert((partition.clone(), version))
			{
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
					cache.store(read, partition.clone(), row.clone());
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
					Some((partition.clone(), self.read_version(host, source, reads)))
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
		let version = self.read_version(host, source, reads);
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
