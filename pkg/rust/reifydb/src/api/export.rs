// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, fs, path::Path};

use reifydb_catalog_api::catalog::encoding::deserialize_encoding_config;
use reifydb_export::{
	error::ExportError,
	model::{
		ExportModel, NameResolver, ObjectRows, QueueExport, ResolvedDictionary, ResolvedSumType,
		ResolvedVariant, RingBufferExport, SeriesExport, TableExport,
	},
	options::{ExportOptions, ExportSelection, ObjectKind},
	render::render_script,
};
use reifydb_model::{
	interface::catalog::{
		column::Column,
		dictionary::Dictionary,
		id::object::NamespaceId,
		namespace::Namespace,
		queue::Queue,
		ringbuffer::{EvictionVisibility, RingBuffer},
		series::Series,
		storage::StorageId,
		sumtype::{SumType, SumTypeKind},
		table::Table,
		view::View,
	},
	internal,
	row::RowSettings,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, constraint::Constraint, identity::IdentityId},
};

use crate::Database;

impl Database {
	pub fn export(&self, options: &ExportOptions) -> Result<String, ValueError> {
		let model = self.build_export_model(options)?;
		render_script(&model, options)
			.map_err(|e| ValueError(Box::new(internal!("export rendering failed: {}", e))))
	}

	pub fn export_to_file(&self, options: &ExportOptions, path: impl AsRef<Path>) -> Result<(), ValueError> {
		let script = self.export(options)?;
		fs::write(path, script)
			.map_err(|e| ValueError(Box::new(internal!("failed to write export file: {}", e))))
	}

	pub fn import(&self, rql: &str) -> Result<(), ValueError> {
		self.admin_as_root(rql, Params::None).map(|_| ())
	}

	pub fn import_from_file(&self, path: impl AsRef<Path>) -> Result<(), ValueError> {
		let rql = fs::read_to_string(path)
			.map_err(|e| ValueError(Box::new(internal!("failed to read import file: {}", e))))?;
		self.import(&rql)
	}

	fn build_export_model(&self, options: &ExportOptions) -> Result<ExportModel, ValueError> {
		let catalog = self.catalog();

		let (
			user_namespaces,
			all_dictionaries,
			all_sumtypes,
			all_tables,
			all_ringbuffers,
			all_queues,
			all_series,
			all_views,
			visible_ttl,
		) = {
			let mut qt = self.engine().begin_query(IdentityId::system())?;
			let mut txn = Transaction::Query(&mut qt);

			let user_namespaces: Vec<Namespace> =
				catalog.list_namespaces_all(&mut txn)?.into_iter().filter(is_user_namespace).collect();
			let user_ids: HashSet<u64> = user_namespaces.iter().map(|ns| ns.id().0).collect();

			let all_dictionaries: Vec<Dictionary> = catalog
				.list_all_dictionaries(&mut txn)?
				.into_iter()
				.filter(|d| user_ids.contains(&d.namespace.0))
				.collect();

			let mut all_sumtypes: Vec<SumType> = Vec::new();
			for ns in &user_namespaces {
				all_sumtypes.extend(catalog.list_sumtypes(&mut txn, ns.id())?);
			}

			let mut all_tables: Vec<(Table, Option<RowSettings>)> = Vec::new();
			for t in
				catalog.list_tables(&mut txn)?.into_iter().filter(|t| user_ids.contains(&t.namespace.0))
			{
				let row = catalog.find_row_settings(&mut txn, StorageId::Table(t.id))?;
				all_tables.push((t, row));
			}
			let mut all_ringbuffers: Vec<(RingBuffer, Option<RowSettings>)> = Vec::new();
			for r in catalog
				.list_ringbuffers(&mut txn)?
				.into_iter()
				.filter(|r| user_ids.contains(&r.namespace.0))
			{
				let row = catalog.find_row_settings(&mut txn, StorageId::RingBuffer(r.id))?;
				all_ringbuffers.push((r, row));
			}
			let all_queues: Vec<Queue> = catalog
				.list_queues(&mut txn)?
				.into_iter()
				.filter(|q| user_ids.contains(&q.namespace.0))
				.collect();
			let mut all_series: Vec<(Series, Option<RowSettings>)> = Vec::new();
			for s in
				catalog.list_series(&mut txn)?.into_iter().filter(|s| user_ids.contains(&s.namespace.0))
			{
				let row = catalog.find_row_settings(&mut txn, StorageId::Series(s.id))?;
				all_series.push((s, row));
			}
			let all_views: Vec<View> = catalog
				.list_views_all(&mut txn)?
				.into_iter()
				.filter(|v| user_ids.contains(&v.namespace().0))
				.collect();

			let mut visible_ttl: HashSet<StorageId> = HashSet::new();
			for storage in all_tables
				.iter()
				.map(|(t, _)| StorageId::Table(t.id))
				.chain(all_ringbuffers.iter().map(|(r, _)| StorageId::RingBuffer(r.id)))
				.chain(all_series.iter().map(|(s, _)| StorageId::Series(s.id)))
			{
				if catalog.find_ttl_eviction(&mut txn, storage)? == EvictionVisibility::Visible {
					visible_ttl.insert(storage);
				}
			}

			(
				user_namespaces,
				all_dictionaries,
				all_sumtypes,
				all_tables,
				all_ringbuffers,
				all_queues,
				all_series,
				all_views,
				visible_ttl,
			)
		};

		let mut resolver = NameResolver::empty();
		resolver.visible_ttl = visible_ttl;
		for ns in &user_namespaces {
			resolver.namespaces.insert(ns.id().0, ns.name().to_string());
		}
		for dictionary in &all_dictionaries {
			let qualified = qualify(&resolver, dictionary.namespace.0, &dictionary.name);
			resolver.dictionaries.insert(
				dictionary.id.to_u64(),
				ResolvedDictionary {
					qualified_name: qualified,
					value_type: dictionary.value_type.clone(),
				},
			);
		}
		for sumtype in &all_sumtypes {
			let qualified = qualify(&resolver, sumtype.namespace.0, &sumtype.name);
			let mut variants: Vec<ResolvedVariant> = sumtype
				.variants
				.iter()
				.map(|v| ResolvedVariant {
					tag: v.tag,
					name: v.name.clone(),
					fields: v.fields.iter().map(|f| f.name.clone()).collect(),
				})
				.collect();
			variants.sort_by_key(|v| v.tag);
			resolver.sumtypes.insert(
				sumtype.id.to_u64(),
				ResolvedSumType {
					qualified_name: qualified,
					variants,
				},
			);
		}

		if let Some(view) =
			all_views.iter().find(|v| select_object(options, &resolver, v.namespace().0, v.name(), None))
		{
			return Err(ValueError(Box::new(internal!(
				"{}",
				ExportError::UnsupportedView {
					view: qualify(&resolver, view.namespace().0, view.name()),
				}
			))));
		}

		let tables: Vec<(Table, Option<RowSettings>)> = all_tables
			.into_iter()
			.filter(|(t, _)| {
				select_object(options, &resolver, t.namespace.0, &t.name, Some(ObjectKind::Table))
			})
			.collect();
		let ringbuffers: Vec<(RingBuffer, Option<RowSettings>)> = all_ringbuffers
			.into_iter()
			.filter(|(r, _)| {
				select_object(options, &resolver, r.namespace.0, &r.name, Some(ObjectKind::RingBuffer))
			})
			.collect();
		let queues: Vec<Queue> = all_queues
			.into_iter()
			.filter(|q| select_object(options, &resolver, q.namespace.0, &q.name, Some(ObjectKind::Queue)))
			.collect();
		let series: Vec<(Series, Option<RowSettings>)> = all_series
			.into_iter()
			.filter(|(s, _)| {
				select_object(options, &resolver, s.namespace.0, &s.name, Some(ObjectKind::Series))
			})
			.collect();

		let mut referenced_dicts: HashSet<u64> = HashSet::new();
		let mut referenced_sumtypes: HashSet<u64> = HashSet::new();
		for columns in tables
			.iter()
			.map(|(t, _)| &t.columns)
			.chain(ringbuffers.iter().map(|(r, _)| &r.columns))
			.chain(queues.iter().map(|q| &q.columns))
			.chain(series.iter().map(|(s, _)| &s.columns))
		{
			collect_referenced(columns, &mut referenced_dicts, &mut referenced_sumtypes);
		}
		for (s, _) in &series {
			if let Some(tag) = &s.tag {
				referenced_sumtypes.insert(tag.to_u64());
			}
		}

		let dictionaries: Vec<Dictionary> = all_dictionaries
			.into_iter()
			.filter(|d| {
				referenced_dicts.contains(&d.id.to_u64())
					|| select_object(
						options,
						&resolver,
						d.namespace.0,
						&d.name,
						Some(ObjectKind::Dictionary),
					)
			})
			.collect();
		let sumtypes: Vec<SumType> = all_sumtypes
			.into_iter()
			.filter(|st| {
				let referenced = referenced_sumtypes.contains(&st.id.to_u64());
				let selected = matches!(st.kind, SumTypeKind::Enum)
					&& select_object(
						options,
						&resolver,
						st.namespace.0,
						&st.name,
						Some(ObjectKind::Enum),
					);
				referenced || selected
			})
			.collect();

		let mut needed_namespaces: HashSet<u64> = HashSet::new();
		for (t, _) in &tables {
			needed_namespaces.insert(t.namespace.0);
		}
		for (r, _) in &ringbuffers {
			needed_namespaces.insert(r.namespace.0);
		}
		for q in &queues {
			needed_namespaces.insert(q.namespace.0);
		}
		for (s, _) in &series {
			needed_namespaces.insert(s.namespace.0);
		}
		for d in &dictionaries {
			needed_namespaces.insert(d.namespace.0);
		}
		for st in &sumtypes {
			needed_namespaces.insert(st.namespace.0);
		}
		let namespaces: Vec<Namespace> = user_namespaces
			.into_iter()
			.filter(|ns| needed_namespaces.contains(&ns.id().0) && ns.id() != NamespaceId::DEFAULT)
			.collect();

		let include_data = options.includes_data();

		let mut table_exports = Vec::with_capacity(tables.len());
		for (table, row) in tables {
			let rows = if include_data {
				Some(self.read_object_rows(&resolver, table.namespace.0, &table.name, false)?)
			} else {
				None
			};
			table_exports.push(TableExport {
				table,
				row,
				rows,
			});
		}

		let mut ringbuffer_exports = Vec::with_capacity(ringbuffers.len());
		for (ringbuffer, row) in ringbuffers {
			let rows = if include_data {
				Some(self.read_object_rows(
					&resolver,
					ringbuffer.namespace.0,
					&ringbuffer.name,
					true,
				)?)
			} else {
				None
			};
			ringbuffer_exports.push(RingBufferExport {
				ringbuffer,
				row,
				rows,
			});
		}

		let queue_exports: Vec<QueueExport> = queues
			.into_iter()
			.map(|queue| QueueExport {
				queue,
			})
			.collect();

		let mut series_exports = Vec::with_capacity(series.len());
		for (s, row) in series {
			let encoding_config = match &s.encoding {
				Some(encoding) => Some(deserialize_encoding_config(&encoding.name, &encoding.config)?),
				None => None,
			};
			let rows = if include_data {
				Some(self.read_object_rows(&resolver, s.namespace.0, &s.name, false)?)
			} else {
				None
			};
			series_exports.push(SeriesExport {
				series: s,
				row,
				encoding_config,
				rows,
			});
		}

		Ok(ExportModel {
			namespaces,
			sumtypes,
			dictionaries,
			tables: table_exports,
			ringbuffers: ringbuffer_exports,
			queues: queue_exports,
			series: series_exports,
			resolver,
		})
	}

	fn read_object_rows(
		&self,
		resolver: &NameResolver,
		namespace_id: u64,
		name: &str,
		ring: bool,
	) -> Result<ObjectRows, ValueError> {
		let ns = resolver.namespaces.get(&namespace_id).ok_or_else(|| {
			ValueError(Box::new(internal!("namespace id {} not resolvable for export", namespace_id)))
		})?;
		let query = if ring {
			format!("from {}::{} sort {{ #sequence: asc }}", ns, name)
		} else {
			format!("from {}::{}", ns, name)
		};
		let result_sets = self.query_as_root(&query, Params::None)?;

		let mut columns: Vec<String> = Vec::new();
		let mut rows: Vec<Vec<Value>> = Vec::new();
		for result_set in &result_sets {
			for row in result_set.to_rows() {
				if columns.is_empty() {
					columns = row.iter().map(|(k, _)| k.clone()).collect();
				}
				rows.push(row.into_iter().map(|(_, v)| v).collect());
			}
		}
		if let (false, Some(idx)) = (ring, columns.iter().position(|c| c == "#rownum")) {
			rows.sort_by_key(|row| match &row[idx] {
				Value::Uint64(n) => *n,
				other => panic!("#rownum must be uint64 in export, got {:?}", other),
			});
		}
		Ok(ObjectRows {
			columns,
			rows,
		})
	}
}

fn is_user_namespace(namespace: &Namespace) -> bool {
	if namespace.is_remote() {
		return false;
	}
	let id = namespace.id();
	id == NamespaceId::DEFAULT || !id.is_system()
}

fn qualify(resolver: &NameResolver, namespace_id: u64, name: &str) -> String {
	match resolver.namespaces.get(&namespace_id) {
		Some(ns) => format!("{}::{}", ns, name),
		None => name.to_string(),
	}
}

fn select_object(
	options: &ExportOptions,
	resolver: &NameResolver,
	namespace_id: u64,
	name: &str,
	kind: Option<ObjectKind>,
) -> bool {
	match &options.selection {
		ExportSelection::All => true,
		ExportSelection::Namespaces(names) => {
			resolver.namespaces.get(&namespace_id).map(|ns| names.iter().any(|n| n == ns)).unwrap_or(false)
		}
		ExportSelection::Kinds(kinds) => kind.is_some_and(|kind| kinds.contains(&kind)),
		ExportSelection::Objects(objects) => match resolver.namespaces.get(&namespace_id) {
			Some(ns) => objects.iter().any(|s| &s.namespace == ns && s.name == name),
			None => false,
		},
	}
}

fn collect_referenced(columns: &[Column], dicts: &mut HashSet<u64>, sumtypes: &mut HashSet<u64>) {
	for column in columns {
		match column.constraint.constraint() {
			Some(Constraint::Dictionary(id, _)) => {
				dicts.insert(id.to_u64());
			}
			Some(Constraint::SumType(id)) => {
				sumtypes.insert(id.to_u64());
			}
			_ => {}
		}
		if let Some(id) = &column.dictionary_id {
			dicts.insert(id.to_u64());
		}
	}
}
