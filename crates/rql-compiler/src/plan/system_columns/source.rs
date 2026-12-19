// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::TimeSource,
	interface::{
		catalog::view::ViewStorageKind,
		resolved::{
			buffer::{ResolvedQueue, ResolvedRingBuffer, ResolvedSeries},
			object::ResolvedObject,
			table::ResolvedTable,
			view::ResolvedView,
		},
	},
};
use reifydb_rql_plan::nodes::InlineDataNode;
use reifydb_value::value::system_columns::SystemColumn;

use crate::plan::system_columns::{Found, Mode, Scope, Unmet};

pub(crate) fn lookup(source: &ResolvedObject, scope: &Scope) -> Found {
	match source {
		ResolvedObject::Table(table) => resolve(Source::Table(table), scope),
		ResolvedObject::View(view) => resolve(Source::View(view), scope),
		ResolvedObject::RingBuffer(ringbuffer) => resolve(Source::RingBuffer(ringbuffer), scope),
		_ => Found::named(scope.columns()),
	}
}

pub(crate) enum Source<'a> {
	Table(&'a ResolvedTable),
	View(&'a ResolvedView),
	RingBuffer(&'a ResolvedRingBuffer),
	Series(&'a ResolvedSeries),
	Queue(&'a ResolvedQueue),
	Dictionary,
	InlineData(&'a InlineDataNode),
}

impl Source<'_> {
	fn has_user_column(&self, name: &str) -> bool {
		match self {
			Source::Table(table) => table.columns().iter().any(|column| column.name == name),
			Source::View(view) => view.columns().iter().any(|column| column.name == name),
			Source::RingBuffer(ringbuffer) => ringbuffer.columns().iter().any(|column| column.name == name),
			Source::Series(series) => series.columns().iter().any(|column| column.name == name),
			Source::Queue(queue) => queue.columns().iter().any(|column| column.name == name),
			Source::Dictionary => name == "id" || name == "value",
			Source::InlineData(node) => {
				node.rows.iter().flatten().any(|alias| alias.alias.0.text() == name)
			}
		}
	}

	fn lacks(&self, column: SystemColumn, mode: Mode) -> Option<String> {
		let flow_lacks = match mode {
			Mode::Query => false,
			Mode::EphemeralSubscription => column == SystemColumn::Partitions,
			Mode::View => matches!(column, SystemColumn::Partitions | SystemColumn::CommitVersion),
		};
		if flow_lacks {
			return Some(format!("flow inputs have no {column}"));
		}
		if column == SystemColumn::Sequence {
			return match self {
				Source::RingBuffer(_) => None,
				Source::View(view) if view.def().storage_kind() == ViewStorageKind::RingBuffer => None,
				_ => Some(format!("only ringbuffer rows have a {column}")),
			};
		}
		match self {
			Source::Table(table) => {
				let def = table.def();
				object_lacks(
					"table",
					table.namespace().name(),
					table.name(),
					column,
					def.partition_by.is_empty(),
					&def.time,
				)
			}
			Source::View(view) => {
				let partitioned = !view.def().partition_by().is_empty()
					&& view.def().storage_kind() != ViewStorageKind::Queue;
				let lacks = match column {
					SystemColumn::Partitions => !partitioned,
					SystemColumn::CommitVersion => true,
					_ => false,
				};
				lacks.then(|| format!("views have no {column}"))
			}
			Source::RingBuffer(ringbuffer) => {
				if column == SystemColumn::CommitVersion {
					return Some(format!("ringbuffers have no {column}"));
				}
				let def = ringbuffer.def();
				object_lacks(
					"ringbuffer",
					ringbuffer.namespace().name(),
					ringbuffer.name(),
					column,
					def.partition_by.is_empty(),
					&def.time,
				)
			}
			Source::Series(series) => {
				let def = series.def();
				object_lacks(
					"series",
					series.namespace().name(),
					series.name(),
					column,
					def.partition_by.is_empty(),
					&def.time,
				)
			}
			Source::Queue(queue) => {
				if matches!(column, SystemColumn::Partitions | SystemColumn::CommitVersion) {
					return Some(format!("queues have no {column}"));
				}
				object_lacks(
					"queue",
					queue.namespace().name(),
					queue.name(),
					column,
					false,
					&queue.def().time,
				)
			}
			Source::Dictionary => Some(format!("dictionaries have no {column}")),
			Source::InlineData(_) => Some(format!("inline data has no {column}")),
		}
	}
}

fn object_lacks(
	kind: &str,
	namespace: &str,
	name: &str,
	column: SystemColumn,
	unpartitioned: bool,
	time: &TimeSource,
) -> Option<String> {
	match column {
		SystemColumn::Partitions if unpartitioned => {
			Some(format!("{kind} {namespace}::{name} is not partitioned, so it has no {column}"))
		}
		SystemColumn::Time if *time == TimeSource::None => {
			Some(format!("{kind} {namespace}::{name} has no time source, so it has no {column}"))
		}
		_ => None,
	}
}

pub(crate) fn resolve(source: Source<'_>, scope: &Scope) -> Found {
	let mut found = Found::default();
	for reference in &scope.references {
		if source.has_user_column(&reference.column.name()[1..]) {
			continue;
		}
		match source.lacks(reference.column, scope.mode) {
			Some(note) => found.unmet.push(Unmet {
				reference: reference.clone(),
				note,
			}),
			None => found.named.push(reference.column),
		}
	}
	found
}
