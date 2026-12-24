// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::{IndexType, JoinType},
	interface::catalog::{
		id::durability::Durability,
		partition::PartitionColumn,
		procedure::RunAs,
		queue::{QueueDispatch, QueueDone, QueueRetry},
		ringbuffer::EvictionVisibility,
		series::{SeriesKey, TimestampPrecision},
	},
	sort::SortDirection,
};
use reifydb_rql_plan::nodes::create::CompiledViewStorageKind;
use reifydb_rql_syntax::ast::ast::{
	column::{AstIndexType, AstSortDirection},
	create_object::{AstDurability, AstEvictionVisibility, AstPartitionColumn, AstPartitionForm, AstRunAs},
	create_view::{AstTimestampPrecision, AstViewStorageKind},
	query::AstJoinType,
};
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
};

const EVICTION_VALUES: &str = "'visible' or 'silent'";
const DURABILITY_VALUES: &str = "'persistent' or 'volatile'";

pub(crate) fn join_type(join: AstJoinType) -> JoinType {
	match join {
		AstJoinType::Inner => JoinType::Inner,
		AstJoinType::Left => JoinType::Left,
	}
}

pub(crate) fn index_type(index: AstIndexType) -> IndexType {
	match index {
		AstIndexType::Index => IndexType::Index,
		AstIndexType::Unique => IndexType::Unique,
		AstIndexType::Primary => IndexType::Primary,
	}
}

pub(crate) fn sort_direction(direction: AstSortDirection) -> SortDirection {
	match direction {
		AstSortDirection::Asc => SortDirection::Asc,
		AstSortDirection::Desc => SortDirection::Desc,
	}
}

pub(crate) fn eviction_visibility(ast: Option<&AstEvictionVisibility>) -> Result<EvictionVisibility, ValueError> {
	let Some(ast) = ast else {
		return Ok(EvictionVisibility::Silent);
	};
	match ast.word.text() {
		"visible" => Ok(EvictionVisibility::Visible),
		"silent" => Ok(EvictionVisibility::Silent),
		_ => Err(unexpected_word(&ast.word, EVICTION_VALUES)),
	}
}

pub(crate) fn durability(ast: Option<&AstDurability>) -> Result<Durability, ValueError> {
	let Some(ast) = ast else {
		return Ok(Durability::Persistent);
	};
	match ast.word.text() {
		"persistent" => Ok(Durability::Persistent),
		"volatile" => Ok(Durability::Volatile),
		_ => Err(unexpected_word(&ast.word, DURABILITY_VALUES)),
	}
}

fn unexpected_word(word: &Fragment, expected: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: expected.to_string(),
		},
		message: format!("expected {}, found `{}`", expected, word.text()),
		fragment: word.clone(),
	})
}

pub(crate) fn run_as(run_as: AstRunAs) -> RunAs {
	match run_as {
		AstRunAs::Caller => RunAs::Caller,
		AstRunAs::System => RunAs::System,
	}
}

pub(crate) fn partition_column(column: &AstPartitionColumn) -> PartitionColumn {
	match column.form {
		AstPartitionForm::Bare | AstPartitionForm::Id => PartitionColumn::stored(column.name.as_str()),
		AstPartitionForm::Value => PartitionColumn::value(column.name.as_str()),
	}
}

pub(crate) fn view_storage_kind(kind: AstViewStorageKind) -> CompiledViewStorageKind {
	match kind {
		AstViewStorageKind::Table {
			partition_by,
		} => CompiledViewStorageKind::Table {
			partition_by: partition_by.iter().map(partition_column).collect(),
		},
		AstViewStorageKind::RingBuffer {
			capacity,
			partition_by,
		} => CompiledViewStorageKind::RingBuffer {
			capacity,
			partition_by: partition_by.iter().map(partition_column).collect(),
		},
		AstViewStorageKind::Series {
			key_column,
			precision,
			partition_by,
		} => CompiledViewStorageKind::Series {
			key: SeriesKey::DateTime {
				column: key_column,
				precision: precision
					.map(|p| match p {
						AstTimestampPrecision::Second => TimestampPrecision::Second,
						AstTimestampPrecision::Millisecond => TimestampPrecision::Millisecond,
						AstTimestampPrecision::Microsecond => TimestampPrecision::Microsecond,
						AstTimestampPrecision::Nanosecond => TimestampPrecision::Nanosecond,
					})
					.unwrap_or(TimestampPrecision::Millisecond),
			},
			partition_by: partition_by.iter().map(partition_column).collect(),
		},
		AstViewStorageKind::Queue {
			partition_by,
		} => CompiledViewStorageKind::Queue {
			partition_by: partition_by.iter().map(partition_column).collect(),
			dispatch: QueueDispatch::default(),
			done: QueueDone::default(),
			retry: QueueRetry::default(),
		},
	}
}

#[cfg(test)]
mod tests;
