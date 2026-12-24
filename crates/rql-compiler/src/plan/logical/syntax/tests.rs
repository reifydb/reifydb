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
	},
	sort::SortDirection,
};
use reifydb_rql_plan::nodes::create::CompiledViewStorageKind;
use reifydb_rql_syntax::ast::ast::{
	column::{AstIndexType, AstSortDirection},
	create_object::{AstDurability, AstEvictionVisibility, AstPartitionColumn, AstPartitionForm, AstRunAs},
	create_view::AstViewStorageKind,
	query::AstJoinType,
};
use reifydb_value::fragment::Fragment;

use super::{
	durability, eviction_visibility, index_type, join_type, partition_column, run_as, sort_direction,
	view_storage_kind,
};

fn eviction(word: &str) -> AstEvictionVisibility {
	AstEvictionVisibility {
		word: Fragment::internal(word),
	}
}

fn durable(word: &str) -> AstDurability {
	AstDurability {
		word: Fragment::internal(word),
	}
}

fn declared(name: &str, form: AstPartitionForm) -> AstPartitionColumn {
	AstPartitionColumn {
		name: name.to_string(),
		form,
	}
}

#[test]
fn every_written_join_kind_maps_to_the_same_catalog_join() {
	// A swapped arm turns an inner lookup into a left one and keeps rows the query asked to drop.
	assert_eq!(join_type(AstJoinType::Inner), JoinType::Inner);
	assert_eq!(join_type(AstJoinType::Left), JoinType::Left);
	assert_eq!(join_type(AstJoinType::default()), JoinType::default());
}

#[test]
fn every_written_index_kind_maps_to_the_same_catalog_index() {
	// Mapping unique to a plain index silently drops the uniqueness check on every insert.
	assert_eq!(index_type(AstIndexType::Index), IndexType::Index);
	assert_eq!(index_type(AstIndexType::Unique), IndexType::Unique);
	assert_eq!(index_type(AstIndexType::Primary), IndexType::Primary);
	assert_eq!(index_type(AstIndexType::default()), IndexType::default());
}

#[test]
fn every_written_sort_direction_keeps_its_direction() {
	// A flipped direction stores the key in reverse and every range scan returns rows backwards.
	assert_eq!(sort_direction(AstSortDirection::Asc), SortDirection::Asc);
	assert_eq!(sort_direction(AstSortDirection::Desc), SortDirection::Desc);
}

#[test]
fn every_written_eviction_visibility_keeps_its_visibility() {
	// Mapping silent to visible makes ttl eviction emit removals that subscribers must never see.
	assert_eq!(eviction_visibility(Some(&eviction("visible"))).unwrap(), EvictionVisibility::Visible);
	assert_eq!(eviction_visibility(Some(&eviction("silent"))).unwrap(), EvictionVisibility::Silent);
	assert_eq!(eviction_visibility(None).unwrap(), EvictionVisibility::Silent);
}

#[test]
fn an_unknown_eviction_visibility_word_is_rejected() {
	// Without the rejection a misspelled word falls back to silent and subscribers never see the removals.
	assert!(eviction_visibility(Some(&eviction("visble"))).is_err());
}

#[test]
fn every_written_durability_keeps_its_durability() {
	// Mapping volatile to persistent writes a memory-only object to the log and to disk.
	assert_eq!(durability(Some(&durable("volatile"))).unwrap(), Durability::Volatile);
	assert_eq!(durability(Some(&durable("persistent"))).unwrap(), Durability::Persistent);
	assert_eq!(durability(None).unwrap(), Durability::Persistent);
}

#[test]
fn an_unknown_durability_word_is_rejected() {
	// Without the rejection a misspelled word silently creates a persistent object.
	assert!(durability(Some(&durable("volatil"))).is_err());
}

#[test]
fn every_written_run_as_keeps_its_identity() {
	// Mapping caller to system runs a user procedure with system rights.
	assert_eq!(run_as(AstRunAs::Caller), RunAs::Caller);
	assert_eq!(run_as(AstRunAs::System), RunAs::System);
	assert_eq!(run_as(AstRunAs::default()), RunAs::default());
}

#[test]
fn every_written_partition_form_maps_to_its_stored_mode() {
	// A value form stored as an id partitions on dictionary ids and splits equal values across partitions.
	assert_eq!(partition_column(&declared("day", AstPartitionForm::Bare)), PartitionColumn::stored("day"));
	assert_eq!(partition_column(&declared("pool", AstPartitionForm::Id)), PartitionColumn::stored("pool"));
	assert_eq!(partition_column(&declared("mint", AstPartitionForm::Value)), PartitionColumn::value("mint"));
}

#[test]
fn a_queue_storage_kind_without_written_options_gets_the_catalog_defaults() {
	// The parser no longer fills queue defaults, so a missing default here would create a queue with no retry
	// policy.
	let kind = view_storage_kind(AstViewStorageKind::Queue {
		partition_by: vec![declared("day", AstPartitionForm::Bare)],
	});
	let CompiledViewStorageKind::Queue {
		partition_by,
		dispatch,
		done,
		retry,
	} = kind
	else {
		panic!("expected queue storage, got {kind:?}");
	};
	assert_eq!(partition_by, vec![PartitionColumn::stored("day")]);
	assert_eq!(dispatch, QueueDispatch::default());
	assert_eq!(done, QueueDone::default());
	assert_eq!(retry, QueueRetry::default());
}
