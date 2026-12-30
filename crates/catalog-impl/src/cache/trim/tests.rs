// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	id::{
		index::PrimaryKeyId,
		object::{NamespaceId, TableId},
		routine::ProcedureId,
	},
	key::PrimaryKey,
	object::ObjectId,
	procedure::{Procedure, RqlTrigger, RunAs},
};
use reifydb_value::value::sumtype::{SumTypeId, VariantRef};

use super::*;

const VARIANT: VariantRef = VariantRef {
	sumtype_id: SumTypeId(7),
	variant_tag: 0,
};

fn event_procedure(id: ProcedureId) -> Procedure {
	Procedure::Rql {
		id,
		namespace: NamespaceId(1),
		name: "p".to_string(),
		params: vec![],
		return_type: None,
		body: String::new(),
		trigger: RqlTrigger::Event {
			variant: VARIANT,
		},
		run_as: RunAs::Caller,
	}
}

#[test]
fn a_dropped_event_procedure_leaves_no_empty_entry() {
	// An empty entry per dropped id, name or event is small, but without a removal they add up for good.
	let cache = CatalogCache::new();
	let id = ProcedureId::from_raw(1);
	cache.set_procedure(id, CommitVersion(1), Some(event_procedure(id)));
	cache.set_procedure(id, CommitVersion(2), None);

	cache.trim(CommitVersion(1));
	assert_eq!(cache.procedures.len(), 1, "a reader at 1 still sees the procedure");
	assert_eq!(cache.list_procedures_for_variant_at(VARIANT, CommitVersion(1)).len(), 1);

	cache.trim(CommitVersion(2));
	assert!(cache.procedures.is_empty(), "the entry of the id stays");
	assert!(cache.procedures_by_name.is_empty(), "the entry of the name stays");
	assert!(cache.procedures_by_variant.is_empty(), "the empty list of the event stays");
}

#[test]
fn a_dropped_primary_key_leaves_no_entry_for_its_object() {
	// Ids are never used again, so an entry that outlives its primary key costs memory for good.
	let cache = CatalogCache::new();
	let object = |id| ObjectId::Table(TableId::persistent(id));
	let key = |id| PrimaryKey {
		id: PrimaryKeyId(id),
		columns: vec![],
	};
	for id in [7, 8] {
		cache.set_primary_key(PrimaryKeyId(id), CommitVersion(1), Some(key(id)));
		cache.set_primary_key_object(object(id), PrimaryKeyId(id));
	}
	cache.set_primary_key(PrimaryKeyId(7), CommitVersion(3), None);
	cache.set_primary_key_object(object(7), PrimaryKeyId(7));

	cache.trim(CommitVersion(2));
	assert_eq!(
		cache.find_primary_key_id_by_object(object(7)),
		Some(PrimaryKeyId(7)),
		"a reader at 2 still needs the entry"
	);

	cache.trim(CommitVersion(3));
	assert_eq!(cache.find_primary_key_id_by_object(object(7)), None, "the entry of the dropped primary key stays");
	assert_eq!(
		cache.find_primary_key_id_by_object(object(8)),
		Some(PrimaryKeyId(8)),
		"the entry of a primary key that still exists must stay"
	);
}
