// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{Arc, Barrier},
	thread,
};

use reifydb_core::interface::catalog::procedure::{RqlTrigger, RunAs};
use reifydb_value::value::sumtype::SumTypeId;

use super::*;

const ROUNDS: usize = 1000;

fn procedure(id: u64, namespace: u64, variant: VariantRef) -> Procedure {
	Procedure::Rql {
		id: ProcedureId::from_raw(id),
		namespace: NamespaceId(namespace),
		name: format!("procedure_{id}"),
		params: Vec::new(),
		return_type: None,
		body: String::new(),
		trigger: RqlTrigger::Event {
			variant,
		},
		run_as: RunAs::default(),
	}
}

#[test]
fn concurrently_registered_procedures_on_one_event_are_all_indexed() {
	let variant = VariantRef {
		sumtype_id: SumTypeId(1),
		variant_tag: 0,
	};

	for round in 0..ROUNDS {
		let cache = CatalogCache::new();
		let barrier = Arc::new(Barrier::new(2));

		let threads: Vec<_> = [1u64, 2u64]
			.into_iter()
			.map(|id| {
				let cache = cache.clone();
				let barrier = Arc::clone(&barrier);
				thread::spawn(move || {
					barrier.wait();
					cache.set_procedure(
						ProcedureId::from_raw(id),
						CommitVersion(1),
						Some(procedure(id, id, variant)),
					);
				})
			})
			.collect();

		for thread in threads {
			thread.join().unwrap();
		}

		let indexed = cache.list_procedures_for_variant_at(variant, CommitVersion(1));
		assert_eq!(
			indexed.len(),
			2,
			"round {round}: two procedures were registered on the same event variant but {} is \
			 indexed. Each writer read the variant's id list, appended its own id to a clone, and \
			 wrote the whole list back with no lock spanning the read and the write, so the slower \
			 one erased the other. DISPATCH reads only this index and never falls \
			 back to the store, so the erased procedure silently stops firing - and nothing rebuilds \
			 the index, not even a restart",
			indexed.len()
		);
	}
}
