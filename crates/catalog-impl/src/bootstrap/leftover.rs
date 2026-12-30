// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, sync::Arc};

use reifydb_model::interface::catalog::id::buffer::QueueId;
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::{
	dictionary::store::{remove_dictionary_entries, stored_dictionaries},
	multi::transaction::MultiTransaction,
	queue::scheduling::{remove_queue_scheduling_state, stored_queues},
	single::SingleTransaction,
	transaction::{Transaction, query::QueryTransaction},
};
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::CatalogStore;

pub fn remove_dropped_leftovers(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	let ctx = Arc::new(TransactionContext::system(runtime.clone()));
	let mut query =
		QueryTransaction::new(multi.begin_query(multi.generate_transaction_id())?, single.clone(), ctx.clone());
	let mut txn = Transaction::Query(&mut query);
	let dictionaries: BTreeSet<DictionaryId> =
		CatalogStore::list_all_dictionaries(&mut txn)?.into_iter().map(|dictionary| dictionary.id).collect();
	let queues: BTreeSet<QueueId> =
		CatalogStore::list_queues(&mut txn)?.into_iter().map(|queue| queue.id).collect();

	for dictionary in stored_dictionaries(&ctx, single)?.difference(&dictionaries) {
		remove_dictionary_entries(&ctx, single, *dictionary)?;
	}
	for queue in stored_queues(&ctx, single)?.difference(&queues) {
		remove_queue_scheduling_state(&ctx, single, *queue)?;
	}
	Ok(())
}
