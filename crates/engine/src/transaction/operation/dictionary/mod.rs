// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_codec::row::view::Row;
use reifydb_model::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::{dictionary::Dictionary, object::ObjectId},
		change::{Change, ChangeOrigin, Diff},
	},
	internal_err, internal_error,
};
use reifydb_transaction_api::{
	dictionary::DictionaryAllocatorRegistry,
	interceptor::{WithInterceptors, dictionary_row::DictionaryRowInterceptor},
	transaction::{Transaction, admin::AdminTransaction, command::CommandTransaction, query::QueryTransaction},
};
use reifydb_value::{
	error::ValueError,
	value::{Value, dictionary::DictionaryEntryId},
};
use smallvec::smallvec;

pub(crate) trait DictionaryOperations {
	fn intern_values(
		&mut self,
		dictionary: &Dictionary,
		values: Vec<Value>,
	) -> Result<Vec<DictionaryEntryId>, ValueError>;

	fn find_in_dictionary(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError>;
}

struct Interned {
	ids: Vec<DictionaryEntryId>,
	created: Vec<Value>,
}

fn intern_through_chains<T: WithInterceptors>(
	txn: &mut T,
	registry: impl FnOnce(&T) -> Option<DictionaryAllocatorRegistry>,
	dictionary: &Dictionary,
	mut values: Vec<Value>,
) -> Result<Interned, ValueError> {
	if values.is_empty() {
		return Ok(Interned {
			ids: Vec::new(),
			created: Vec::new(),
		});
	}
	if !txn.dictionary_row_pre_insert_interceptors().is_empty() {
		DictionaryRowInterceptor::pre_insert(txn, dictionary, &mut values)?;
	}

	let registry =
		registry(txn).ok_or_else(|| internal_error!("dictionary allocator registry is not configured"))?;
	let outcomes = registry.intern_batch(dictionary, &values)?;

	let mut seen = HashSet::new();
	let mut created_ids = Vec::new();
	let mut created = Vec::new();
	for (outcome, value) in outcomes.iter().zip(values) {
		if outcome.created && seen.insert(outcome.id) {
			created_ids.push(outcome.id);
			created.push(value);
		}
	}
	if !created_ids.is_empty() && !txn.dictionary_row_post_insert_interceptors().is_empty() {
		DictionaryRowInterceptor::post_insert(txn, dictionary, &created_ids, &created)?;
	}

	Ok(Interned {
		ids: outcomes.into_iter().map(|outcome| outcome.id).collect(),
		created,
	})
}

fn find_through(
	registry: Option<DictionaryAllocatorRegistry>,
	dictionary: &Dictionary,
	values: &[Value],
) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
	let registry = registry.ok_or_else(|| internal_error!("dictionary allocator registry is not configured"))?;
	registry.find(dictionary, values)
}

impl DictionaryOperations for CommandTransaction {
	fn intern_values(
		&mut self,
		dictionary: &Dictionary,
		values: Vec<Value>,
	) -> Result<Vec<DictionaryEntryId>, ValueError> {
		let interned =
			intern_through_chains(self, CommandTransaction::dictionary_allocators, dictionary, values)?;
		Ok(interned.ids)
	}

	fn find_in_dictionary(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		let registry = self.dictionary_allocators();
		find_through(registry, dictionary, values)
	}
}

fn intern_in_test(
	transaction: &mut AdminTransaction,
	dictionary: &Dictionary,
	values: Vec<Value>,
) -> Result<Vec<DictionaryEntryId>, ValueError> {
	let interned = intern_through_chains(transaction, AdminTransaction::dictionary_allocators, dictionary, values)?;
	track_created(transaction, dictionary, interned.created);
	Ok(interned.ids)
}

fn track_created(transaction: &mut AdminTransaction, dictionary: &Dictionary, created: Vec<Value>) {
	let changed_at = transaction.context().statement.time;
	for value in created {
		transaction.track_flow_change(Change {
			origin: ChangeOrigin::Object(ObjectId::dictionary(dictionary.id)),
			version: ChangeVersion::from(CommitVersion(0)),
			diffs: smallvec![Diff::insert(vec![Row::new(smallvec![], smallvec![value])])],
			changed_at,
		});
	}
}

fn search_query(
	query: &QueryTransaction,
	dictionary: &Dictionary,
	values: &[Value],
) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
	let registry = query.dictionary_allocators();
	registry.find(dictionary, values)
}

impl DictionaryOperations for AdminTransaction {
	fn intern_values(
		&mut self,
		dictionary: &Dictionary,
		values: Vec<Value>,
	) -> Result<Vec<DictionaryEntryId>, ValueError> {
		let interned =
			intern_through_chains(self, AdminTransaction::dictionary_allocators, dictionary, values)?;
		Ok(interned.ids)
	}

	fn find_in_dictionary(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		let registry = self.dictionary_allocators();
		find_through(registry, dictionary, values)
	}
}

impl DictionaryOperations for Transaction<'_> {
	fn intern_values(
		&mut self,
		dictionary: &Dictionary,
		values: Vec<Value>,
	) -> Result<Vec<DictionaryEntryId>, ValueError> {
		match self {
			Transaction::Command(cmd) => cmd.intern_values(dictionary, values),
			Transaction::Admin(admin) => admin.intern_values(dictionary, values),
			Transaction::Test(test) => intern_in_test(test.inner, dictionary, values),
			Transaction::Query(_) => {
				internal_err!("Cannot insert into dictionary during a query transaction")
			}
		}
	}

	fn find_in_dictionary(
		&mut self,
		dictionary: &Dictionary,
		values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		match self {
			Transaction::Command(cmd) => cmd.find_in_dictionary(dictionary, values),
			Transaction::Admin(admin) => admin.find_in_dictionary(dictionary, values),
			Transaction::Test(t) => t.inner.find_in_dictionary(dictionary, values),
			Transaction::Query(query) => search_query(query, dictionary, values),
		}
	}
}

#[cfg(test)]
pub mod tests;
