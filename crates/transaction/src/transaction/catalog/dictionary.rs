// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackDictionaryChangeOperations, dictionary::Dictionary, id::object::NamespaceId,
};
use reifydb_value::{error::ValueError, value::dictionary::DictionaryId};

use crate::{
	change::{
		TransactionalDictionaryChanges,
		entry::{Change, OperationType},
		history::History,
	},
	interceptor::dictionary::{DictionaryPostCreateContext, DictionaryPreDeleteContext},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackDictionaryChangeOperations for AdminTransaction {
	fn track_dictionary_created(&mut self, namespace: &str, dictionary: Dictionary) -> Result<(), ValueError> {
		self.interceptors
			.dictionary_post_create
			.execute(DictionaryPostCreateContext::new(namespace, &dictionary))?;
		let change = Change {
			pre: None,
			post: Some(dictionary),
			op: OperationType::Create,
		};
		self.changes.add_dictionary_change(change);
		Ok(())
	}

	fn track_dictionary_deleted(&mut self, namespace: &str, dictionary: Dictionary) -> Result<(), ValueError> {
		self.interceptors
			.dictionary_pre_delete
			.execute(DictionaryPreDeleteContext::new(namespace, &dictionary))?;
		let change = Change {
			pre: Some(dictionary),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_dictionary_change(change);
		Ok(())
	}
}

impl TransactionalDictionaryChanges for AdminTransaction {
	fn find_dictionary(&self, id: DictionaryId) -> Option<&Dictionary> {
		self.changes.dictionary.find_latest(|dictionary| dictionary.id, id)
	}

	fn find_dictionary_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Dictionary> {
		self.changes
			.dictionary
			.find_latest(|dictionary| (dictionary.namespace, dictionary.name.as_str()), (namespace, name))
	}

	fn is_dictionary_deleted(&self, id: DictionaryId) -> bool {
		self.changes.dictionary.is_gone(|dictionary| dictionary.id, id)
	}

	fn is_dictionary_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes
			.dictionary
			.is_gone(|dictionary| (dictionary.namespace, dictionary.name.as_str()), (namespace, name))
	}
}
