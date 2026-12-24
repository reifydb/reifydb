// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::dictionary::Dictionary;
use reifydb_value::{
	error::ValueError,
	value::{Value, dictionary::DictionaryEntryId},
};

use crate::interceptor::{
	WithInterceptors,
	dictionary_row::{
		DictionaryRowInterceptor, DictionaryRowPostDeleteContext, DictionaryRowPostInsertContext,
		DictionaryRowPostUpdateContext, DictionaryRowPreDeleteContext, DictionaryRowPreInsertContext,
		DictionaryRowPreUpdateContext,
	},
};

impl DictionaryRowInterceptor {
	pub fn pre_insert(
		txn: &mut impl WithInterceptors,
		dictionary: &Dictionary,
		values: &mut [Value],
	) -> Result<(), ValueError> {
		let ctx = DictionaryRowPreInsertContext::new(dictionary, values);
		txn.dictionary_row_pre_insert_interceptors().execute(ctx)
	}

	pub fn post_insert(
		txn: &mut impl WithInterceptors,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
		values: &[Value],
	) -> Result<(), ValueError> {
		let ctx = DictionaryRowPostInsertContext::new(dictionary, ids, values);
		txn.dictionary_row_post_insert_interceptors().execute(ctx)
	}

	pub fn pre_update(
		txn: &mut impl WithInterceptors,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
		values: &mut [Value],
	) -> Result<(), ValueError> {
		let ctx = DictionaryRowPreUpdateContext::new(dictionary, ids, values);
		txn.dictionary_row_pre_update_interceptors().execute(ctx)
	}

	pub fn post_update(
		txn: &mut impl WithInterceptors,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
		posts: &[Value],
		pres: &[Value],
	) -> Result<(), ValueError> {
		let ctx = DictionaryRowPostUpdateContext::new(dictionary, ids, posts, pres);
		txn.dictionary_row_post_update_interceptors().execute(ctx)
	}

	pub fn pre_delete(
		txn: &mut impl WithInterceptors,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
	) -> Result<(), ValueError> {
		let ctx = DictionaryRowPreDeleteContext::new(dictionary, ids);
		txn.dictionary_row_pre_delete_interceptors().execute(ctx)
	}

	pub fn post_delete(
		txn: &mut impl WithInterceptors,
		dictionary: &Dictionary,
		ids: &[DictionaryEntryId],
		values: &[Value],
	) -> Result<(), ValueError> {
		let ctx = DictionaryRowPostDeleteContext::new(dictionary, ids, values);
		txn.dictionary_row_post_delete_interceptors().execute(ctx)
	}
}
