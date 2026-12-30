// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::dictionary::Dictionary;
use reifydb_value::{
	error::ValueError,
	value::{Value, dictionary::DictionaryEntryId},
};

use crate::interceptor::{
	WithInterceptors,
	dictionary_row::{DictionaryRowInterceptor, DictionaryRowPostInsertContext, DictionaryRowPreInsertContext},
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
}
