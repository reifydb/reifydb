// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::event::EventBus;
use reifydb_model::{
	interface::catalog::token::TokenId,
	key::identity::{TokenByValueKey, TokenKey},
};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::{
	interceptor::interceptors::Interceptors,
	multi::{RangeScope, transaction::MultiTransaction},
	single::SingleTransaction,
	transaction::{Transaction, admin::AdminTransaction, query::QueryTransaction},
};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::token::{shape::token, token_value_hash},
};

pub fn bootstrap_token_value_keys(
	multi: &MultiTransaction,
	single: &SingleTransaction,
	eventbus: &EventBus,
	runtime: &RuntimeContext,
) -> Result<(), ValueError> {
	let mut qt = QueryTransaction::new(
		multi.begin_query(multi.generate_transaction_id())?,
		single.clone(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);
	let mut tokens: Vec<(TokenId, String)> = Vec::new();
	{
		let mut rx = Transaction::Query(&mut qt);
		let stream = rx.range(TokenKey::full_scan(), RangeScope::All, 1024)?;
		for entry in stream {
			let multi = entry?;
			let row = EncodedCatalogRow::view(&multi.bytes);
			tokens.push((token::get_id(row), token::get_token(row).to_string()));
		}
	}
	let mut missing = Vec::new();
	for (id, value) in tokens {
		let mut rx = Transaction::Query(&mut qt);
		if rx.get(&[TokenByValueKey::new(token_value_hash(&value)).into()])?.pop().flatten().is_none() {
			missing.push((id, value));
		}
	}
	drop(qt);
	if missing.is_empty() {
		return Ok(());
	}

	let mut admin = AdminTransaction::new(
		multi.begin_command(multi.generate_transaction_id())?,
		single.clone(),
		eventbus.clone(),
		Interceptors::default(),
		Arc::new(TransactionContext::system(runtime.clone())),
	);
	for (id, value) in missing {
		CatalogStore::link_token_value(&mut admin, id, &value)?;
	}
	admin.commit()?;
	Ok(())
}
