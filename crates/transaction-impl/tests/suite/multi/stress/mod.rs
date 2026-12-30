// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_transaction_api::multi::transaction::MultiTransaction;
use reifydb_transaction_impl::multi::transaction::testing_multi_transaction;

pub fn test_multi() -> MultiTransaction {
	testing_multi_transaction()
}

#[cfg(test)]
mod oracle_stress;
