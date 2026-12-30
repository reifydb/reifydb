// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::flow::dag::FlowDag;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

pub trait FlowRegistrationCheck: Send + Sync {
	fn check(&self, txn: &mut AdminTransaction, dag: &FlowDag) -> Result<(), ValueError>;
}

pub type FlowRegistrationCheckRef = Arc<dyn FlowRegistrationCheck>;
