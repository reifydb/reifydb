// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::id::object::DurableSubscriptionId, key::system::SystemSequenceKey};
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use crate::{store::sequence::generator::u64::GeneratorU64, system::ids::sequences::DURABLE_SUBSCRIPTION};

const DURABLE_SUBSCRIPTION_KEY: SystemSequenceKey = SystemSequenceKey {
	sequence: DURABLE_SUBSCRIPTION,
};

pub(crate) fn next_durable_subscription_id(txn: &mut AdminTransaction) -> Result<DurableSubscriptionId, ValueError> {
	GeneratorU64::next(txn, &DURABLE_SUBSCRIPTION_KEY, None).map(DurableSubscriptionId)
}
