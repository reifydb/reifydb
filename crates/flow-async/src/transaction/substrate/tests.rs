// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicU64, Ordering};

use reifydb_model::actors::pending::Pending;
use reifydb_store_operator::{api::StateWrite, store::OperatorStore, types::classify_slice};
use reifydb_wal::lsn::Lsn;

use super::operator_section;

static LSN: AtomicU64 = AtomicU64::new(0);

pub(crate) fn next_lsn() -> Lsn {
	Lsn::new(LSN.fetch_add(1, Ordering::Relaxed) + 1)
}

pub(crate) fn persist(store: &OperatorStore, pending: &Pending) {
	let (slice, sizes) = operator_section(store, pending, &[], &[]).unwrap();
	store.apply_batch_with_checkpoints(&classify_slice(&slice, &sizes), &[], &[], &slice.forgets, Some(next_lsn()))
		.unwrap();
}
