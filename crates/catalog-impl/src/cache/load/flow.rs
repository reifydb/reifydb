// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::flow::{Flow, FlowEntry},
	key::flow::FlowKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::{CatalogStore, store::flow::decode_flow};

pub(crate) fn load_flows(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = FlowKey::full_scan();
	let mut loaded = Vec::new();
	for entry in rx.range(range, RangeScope::All, 1024)? {
		let multi = entry?;
		let version = multi.version;
		loaded.push((version, convert_flow(multi)?));
	}

	for (version, flow) in loaded {
		let dag = CatalogStore::load_flow_dag(rx, flow.id)?;
		let id = flow.id;
		catalog.set_flow(
			id,
			version,
			Some(FlowEntry {
				flow,
				dag,
			}),
		);
	}

	Ok(())
}

fn convert_flow<K>(multi: MultiVersionRow<K>) -> Result<Flow, ValueError> {
	decode_flow(EncodedCatalogRow::view(&multi.bytes))
}
