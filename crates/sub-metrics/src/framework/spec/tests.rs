// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::metrics::sample::MetricKind;

use super::{MetricsDomain, Surface};

#[test]
fn no_current_surface_declares_a_counter_column() {
	for domain in MetricsDomain::ALL {
		let spec = domain.spec();
		for column in spec.columns(Surface::Current) {
			assert!(
				column.kind != MetricKind::Counter,
				"{:?} declares Counter column '{}' in its ::current surface",
				domain,
				column.name
			);
		}
	}
}

#[test]
fn counter_measures_publish_as_delta_in_current_and_counter_in_total() {
	let spec = MetricsDomain::StoreMultiRange.spec();
	let current = spec.columns(Surface::Current);
	let in_current = current.iter().find(|c| c.name == "materializes").expect("column");
	assert_eq!(in_current.kind, MetricKind::Delta);

	let total = spec.columns(Surface::Total);
	let in_total = total.iter().find(|c| c.name == "materializes").expect("column");
	assert_eq!(in_total.kind, MetricKind::Counter);
	assert!(!total.iter().any(|c| c.name == "used"), "levels must not appear in a ::total surface");
}
