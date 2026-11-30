// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::window::accumulator::{invertible::multiset::Multiset, testkit::of64};

#[test]
fn ordf64_total_order_and_nan_rejection() {
	assert!(OrdF64::new(f64::NAN).is_none());
	assert!(of64(-1.0) < of64(0.0));
	assert!(of64(0.0) < of64(1.0));
	let mut ms: Multiset<OrdF64> = Multiset::default();
	ms.add(of64(2.5));
	ms.add(of64(-3.0));
	ms.add(of64(2.5));
	assert_eq!(ms.min(), Some(&of64(-3.0)));
	assert_eq!(ms.max(), Some(&of64(2.5)));
	assert_eq!(ms.total(), 3);
}
