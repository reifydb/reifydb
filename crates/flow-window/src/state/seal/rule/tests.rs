// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::OnEmpty;
use reifydb_value::factory::time::at_millis;

use super::*;

fn ms(millis: u64) -> Duration {
	Duration::from_milliseconds_const(millis as i64)
}

#[test]
fn a_seal_instant_is_one_past_the_seal_span() {
	let rule = SealRule::tumbling(ms(1_000), ms(200));

	assert_eq!(rule.seal_span().duration(), ms(1_200));
	assert_eq!(rule.seal_instant(at_millis(5_000)).at(), at_millis(6_201));
}

#[test]
fn the_output_watermark_trails_the_ledger_by_the_whole_seal_span() {
	let rule = SealRule::tumbling(ms(30_000), ms(45_000));
	let ledger = at_millis(358_262);

	let last_sealed = rule.last_sealed(ByDateTime(ledger)).expect("the ledger is past one seal span");

	assert_eq!(last_sealed.0, at_millis(283_261), "ledger - (size + drop) - 1");
	assert!(
		last_sealed.0 < ledger,
		"an operator watermark at or past the ledger forgets windows that have not sealed"
	);
	assert_eq!(
		rule.seal_instant(last_sealed.0).at(),
		ledger,
		"and it is the exact inverse of arming, so a window at this last sealed instant sealed at precisely \
		 this ledger rather than one millisecond either side of it"
	);
}

#[test]
fn a_ledger_short_of_one_seal_span_has_a_real_pre_epoch_output_watermark() {
	let rule = SealRule::tumbling(ms(30_000), ms(45_000));

	assert_eq!(rule.last_sealed(ByDateTime(at_millis(0))), Some(ByDateTime(at_millis(-75_001))));
	assert_eq!(
		rule.last_sealed(ByDateTime(at_millis(75_000))),
		Some(ByDateTime(at_millis(-1))),
		"the last sealed instant is 0 - 1, not 0"
	);
	assert_eq!(rule.last_sealed(ByDateTime(at_millis(75_001))), Some(ByDateTime(at_millis(0))));
}

#[test]
fn rolling_admission_carries_drop_and_rolling_eviction_does_not() {
	let admission = SealRule::rolling(ms(1_000), ms(200));
	let eviction = EvictionRule::rolling(ms(1_000));

	assert_eq!(admission.seal_instant(at_millis(5_000)).at(), at_millis(6_201));
	assert_eq!(eviction.eviction_instant(at_millis(5_000)).at(), at_millis(6_000));
}

#[test]
fn an_eviction_instant_never_carries_the_strict_gate_plus_one() {
	let eviction = EvictionRule::rolling(ms(0));

	assert_eq!(eviction.eviction_instant(at_millis(7_000)).at(), at_millis(7_000));
}

#[test]
fn every_kind_admits_its_own_base_span_plus_drop() {
	assert_eq!(SealRule::tumbling(ms(1_000), ms(50)).seal_span().duration(), ms(1_050));
	assert_eq!(SealRule::sliding(ms(1_000), ms(50)).seal_span().duration(), ms(1_050));
	assert_eq!(SealRule::session(ms(300), ms(50)).seal_span().duration(), ms(350));
	assert_eq!(SealRule::rolling(ms(2_000), ms(50)).seal_span().duration(), ms(2_050));
}

#[test]
fn no_drop_can_make_the_seal_span_shorter_than_the_window() {
	let enormous = Duration::from_nanoseconds_const(i64::MAX);

	for drop_span in [ms(0), ms(1), enormous] {
		let rule = SealRule::tumbling(ms(1_000), drop_span);
		assert!(
			rule.seal_span().duration() >= ms(1_000),
			"seal span {:?} fell below the 1000ms window for drop {drop_span:?}",
			rule.seal_span().duration()
		);
	}
}

#[test]
fn for_window_matches_each_kinds_own_rule() {
	let drop_span = ms(50);

	let tumbling = WindowKind::Tumbling {
		size: WindowSize::Duration(ms(1_000)),
	};
	assert_eq!(SealRule::for_window(&tumbling, drop_span), Some(SealRule::tumbling(ms(1_000), drop_span)));

	let sliding = WindowKind::Sliding {
		size: WindowSize::Duration(ms(1_000)),
		slide: WindowSize::Duration(ms(500)),
	};
	assert_eq!(SealRule::for_window(&sliding, drop_span), Some(SealRule::sliding(ms(1_000), drop_span)));

	let rolling = WindowKind::Rolling {
		size: WindowSize::Duration(ms(2_000)),
		lag: Some(ms(300)),
		pane: None,
		on_empty: OnEmpty::Remove,
	};
	assert_eq!(
		SealRule::for_window(&rolling, drop_span),
		Some(RollingOverTime::new(ms(2_000), ms(300)).seal_rule(drop_span))
	);

	let session = WindowKind::Session {
		gap: ms(300),
	};
	assert_eq!(
		SealRule::for_window(&session, drop_span),
		Some(SessionKind::with_gap(ms(300)).seal_rule(drop_span))
	);
}

#[test]
fn for_window_gives_no_rule_for_a_slots_size() {
	let drop_span = ms(50);

	let kinds = [
		WindowKind::Tumbling {
			size: WindowSize::Slots(10),
		},
		WindowKind::Sliding {
			size: WindowSize::Slots(10),
			slide: WindowSize::Slots(5),
		},
		WindowKind::Rolling {
			size: WindowSize::Slots(10),
			lag: None,
			pane: None,
			on_empty: OnEmpty::Remove,
		},
	];
	for kind in kinds {
		assert_eq!(SealRule::for_window(&kind, drop_span), None);
	}
}
