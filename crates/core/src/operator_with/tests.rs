// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::value::{decode_params, encode_params};
use reifydb_value::{
	params::Params,
	value::{Value, duration::Duration},
};

use super::{
	ApplyWith, JoinSpans, JoinWith, LookupWith, MemberWith, WindowKind, WindowKnobs, WindowSize, Windows, WithSpan,
};
use crate::{
	common::OnEmpty,
	interface::catalog::flow::OperatorId,
	operator_with::codec::{decode_apply_with, encode_apply_with},
};

fn secs(n: i64) -> Duration {
	Duration::from_seconds(n).unwrap()
}

fn with(drop_span: Option<i64>, immutable: Option<i64>) -> ApplyWith {
	ApplyWith {
		windows: Windows::NoWindow {
			immutable: immutable.map(|n| WithSpan::Duration(secs(n))),
		},
		drop: drop_span.map(|n| WithSpan::Duration(secs(n))),
		forget: None,
	}
}

#[test]
fn declared_immutable_below_drop_is_kept_verbatim() {
	assert_eq!(
		WindowKnobs::from_operator_with(&with(Some(20), Some(15))).unwrap(),
		WindowKnobs {
			drop: Some(secs(20)),
			immutable: Some(secs(15)),
		}
	);
}

#[test]
fn drop_without_immutable_resolves_with_no_immutable() {
	assert_eq!(
		WindowKnobs::from_operator_with(&with(Some(20), None)).unwrap(),
		WindowKnobs {
			drop: Some(secs(20)),
			immutable: None,
		}
	);
}

#[test]
fn declared_immutable_equal_to_drop_is_rejected() {
	assert!(WindowKnobs::from_operator_with(&with(Some(20), Some(20))).is_err());
}

#[test]
fn declared_immutable_above_drop_is_rejected() {
	assert!(WindowKnobs::from_operator_with(&with(Some(20), Some(30))).is_err());
}

#[test]
fn immutable_without_drop_is_accepted() {
	assert_eq!(
		WindowKnobs::from_operator_with(&with(None, Some(15))).unwrap(),
		WindowKnobs {
			drop: None,
			immutable: Some(secs(15)),
		}
	);
}

#[test]
fn neither_knob_declared_leaves_both_absent() {
	assert_eq!(
		WindowKnobs::from_operator_with(&with(None, None)).unwrap(),
		WindowKnobs {
			drop: None,
			immutable: None,
		}
	);
}

#[test]
fn validated_returns_both_when_declared() {
	assert_eq!(
		WindowKnobs::from_operator_with(&with(Some(20), Some(15))).unwrap(),
		WindowKnobs {
			drop: Some(secs(20)),
			immutable: Some(secs(15)),
		}
	);
}

#[test]
fn validated_returns_no_immutable_when_only_the_drop_is_declared() {
	assert_eq!(
		WindowKnobs::from_operator_with(&with(Some(20), None)).unwrap(),
		WindowKnobs {
			drop: Some(secs(20)),
			immutable: None,
		}
	);
}

#[test]
fn validated_names_the_ordering_violation() {
	let err = WindowKnobs::from_operator_with(&with(Some(20), Some(20))).unwrap_err();
	assert!(err.to_string().contains("must be strictly less than drop"), "{err}");
}

#[test]
fn validated_accepts_an_immutable_without_a_drop() {
	assert_eq!(
		WindowKnobs::from_operator_with(&with(None, Some(15))).unwrap(),
		WindowKnobs {
			drop: None,
			immutable: Some(secs(15)),
		}
	);
}

#[test]
fn validated_accepts_a_window_that_declares_no_knob_at_all() {
	assert_eq!(
		WindowKnobs::from_operator_with(&with(None, None)).unwrap(),
		WindowKnobs {
			drop: None,
			immutable: None,
		}
	);
}

#[test]
fn a_slots_span_is_rejected_for_a_time_sealed_operator() {
	let with = ApplyWith {
		windows: Windows::NoWindow {
			immutable: None,
		},
		drop: Some(WithSpan::Slots(150)),
		forget: None,
	};
	let err = WindowKnobs::from_operator_with(&with).unwrap_err();
	assert!(err.to_string().contains("drop"), "{err}");
}

#[test]
fn apply_with_round_trips_through_the_create_buffer() {
	for with in [
		ApplyWith::default(),
		with(Some(30), Some(10)),
		ApplyWith {
			windows: Windows::NoWindow {
				immutable: Some(WithSpan::Slots(0)),
			},
			drop: Some(WithSpan::Slots(150)),
			forget: None,
		},
	] {
		assert_eq!(decode_apply_with(&encode_apply_with(&with).unwrap()).unwrap(), with);
	}
}

#[test]
fn an_unknown_apply_with_key_fails_to_decode() {
	let values = HashMap::from([("ttl".to_string(), Value::Duration(secs(1)))]);
	let bytes = encode_params(&Params::Named(Arc::new(values))).unwrap();
	assert!(decode_apply_with(&bytes).is_err());
}

#[test]
fn a_span_of_the_wrong_type_fails_to_decode() {
	let values = HashMap::from([("drop".to_string(), Value::Int64(5))]);
	let bytes = encode_params(&Params::Named(Arc::new(values))).unwrap();
	assert!(decode_apply_with(&bytes).is_err());
}

#[test]
fn ordinal_params_fail_to_decode() {
	let bytes = encode_params(&Params::Ordinal(Arc::new(vec![Value::Duration(secs(1))]))).unwrap();
	assert!(decode_apply_with(&bytes).is_err());
}

#[test]
fn every_window_kind_round_trips_through_the_create_buffer() {
	let drop_span = Some(WithSpan::Duration(secs(30)));
	let kinds = [
		WindowKind::Tumbling {
			size: WindowSize::Duration(secs(60)),
		},
		WindowKind::Tumbling {
			size: WindowSize::Slots(10),
		},
		WindowKind::Sliding {
			size: WindowSize::Duration(secs(60)),
			slide: WindowSize::Duration(secs(30)),
		},
		WindowKind::Sliding {
			size: WindowSize::Slots(10),
			slide: WindowSize::Slots(5),
		},
		WindowKind::Rolling {
			size: WindowSize::Duration(secs(60)),
			lag: Some(secs(5)),
			pane: None,
			on_empty: OnEmpty::Remove,
		},
		WindowKind::Rolling {
			size: WindowSize::Duration(secs(60)),
			lag: None,
			pane: None,
			on_empty: OnEmpty::Remove,
		},
		WindowKind::Session {
			gap: secs(30),
		},
	];
	for kind in kinds {
		let with = ApplyWith {
			windows: Windows::Single(kind, None),
			drop: drop_span,
			forget: None,
		};
		assert_eq!(decode_apply_with(&encode_apply_with(&with).unwrap()).unwrap(), with);
	}
}

#[test]
fn a_size_key_without_a_window_fails_to_decode() {
	let values = HashMap::from([("duration".to_string(), Value::Duration(secs(60)))]);
	let bytes = encode_params(&Params::Named(Arc::new(values))).unwrap();
	assert!(decode_apply_with(&bytes).is_err());
}

#[test]
fn window_duration_rejects_a_missing_window_a_slots_size_and_a_session() {
	assert!(ApplyWith::default().window_duration().is_err());

	let count = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		drop: None,
		forget: None,
	};
	assert!(count.window_duration().is_err());

	let session = ApplyWith {
		windows: Windows::Single(
			WindowKind::Session {
				gap: secs(30),
			},
			None,
		),
		drop: None,
		forget: None,
	};
	assert!(session.window_duration().is_err());
}

#[test]
fn window_slots_rejects_a_missing_window_and_a_duration_size() {
	assert!(ApplyWith::default().window_slots().is_err());

	let duration = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(60)),
			},
			None,
		),
		drop: None,
		forget: None,
	};
	assert!(duration.window_slots().is_err());
}

#[test]
fn window_slide_reads_only_a_sliding_window_and_only_in_its_unit() {
	let by_time = ApplyWith {
		windows: Windows::Single(
			WindowKind::Sliding {
				size: WindowSize::Duration(secs(60)),
				slide: WindowSize::Duration(secs(15)),
			},
			None,
		),
		drop: None,
		forget: None,
	};
	let by_slots = ApplyWith {
		windows: Windows::Single(
			WindowKind::Sliding {
				size: WindowSize::Slots(10),
				slide: WindowSize::Slots(4),
			},
			None,
		),
		drop: None,
		forget: None,
	};
	let tumbling = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(60)),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	assert_eq!(by_time.window_slide_duration().unwrap(), Some(secs(15)));
	assert_eq!(by_slots.window_slide_slots().unwrap(), Some(4));
	assert!(by_time.window_slide_slots().is_err());
	assert!(by_slots.window_slide_duration().is_err());
	assert_eq!(tumbling.window_slide_duration().unwrap(), None);
	assert_eq!(tumbling.window_slide_slots().unwrap(), None);
}

#[test]
fn window_session_gap_reads_only_a_session_window() {
	let session = ApplyWith {
		windows: Windows::Single(
			WindowKind::Session {
				gap: secs(30),
			},
			None,
		),
		drop: None,
		forget: None,
	};
	let others = [
		WindowKind::Tumbling {
			size: WindowSize::Duration(secs(30)),
		},
		WindowKind::Sliding {
			size: WindowSize::Duration(secs(30)),
			slide: WindowSize::Duration(secs(10)),
		},
		WindowKind::Rolling {
			size: WindowSize::Duration(secs(30)),
			lag: None,
			pane: None,
			on_empty: OnEmpty::Remove,
		},
	];

	assert_eq!(session.window_session_gap(), Some(secs(30)));
	assert_eq!(ApplyWith::default().window_session_gap(), None);
	for kind in others {
		let name = kind.name();
		let with = ApplyWith {
			windows: Windows::Single(kind, None),
			drop: None,
			forget: None,
		};
		assert_eq!(with.window_session_gap(), None, "a {name} window has no session gap");
	}
}

#[test]
fn check_session_window_refuses_a_positive_immutable_span_only_on_a_session() {
	let with = |window: WindowKind, immutable: Option<WithSpan>| ApplyWith {
		windows: Windows::Single(window, immutable),
		drop: None,
		forget: None,
	};
	let session = WindowKind::Session {
		gap: secs(30),
	};
	let tumbling = WindowKind::Tumbling {
		size: WindowSize::Duration(secs(60)),
	};

	assert!(with(session.clone(), None).check_session_window().is_ok());
	assert!(with(session.clone(), Some(WithSpan::Duration(secs(0)))).check_session_window().is_ok());
	assert_eq!(
		with(session, Some(WithSpan::Duration(secs(1)))).check_session_window().unwrap_err().0.code,
		"FLOW_093"
	);
	assert!(with(tumbling, Some(WithSpan::Duration(secs(1)))).check_session_window().is_ok());
}

#[test]
fn check_session_window_refuses_a_zero_gap_and_a_slots_drop_only_on_a_session() {
	let session = |gap: Duration, drop_span: Option<WithSpan>| ApplyWith {
		windows: Windows::Single(
			WindowKind::Session {
				gap,
			},
			None,
		),
		drop: drop_span,
		forget: None,
	};
	let code = |with: ApplyWith| with.check_session_window().unwrap_err().0.code;

	assert!(session(secs(30), None).check_session_window().is_ok());
	assert!(session(secs(30), Some(WithSpan::Duration(secs(0)))).check_session_window().is_ok());
	assert!(session(secs(30), Some(WithSpan::Duration(secs(1)))).check_session_window().is_ok());
	assert_eq!(code(session(secs(0), None)), "FLOW_079");
	assert_eq!(code(session(secs(0), Some(WithSpan::Duration(secs(1))))), "FLOW_079", "the gap is checked first");
	assert_eq!(
		code(session(secs(30), Some(WithSpan::Slots(5)))),
		"FLOW_063",
		"a session seals by time, so a count drop is the wrong unit"
	);

	let tumbling = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(60)),
			},
			None,
		),
		drop: Some(WithSpan::Duration(secs(1))),
		forget: None,
	};
	assert!(tumbling.check_session_window().is_ok());
	assert!(ApplyWith::default().check_session_window().is_ok());
}

#[test]
fn reject_window_refuses_any_window() {
	assert!(ApplyWith::default().reject_window().is_ok());

	let windowed = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(60)),
			},
			None,
		),
		drop: None,
		forget: None,
	};
	assert!(windowed.reject_window().is_err());
}

#[test]
fn require_window_refuses_a_missing_window_and_another_kind() {
	assert!(ApplyWith::default().require_window("tumbling").is_err());

	let rolling = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(secs(60)),
				lag: None,
				pane: None,
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: None,
		forget: None,
	};
	assert!(rolling.require_window("tumbling").is_err());
	assert!(rolling.require_window("rolling").is_ok());
}

#[test]
fn drop_readers_refuse_the_other_unit() {
	let none = ApplyWith::default();
	assert_eq!(none.drop_duration().unwrap(), None);
	assert_eq!(none.drop_slots().unwrap(), None);

	let duration = ApplyWith {
		windows: Windows::NoWindow {
			immutable: None,
		},
		drop: Some(WithSpan::Duration(secs(30))),
		forget: None,
	};
	assert_eq!(duration.drop_duration().unwrap(), Some(secs(30)));
	assert!(duration.drop_slots().is_err());

	let count = ApplyWith {
		windows: Windows::NoWindow {
			immutable: None,
		},
		drop: Some(WithSpan::Slots(5)),
		forget: None,
	};
	assert_eq!(count.drop_slots().unwrap(), Some(5));
	assert!(count.drop_duration().is_err());
}

#[test]
fn a_rolling_pane_round_trips_through_the_create_buffer() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(secs(3600)),
				lag: Some(secs(5)),
				pane: Some(secs(1)),
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: None,
		forget: None,
	};
	assert_eq!(decode_apply_with(&encode_apply_with(&with).unwrap()).unwrap(), with);
}

#[test]
fn a_rolling_carry_round_trips_through_the_create_buffer_and_zero_never_encodes() {
	let with = |on_empty| ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(secs(60)),
				lag: None,
				pane: Some(secs(1)),
				on_empty,
			},
			None,
		),
		drop: None,
		forget: None,
	};
	for on_empty in [OnEmpty::Remove, OnEmpty::Carry] {
		assert_eq!(decode_apply_with(&encode_apply_with(&with(on_empty)).unwrap()).unwrap(), with(on_empty));
	}
	assert!(encode_apply_with(&with(OnEmpty::Zero)).is_err(), "a zero must never reach a guest");
}

#[test]
fn a_pane_on_a_window_that_is_not_rolling_fails_to_decode() {
	for (window, extra) in [
		("tumbling", ("duration", Value::Duration(secs(60)))),
		("sliding", ("duration", Value::Duration(secs(60)))),
		("session", ("gap", Value::Duration(secs(30)))),
	] {
		let mut values = HashMap::from([
			("window".to_string(), Value::Utf8(window.to_string())),
			("pane".to_string(), Value::Duration(secs(1))),
			(extra.0.to_string(), extra.1),
		]);
		if window == "sliding" {
			values.insert("slide".to_string(), Value::Duration(secs(30)));
		}
		let bytes = encode_params(&Params::Named(Arc::new(values))).unwrap();
		assert!(decode_apply_with(&bytes).is_err(), "pane must be rejected on {window}");
	}
}

#[test]
fn a_pane_without_a_window_fails_to_decode() {
	let values = HashMap::from([("pane".to_string(), Value::Duration(secs(1)))]);
	let bytes = encode_params(&Params::Named(Arc::new(values))).unwrap();
	assert!(decode_apply_with(&bytes).is_err());
}

#[test]
fn immutable_slots_refuses_a_duration_and_reads_slots() {
	let none = ApplyWith::default();
	assert_eq!(none.immutable_slots().unwrap(), None);

	let count = ApplyWith {
		windows: Windows::NoWindow {
			immutable: Some(WithSpan::Slots(4)),
		},
		drop: None,
		forget: None,
	};
	assert_eq!(count.immutable_slots().unwrap(), Some(4));

	let duration = ApplyWith {
		windows: Windows::NoWindow {
			immutable: Some(WithSpan::Duration(secs(4))),
		},
		drop: None,
		forget: None,
	};
	assert!(duration.immutable_slots().is_err());
}

#[test]
fn forget_round_trips_through_the_create_buffer() {
	let declared = ApplyWith {
		forget: Some(secs(3600)),
		..with(Some(20), None)
	};
	let bytes = encode_apply_with(&declared).unwrap();
	assert_eq!(decode_apply_with(&bytes).unwrap(), declared);
}

#[test]
fn effective_drop_is_the_drop_or_else_the_forget() {
	let forget_alone = ApplyWith {
		forget: Some(secs(60)),
		..with(None, None)
	};
	assert_eq!(forget_alone.effective_drop().unwrap(), Some(secs(60)));

	let drop_alone = with(Some(20), None);
	assert_eq!(drop_alone.effective_drop().unwrap(), Some(secs(20)));
	assert_eq!(drop_alone.forget, None);

	assert_eq!(with(None, None).effective_drop().unwrap(), None);

	let both = ApplyWith {
		forget: Some(secs(60)),
		..with(Some(20), None)
	};
	assert_eq!(both.effective_drop().unwrap(), Some(secs(20)));
	assert_eq!(both.forget, Some(secs(60)));
}

fn spans(left: Option<i64>, right: Option<i64>) -> Option<JoinSpans> {
	Some(JoinSpans {
		left: left.map(secs),
		right: right.map(secs),
	})
}

#[test]
fn a_join_forget_below_the_drop_of_its_side_is_refused_and_equal_is_accepted() {
	let join = |drop_span, forget| JoinWith {
		drop: drop_span,
		forget,
		..JoinWith::default()
	};

	let left_below = join(spans(Some(20), None), spans(Some(19), None)).check_forget().unwrap_err();
	assert_eq!(left_below.0.code, "FLOW_081");
	assert!(left_below.to_string().contains("must not be below drop"), "{left_below}");

	let right_below = join(spans(Some(5), Some(20)), spans(Some(60), Some(19))).check_forget().unwrap_err();
	assert_eq!(right_below.0.code, "FLOW_081");

	assert!(join(spans(Some(20), Some(30)), spans(Some(20), Some(30))).check_forget().is_ok());
	assert!(join(spans(Some(20), None), spans(None, Some(1))).check_forget().is_ok());
	assert!(join(spans(Some(20), Some(20)), None).check_forget().is_ok());
	assert!(join(None, spans(Some(1), Some(1))).check_forget().is_ok());
}

#[test]
fn a_lookup_forget_below_its_drop_is_refused_and_equal_is_accepted() {
	let lookup = |drop_span: Option<i64>, forget: Option<i64>| LookupWith {
		drop: drop_span.map(secs),
		forget: forget.map(secs),
		..LookupWith::default()
	};

	let below = lookup(Some(20), Some(19)).check_forget().unwrap_err();
	assert_eq!(below.0.code, "FLOW_081");
	assert!(below.to_string().contains("must not be below drop"), "{below}");

	assert!(lookup(Some(20), Some(20)).check_forget().is_ok());
	assert!(lookup(Some(20), None).check_forget().is_ok());
	assert!(lookup(None, Some(1)).check_forget().is_ok());
}

#[test]
fn the_effective_drop_of_a_join_side_falls_back_to_the_forget_of_that_side_only() {
	let forget_left_only = JoinWith {
		forget: spans(Some(60), None),
		..JoinWith::default()
	};
	assert_eq!(forget_left_only.effective_drop_left(), Some(secs(60)));
	assert_eq!(forget_left_only.effective_drop_right(), None);
	assert_eq!(forget_left_only.forget_left(), Some(secs(60)));
	assert_eq!(forget_left_only.forget_right(), None);

	let mixed = JoinWith {
		drop: spans(Some(20), None),
		forget: spans(Some(60), Some(90)),
		..JoinWith::default()
	};
	assert_eq!(mixed.effective_drop_left(), Some(secs(20)));
	assert_eq!(mixed.effective_drop_right(), Some(secs(90)));

	let drop_only = JoinWith {
		drop: spans(None, Some(20)),
		..JoinWith::default()
	};
	assert_eq!(drop_only.effective_drop_left(), None);
	assert_eq!(drop_only.effective_drop_right(), Some(secs(20)));
	assert_eq!(drop_only.forget_right(), None);

	let lookup = LookupWith {
		forget: Some(secs(60)),
		..LookupWith::default()
	};
	assert_eq!(lookup.effective_drop(), Some(secs(60)));
}

#[test]
fn check_forget_refuses_below_the_drop_and_accepts_equal() {
	let below = ApplyWith {
		forget: Some(secs(19)),
		..with(Some(20), None)
	};
	let err = below.check_forget().unwrap_err();
	assert!(err.to_string().contains("must not be below drop"), "{err}");

	let equal = ApplyWith {
		forget: Some(secs(20)),
		..with(Some(20), None)
	};
	assert!(equal.check_forget().is_ok());
	assert!(with(Some(20), None).check_forget().is_ok());
}

#[test]
fn reject_forget_refuses_only_a_declared_forget() {
	assert!(with(Some(20), None).reject_forget().is_ok());
	let declared = ApplyWith {
		forget: Some(secs(60)),
		..with(None, None)
	};
	let err = declared.reject_forget().unwrap_err();
	assert!(err.to_string().contains("takes no 'forget'"), "{err}");
}

fn tumbling_member(state: u64, seconds: i64, immutable: Option<WithSpan>) -> MemberWith {
	MemberWith {
		state: OperatorId(state),
		window: WindowKind::Tumbling {
			size: WindowSize::Duration(secs(seconds)),
		},
		immutable,
	}
}

#[test]
fn a_member_list_round_trips_through_the_create_buffer() {
	// A member must never lose its state id, size or immutable span, nor its place in the list.
	let with = ApplyWith {
		windows: Windows::Members(vec![
			tumbling_member(11, 1, None),
			tumbling_member(12, 60, Some(WithSpan::Duration(secs(5)))),
			tumbling_member(13, 3600, None),
		]),
		drop: Some(WithSpan::Duration(secs(30))),
		forget: Some(secs(7200)),
	};
	let bytes = encode_apply_with(&with).unwrap();
	assert_eq!(decode_apply_with(&bytes).unwrap(), with);
}

#[test]
fn window_keys_next_to_members_are_rejected() {
	// Otherwise a node claims a single window and members at once, and one of them is silently lost.
	let members = encode_apply_with(&ApplyWith {
		windows: Windows::Members(vec![tumbling_member(11, 1, None)]),
		..ApplyWith::default()
	})
	.unwrap();
	let Params::Named(decoded) = decode_params(&members).unwrap() else {
		panic!("apply with must encode as named params");
	};
	for (key, value) in [
		("window", Value::Utf8("tumbling".to_string())),
		("duration", Value::Duration(secs(60))),
		("immutable", Value::Duration(secs(5))),
	] {
		let mut values = HashMap::clone(&decoded);
		values.insert(key.to_string(), value);
		let bytes = encode_params(&Params::Named(Arc::new(values))).unwrap();
		assert!(decode_apply_with(&bytes).is_err(), "{key} must be rejected next to members");
	}
	assert!(decode_apply_with(&members).is_ok());
}
