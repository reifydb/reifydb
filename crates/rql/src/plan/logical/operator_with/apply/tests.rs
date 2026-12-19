// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowSize},
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_rql_frontend::{
	ast::{ast::Ast, parse_str},
	bump::Bump,
};
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::plan::logical::Compiler;

fn apply_with(source: &str) -> Result<ApplyWith, ValueError> {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from(source);
	let statements = parse_str(&bump, &shared_source)?;
	let Some(Ast::Apply(apply)) = statements[0].nodes.first() else {
		panic!("not apply")
	};
	Compiler::compile_apply_with(apply.with.as_ref())
}

fn seconds(n: i64) -> Option<WithSpan> {
	Some(WithSpan::Duration(Duration::from_seconds(n).unwrap()))
}

#[test]
fn drop_and_immutable_parse_as_durations() {
	assert_eq!(
		apply_with("apply op { } with { drop: 30s, immutable: 10s }").unwrap(),
		ApplyWith {
			windows: Windows::NoWindow {
				immutable: seconds(10)
			},
			drop: seconds(30),
			forget: None,
		}
	);
}

#[test]
fn an_integer_drop_parses_as_a_slot_count() {
	assert_eq!(apply_with("apply op { } with { drop: 150 }").unwrap().drop, Some(WithSpan::Slots(150)));
}

#[test]
fn forget_parses_as_a_duration() {
	assert_eq!(
		apply_with("apply op { } with { drop: 30s, forget: 1h }").unwrap(),
		ApplyWith {
			windows: Windows::NoWindow {
				immutable: None
			},
			drop: seconds(30),
			forget: Some(Duration::from_hours(1).unwrap()),
		}
	);
	assert_eq!(apply_with("apply op { } with { forget: 0s }").unwrap().forget, Some(Duration::zero()));
}

#[test]
fn drop_alone_and_forget_alone_fill_only_their_own_field() {
	let drop_only = apply_with("apply op { } with { drop: 30s }").unwrap();
	assert_eq!(drop_only.drop, seconds(30));
	assert_eq!(drop_only.forget, None);

	let forget_only = apply_with("apply op { } with { forget: 1h }").unwrap();
	assert_eq!(forget_only.drop, None);
	assert_eq!(forget_only.forget, Some(Duration::from_hours(1).unwrap()));
}

#[test]
fn a_slots_forget_is_rejected() {
	assert!(apply_with("apply op { } with { forget: 150 }").is_err());
}

#[test]
fn forget_below_drop_is_rejected() {
	assert!(apply_with("apply op { } with { drop: 30s, forget: 10s }").is_err());
	assert!(apply_with("apply op { } with { drop: 30s, forget: 30s }").is_ok());
}

#[test]
fn keys_nothing_reads_are_rejected() {
	for source in [
		"apply op { } with { ttl: 1h }",
		"apply op { } with { duration: 1m }",
		"apply op { } with { window: 1m }",
	] {
		assert!(apply_with(source).is_err(), "must be rejected: {source}");
	}
}

#[test]
fn immutable_not_smaller_than_drop_is_rejected() {
	for source in [
		"apply op { } with { drop: 30s, immutable: 30s }",
		"apply op { } with { drop: 30s, immutable: 40s }",
		"apply op { } with { drop: 150, immutable: 150 }",
	] {
		assert!(apply_with(source).is_err(), "must be rejected: {source}");
	}
}

#[test]
fn immutable_in_a_different_unit_than_drop_is_rejected() {
	for source in
		["apply op { } with { drop: 30s, immutable: 10 }", "apply op { } with { drop: 150, immutable: 10s }"]
	{
		assert!(apply_with(source).is_err(), "must be rejected: {source}");
	}
}

#[test]
fn immutable_true_reads_as_zero_in_the_unit_of_drop() {
	assert_eq!(
		apply_with("apply op { } with { drop: 30s, immutable: true }").unwrap().windows,
		Windows::NoWindow {
			immutable: seconds(0)
		}
	);
	assert_eq!(
		apply_with("apply op { } with { drop: 150, immutable: true }").unwrap().windows,
		Windows::NoWindow {
			immutable: Some(WithSpan::Slots(0))
		}
	);
	assert_eq!(
		apply_with("apply op { } with { immutable: true }").unwrap().windows,
		Windows::NoWindow {
			immutable: seconds(0)
		}
	);
}

#[test]
fn immutable_false_reads_as_absent() {
	assert_eq!(
		apply_with("apply op { } with { drop: 30s, immutable: false }").unwrap().windows,
		Windows::NoWindow {
			immutable: None
		}
	);
}

#[test]
fn no_with_block_leaves_every_setting_absent() {
	assert_eq!(apply_with("apply op { }").unwrap(), ApplyWith::default());
}

#[test]
fn a_tumbling_window_parses_into_apply_with() {
	assert_eq!(
		apply_with("apply op { } with { window: tumbling, duration: 1m, drop: 30s }").unwrap().windows,
		Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(Duration::from_minutes(1).unwrap()),
			},
			None
		)
	);
}

#[test]
fn a_window_key_without_window_fails() {
	for source in [
		"apply op { } with { duration: 1m }",
		"apply op { } with { slots: 1 }",
		"apply op { } with { slide: 30s }",
		"apply op { } with { gap: 1m }",
		"apply op { } with { lag: 30s }",
	] {
		assert!(apply_with(source).is_err(), "must be rejected: {source}");
	}
}

#[test]
fn a_unit_mix_fails() {
	for source in [
		"apply op { } with { window: tumbling, slots: 1, drop: 30s }",
		"apply op { } with { window: tumbling, duration: 1m, drop: 150 }",
		"apply op { } with { window: tumbling, duration: 1m, immutable: 150 }",
	] {
		assert!(apply_with(source).is_err(), "must be rejected: {source}");
	}
}

#[test]
fn immutable_not_smaller_than_the_window_fails() {
	assert!(apply_with("apply op { } with { window: tumbling, duration: 1m, immutable: 1m }").is_err());
}

#[test]
fn slot_immutable_not_smaller_than_the_window_fails() {
	assert!(apply_with("apply op { } with { window: tumbling, slots: 4, immutable: 4 }").is_err());
}

#[test]
fn a_key_the_kind_ignores_fails() {
	for source in [
		"apply op { } with { window: tumbling, duration: 1m, slide: 30s }",
		"apply op { } with { window: tumbling, duration: 1m, gap: 30s }",
		"apply op { } with { window: session, gap: 1m, duration: 30s }",
	] {
		assert!(apply_with(source).is_err(), "must be rejected: {source}");
	}
}

#[test]
fn immutable_true_takes_the_window_size_unit() {
	assert_eq!(
		apply_with("apply op { } with { window: tumbling, duration: 1m, immutable: true }").unwrap().windows,
		Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(Duration::from_minutes(1).unwrap()),
			},
			seconds(0)
		)
	);
	assert_eq!(
		apply_with("apply op { } with { window: tumbling, slots: 4, immutable: true }").unwrap().windows,
		Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(4),
			},
			Some(WithSpan::Slots(0))
		)
	);
}

#[test]
fn pane_parses_on_a_rolling_window() {
	assert_eq!(
		apply_with("apply op { } with { window: rolling, duration: 1h, pane: 1s }").unwrap().windows,
		Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(Duration::from_hours(1).unwrap()),
				lag: None,
				pane: Some(Duration::from_seconds(1).unwrap()),
				on_empty: OnEmpty::Remove,
			},
			None
		)
	);
}

#[test]
fn pane_on_a_window_that_is_not_rolling_fails() {
	for source in [
		"apply op { } with { window: tumbling, duration: 1m, pane: 1s }",
		"apply op { } with { window: sliding, duration: 1m, slide: 30s, pane: 1s }",
		"apply op { } with { window: session, gap: 1m, pane: 1s }",
		"apply op { } with { pane: 1s }",
	] {
		assert!(apply_with(source).is_err(), "must be rejected: {source}");
	}
}

#[test]
fn pane_on_a_slot_sized_rolling_window_fails() {
	assert!(apply_with("apply op { } with { window: rolling, slots: 4, pane: 1s }").is_err());
}

#[test]
fn a_zero_pane_fails() {
	assert!(apply_with("apply op { } with { window: rolling, duration: 1h, pane: 0s }").is_err());
}

#[test]
fn pane_wider_than_immutable_fails() {
	let err = apply_with("apply op { } with { window: rolling, duration: 1h, pane: 10s, immutable: 1s }")
		.expect_err("must be rejected")
		.to_string();
	assert!(err.contains("expected a key the rolling window reads, got immutable"), "got: {err}");
}

#[test]
fn lag_parses_on_a_rolling_window() {
	assert_eq!(
		apply_with("apply op { } with { window: rolling, duration: 1h, pane: 1s, lag: 30s }").unwrap().windows,
		Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(Duration::from_hours(1).unwrap()),
				lag: Some(Duration::from_seconds(30).unwrap()),
				pane: Some(Duration::from_seconds(1).unwrap()),
				on_empty: OnEmpty::Remove,
			},
			None
		)
	);
}

#[test]
fn a_rolling_apply_window_follows_the_shared_pane_rules() {
	for (source, code) in [
		("apply op { } with { window: rolling, duration: 1h }", "WINDOW_011"),
		("apply op { } with { window: rolling, duration: 1m, pane: 2m }", "WINDOW_012"),
		("apply op { } with { window: rolling, duration: 3m, pane: 2m }", "WINDOW_013"),
	] {
		let err = apply_with(source).expect_err(&format!("must be rejected: {source}"));
		assert_eq!(err.diagnostic().code, code, "wrong diagnostic for: {source}");
	}
}

#[test]
fn an_apply_rolling_window_carries_on_empty_only_when_asked() {
	let on_empty = |source: &str| match apply_with(source).unwrap().windows {
		Windows::Single(
			WindowKind::Rolling {
				on_empty,
				..
			},
			_,
		) => on_empty,
		other => panic!("not a rolling kind: {other:?}"),
	};
	let base = "apply op { } with { window: rolling, duration: 1m, pane: 1s";
	assert_eq!(on_empty(&format!("{base}, on: {{ empty: carry }} }}")), OnEmpty::Carry);
	assert_eq!(on_empty(&format!("{base}, on: {{ empty: remove }} }}")), OnEmpty::Remove);
	assert_eq!(on_empty(&format!("{base} }}")), OnEmpty::Remove);
}

#[test]
fn an_apply_refuses_zero_and_an_on_outside_a_rolling_window() {
	for (source, expected) in [
		(
			"apply op { } with { window: rolling, duration: 1m, pane: 1s, on: { empty: zero } }",
			"the empty action carry or remove",
		),
		(
			"apply op { } with { window: tumbling, duration: 1m, on: { empty: carry } }",
			"a key the tumbling window reads",
		),
		("apply op { } with { on: { empty: carry } }", "window before"),
	] {
		let err = apply_with(source).expect_err(&format!("{source} must be refused"));
		assert!(err.message.contains(expected), "{source}: {}", err.message);
	}
}
