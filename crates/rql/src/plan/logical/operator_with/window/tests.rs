// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_rql_frontend::{
	ast::{ast::Ast, parse_str},
	bump::Bump,
};

use super::*;

fn parse_window_config(source: &str) -> Result<ParsedConfig, ValueError> {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from(source);
	let statements = parse_str(&bump, &shared_source).unwrap();
	let Some(Ast::Window(window)) = statements[0].nodes.first() else {
		panic!("not window")
	};
	Compiler::parse_config(window.with.as_ref(), window.token.fragment.to_owned())
}

#[test]
fn a_rejected_key_points_at_that_key() {
	let parsed = parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, lag: 30s }"#).unwrap();

	let err = Compiler::<'static>::build_window_kind(AstWindowKind::Tumbling, &parsed).unwrap_err();
	assert_eq!(err.fragment.text(), "30s", "the offending lag value is what the author must remove");
}

#[test]
fn a_missing_measure_points_at_the_window() {
	let parsed = parse_window_config(r#"window tumbling { count(*) } with { drop: 1s }"#).unwrap();

	let err = Compiler::<'static>::build_window_kind(AstWindowKind::Tumbling, &parsed).unwrap_err();
	assert_eq!(err.fragment.text(), "window", "the window token is the fallback span");
}

#[test]
fn a_slide_outside_a_sliding_window_is_rejected() {
	for (source, kind, span) in [
		(r#"window tumbling { count(*) } with { duration: 5m, slide: 1m }"#, AstWindowKind::Tumbling, "1m"),
		(r#"window rolling { count(*) } with { duration: 5m, slide: 1m }"#, AstWindowKind::Rolling, "1m"),
		(r#"window session { count(*) } with { gap: 5m, slide: 1m }"#, AstWindowKind::Session, "1m"),
	] {
		let parsed = parse_window_config(source).unwrap();
		let err = Compiler::<'static>::build_window_kind(kind, &parsed)
			.expect_err(&format!("a slide outside a sliding window must be refused: {source}"));
		assert!(
			err.message.contains("slide is only supported for sliding windows"),
			"wrong guard fired for: {source}"
		);
		assert_eq!(err.fragment.text(), span, "the slide is what the author must remove: {source}");
	}
}

#[test]
fn a_gap_outside_a_session_window_is_rejected() {
	for (source, kind) in [
		(r#"window tumbling { count(*) } with { duration: 5m, gap: 1m }"#, AstWindowKind::Tumbling),
		(r#"window sliding { count(*) } with { duration: 5m, slide: 1m, gap: 1m }"#, AstWindowKind::Sliding),
		(r#"window rolling { count(*) } with { duration: 5m, gap: 1m }"#, AstWindowKind::Rolling),
	] {
		let parsed = parse_window_config(source).unwrap();
		let err = Compiler::<'static>::build_window_kind(kind, &parsed)
			.expect_err(&format!("a gap outside a session window must be refused: {source}"));
		assert!(
			err.message.contains("gap is only supported for session windows"),
			"wrong guard fired for: {source}"
		);
		assert_eq!(err.fragment.text(), "1m", "the gap is what the author must remove: {source}");
	}
}

#[test]
fn a_pane_outside_a_rolling_window_is_rejected() {
	for kind in [AstWindowKind::Tumbling, AstWindowKind::Sliding, AstWindowKind::Session] {
		let mut parsed =
			parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, lag: 1m }"#).unwrap();
		parsed.pane = parsed.lag.take();

		let err = Compiler::<'static>::build_window_kind(kind, &parsed)
			.expect_err(&format!("a pane outside a rolling window must be refused: {kind:?}"));
		assert!(
			err.message.contains("pane is only supported for rolling windows"),
			"wrong guard fired for {kind:?}"
		);
		assert_eq!(err.fragment.text(), "1m", "the pane is what the author must remove: {kind:?}");
	}
}

#[test]
fn a_slide_at_least_as_large_as_the_window_is_rejected() {
	for source in [
		r#"window sliding { count(*) } with { duration: 1m, slide: 5m }"#,
		r#"window sliding { count(*) } with { duration: 1m, slide: 1m }"#,
	] {
		let parsed = parse_window_config(source).unwrap();
		let err = Compiler::<'static>::build_window_kind(AstWindowKind::Sliding, &parsed)
			.expect_err(&format!("a non-overlapping slide must be rejected: {source}"));
		assert_eq!(err.diagnostic().code, "WINDOW_003", "wrong diagnostic for: {source}");
	}
}

#[test]
fn a_zero_slide_is_rejected_before_it_can_divide_by_zero() {
	for (source, code) in [(r#"window sliding { count(*) } with { duration: 5m, slide: 0s }"#, "AST_005")] {
		let err = match parse_window_config(source) {
			Err(err) => err,
			Ok(parsed) => Compiler::<'static>::build_window_kind(AstWindowKind::Sliding, &parsed)
				.expect_err(&format!("a zero slide divides by zero and must be refused: {source}")),
		};
		assert_eq!(err.diagnostic().code, code, "wrong diagnostic for: {source}");
	}
}

#[test]
fn a_zero_slide_is_not_reported_as_a_slide_that_is_too_large() {
	for source in [r#"window sliding { count(*) } with { duration: 5m, slide: 0s }"#] {
		let err = match parse_window_config(source) {
			Err(err) => err,
			Ok(parsed) => {
				Compiler::<'static>::build_window_kind(AstWindowKind::Sliding, &parsed).unwrap_err()
			}
		};
		assert_ne!(
			err.diagnostic().code,
			"WINDOW_003",
			"a zero slide is not a slide that is too large: {source}"
		);
	}
}

#[test]
fn a_rejected_slide_points_at_the_slide_value() {
	let parsed = parse_window_config(r#"window sliding { count(*) } with { duration: 1m, slide: 5m }"#).unwrap();

	let err = Compiler::<'static>::build_window_kind(AstWindowKind::Sliding, &parsed).unwrap_err();
	assert_eq!(err.fragment.text(), "5m", "the offending slide value is what the author must reduce");
}

#[test]
fn an_overlapping_slide_is_still_accepted() {
	let parsed = parse_window_config(r#"window sliding { count(*) } with { duration: 5m, slide: 1m }"#).unwrap();

	let kind = Compiler::<'static>::build_window_kind(AstWindowKind::Sliding, &parsed)
		.expect("a slide smaller than the size is the overlapping case sliding exists for");
	assert!(matches!(kind, WindowKind::Sliding { .. }));
}

#[test]
fn immutable_true_resolves_to_zero_duration() {
	let parsed = parse_window_config(
		r#"window tumbling { count(*) } with { duration: 5m, drop: 20s, immutable: true }"#,
	)
	.unwrap();
	assert_eq!(Declared::value_of(&parsed.immutable), Some(Duration::zero()));
}

#[test]
fn immutable_false_resolves_to_absent() {
	let parsed = parse_window_config(
		r#"window tumbling { count(*) } with { duration: 5m, drop: 20s, immutable: false }"#,
	)
	.unwrap();
	assert!(Declared::value_of(&parsed.immutable).is_none());
}

#[test]
fn immutable_duration_literal_is_still_accepted() {
	let parsed =
		parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, drop: 20s, immutable: 15s }"#)
			.unwrap();
	assert_eq!(Declared::value_of(&parsed.immutable), Some(Duration::from_seconds(15).unwrap()));
}

#[test]
fn immutable_true_is_always_smaller_than_a_positive_drop() {
	let parsed = parse_window_config(
		r#"window tumbling { count(*) } with { duration: 5m, drop: 20s, immutable: true }"#,
	)
	.unwrap();
	Compiler::<'static>::reject_immutable_not_smaller_than_drop(&parsed)
		.expect("zero immutable is always smaller than a positive drop");
}

#[test]
fn immutable_without_drop_is_accepted() {
	let parsed =
		parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, immutable: 15s }"#).unwrap();
	Compiler::<'static>::reject_immutable_not_smaller_than_drop(&parsed)
		.expect("no declared drop means no drop bound to violate");
}

#[test]
fn immutable_below_window_duration_is_accepted() {
	let parsed =
		parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, immutable: 4m }"#).unwrap();
	let kind = Compiler::<'static>::build_window_kind(AstWindowKind::Tumbling, &parsed).unwrap();
	Compiler::<'static>::reject_immutable_not_smaller_than_window(&parsed, &kind)
		.expect("an immutable short of the window duration can still fold something before it closes");
}

#[test]
fn immutable_at_window_duration_is_rejected() {
	let parsed =
		parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, immutable: 5m }"#).unwrap();
	let kind = Compiler::<'static>::build_window_kind(AstWindowKind::Tumbling, &parsed).unwrap();
	let err = Compiler::<'static>::reject_immutable_not_smaller_than_window(&parsed, &kind).unwrap_err();
	assert_eq!(err.fragment.text(), "5m", "the offending immutable value is what the author must lower");
}

#[test]
fn immutable_above_window_duration_is_rejected() {
	let parsed =
		parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, immutable: 6m }"#).unwrap();
	let kind = Compiler::<'static>::build_window_kind(AstWindowKind::Tumbling, &parsed).unwrap();
	Compiler::<'static>::reject_immutable_not_smaller_than_window(&parsed, &kind)
		.expect_err("an immutable wider than the window duration can never fire, so it must be rejected");
}

#[test]
fn immutable_below_session_gap_is_accepted() {
	let parsed = parse_window_config(r#"window session { count(*) } with { gap: 5m, immutable: 4m }"#).unwrap();
	let kind = Compiler::<'static>::build_window_kind(AstWindowKind::Session, &parsed).unwrap();
	Compiler::<'static>::reject_immutable_not_smaller_than_window(&parsed, &kind)
		.expect("session windows must bound immutable against the gap, not a nonexistent duration");
}

#[test]
fn immutable_at_session_gap_is_rejected() {
	let parsed = parse_window_config(r#"window session { count(*) } with { gap: 5m, immutable: 5m }"#).unwrap();
	let kind = Compiler::<'static>::build_window_kind(AstWindowKind::Session, &parsed).unwrap();
	Compiler::<'static>::reject_immutable_not_smaller_than_window(&parsed, &kind)
		.expect_err("an immutable at the session gap can never fire either");
}

#[test]
fn unknown_with_key_still_rejected() {
	assert!(parse_window_config(r#"window tumbling { count(*) } with { bogus: 1 }"#).is_err());
	assert!(
		parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, state_cache_size: 4096 }"#)
			.is_err(),
		"state_cache_size was removed and must not be silently accepted"
	);
	assert!(
		parse_window_config(
			r#"window tumbling { count(*) } with { duration: 5m, internal_state_cache_size: 512 }"#
		)
		.is_err(),
		"internal_state_cache_size was removed and must not be silently accepted"
	);

	assert!(
		parse_window_config(r#"window tumbling { count(*) } with { duration: 5m, seal: 30s }"#).is_err(),
		"seal was renamed to drop and must not be silently accepted"
	);
	assert!(
		parse_window_config(r#"window tumbling { count(*) } with { interval: 5m }"#).is_err(),
		"interval was renamed to duration and must not be silently accepted"
	);
}

fn build_rolling(source: &str) -> Result<WindowKind, ValueError> {
	let parsed = parse_window_config(source)?;
	Compiler::<'static>::build_window_kind(AstWindowKind::Rolling, &parsed)
}

#[test]
fn a_duration_rolling_window_without_a_pane_is_rejected() {
	let err = build_rolling(r#"window rolling { count(*) } with { duration: 1h }"#)
		.expect_err("a rolling window without a pane has no bound on its panes");
	assert_eq!(err.fragment.text(), "1h", "the duration is the setting that lacks its pane");
	assert_eq!(err.diagnostic().code, "WINDOW_011");
}

#[test]
fn a_pane_larger_than_the_window_is_rejected() {
	let err = build_rolling(r#"window rolling { count(*) } with { duration: 1m, pane: 2m }"#)
		.expect_err("a pane wider than the window must be refused");
	assert_eq!(err.fragment.text(), "2m", "the pane is what the author must change");
	assert_eq!(err.diagnostic().code, "WINDOW_012");
}

#[test]
fn a_pane_that_does_not_divide_the_window_is_rejected() {
	let err = build_rolling(r#"window rolling { count(*) } with { duration: 3m, pane: 2m }"#)
		.expect_err("a pane that does not divide the window must be refused");
	assert_eq!(err.fragment.text(), "2m", "the pane is what the author must change");
	assert_eq!(err.diagnostic().code, "WINDOW_013");
}

#[test]
fn a_pane_that_divides_the_window_is_accepted_and_carried() {
	for (source, pane) in [
		(r#"window rolling { count(*) } with { duration: 3m, pane: 1m }"#, Duration::from_minutes(1).unwrap()),
		(r#"window rolling { count(*) } with { duration: 3m, pane: 3m }"#, Duration::from_minutes(3).unwrap()),
		(
			r#"window rolling { count(*) } with { duration: 1d, pane: 24m }"#,
			Duration::from_minutes(24).unwrap(),
		),
		(
			r#"window rolling { count(*) } with { duration: 1h, pane: 60s }"#,
			Duration::from_seconds(60).unwrap(),
		),
	] {
		let kind = build_rolling(source).unwrap_or_else(|err| panic!("{source} must be accepted: {err}"));
		let WindowKind::Rolling {
			pane: carried,
			..
		} = kind
		else {
			panic!("not a rolling kind: {source}")
		};
		assert_eq!(carried, Some(pane), "the declared pane must reach the kind: {source}");
	}
}

#[test]
fn a_zero_pane_is_rejected_before_it_can_divide_by_zero() {
	assert!(
		parse_window_config(r#"window rolling { count(*) } with { duration: 1h, pane: 0s }"#).is_err(),
		"a zero pane must be refused at parse"
	);
}

fn on_empty_of(source: &str) -> OnEmpty {
	let WindowKind::Rolling {
		on_empty,
		..
	} = build_rolling(source).unwrap_or_else(|err| panic!("{source} must be accepted: {err}"))
	else {
		panic!("not a rolling kind: {source}")
	};
	on_empty
}

#[test]
fn an_on_empty_action_reaches_the_rolling_kind_and_its_absence_means_remove() {
	let base = "window rolling { count(*) } with { duration: 1m, pane: 1s";
	assert_eq!(on_empty_of(&format!("{base}, on: {{ empty: zero }} }}")), OnEmpty::Zero);
	assert_eq!(on_empty_of(&format!("{base}, on: {{ empty: remove }} }}")), OnEmpty::Remove);
	assert_eq!(on_empty_of(&format!("{base} }}")), OnEmpty::Remove);
}

#[test]
fn an_on_action_outside_a_rolling_window_is_rejected() {
	for (source, kind) in [
		(r#"window tumbling { count(*) } with { duration: 1m, on: { empty: zero } }"#, AstWindowKind::Tumbling),
		(
			r#"window sliding { count(*) } with { duration: 1m, slide: 10s, on: { empty: zero } }"#,
			AstWindowKind::Sliding,
		),
		(r#"window session { count(*) } with { gap: 1m, on: { empty: zero } }"#, AstWindowKind::Session),
	] {
		let parsed = parse_window_config(source).unwrap_or_else(|err| panic!("{source} must parse: {err}"));
		let err = Compiler::<'static>::build_window_kind(kind, &parsed)
			.expect_err(&format!("on outside a rolling window must be refused: {source}"));
		assert!(
			err.message.contains("on is only supported for rolling windows"),
			"the refusal must name the rolling restriction: {source}"
		);
	}
}

#[test]
fn an_unknown_on_condition_or_action_is_rejected() {
	let base = "window rolling { count(*) } with { duration: 1m, pane: 1s, on: ";
	for (on, expected, fragment) in [
		("{ full: zero }", "the condition empty", "full"),
		("{ empty: drop }", "the empty action zero or remove", "drop"),
		("{ empty: 0 }", "the empty action zero or remove", "0"),
		("zero", "a block of conditions such as { empty: zero }", "on"),
	] {
		let source = format!("{base}{on} }}");
		let err = build_rolling(&source).expect_err(&format!("{source} must be refused"));
		assert!(err.message.contains(expected), "{source}: {}", err.message);
		assert_eq!(err.fragment.text(), fragment, "{source} must point at the bad word");
	}
}
