// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	operator_with::{Emit, JoinWith},
	sort::SortDirection,
};
use reifydb_rql_frontend::{
	ast::{
		ast::{Ast, query::AstJoin},
		parse_str,
	},
	bump::Bump,
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::TIME_COLUMN_NAME, duration::Duration},
};

use crate::plan::logical::Compiler;

fn join_with(source: &str) -> Result<JoinWith, ValueError> {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from(source);
	let statements = parse_str(&bump, &shared_source)?;
	let Some(Ast::Join(join)) = statements[0].nodes.first() else {
		panic!("not join")
	};
	let (AstJoin::InnerJoin {
		with,
		alias,
		..
	}
	| AstJoin::LeftJoin {
		with,
		alias,
		..
	}
	| AstJoin::NaturalJoin {
		with,
		alias,
		..
	}) = &**join;
	Compiler::compile_join_with(with.as_ref(), alias)
}

fn join(clause: &str) -> String {
	format!("inner join {{ from orders }} as o using (id, o.user_id) with {{ {clause} }}")
}

fn parse_inner(source: &str) -> (Emit, Option<Vec<(String, SortDirection)>>) {
	let with = join_with(source).unwrap();
	let pick = with
		.pick
		.map(|pick| pick.keys.into_iter().map(|key| (key.column.text().to_string(), key.direction)).collect());
	(with.emit, pick)
}

fn parse_err(source: &str) -> String {
	join_with(source).expect_err("must be rejected").to_string()
}

fn hours(n: i64) -> Duration {
	Duration::from_hours(n).unwrap()
}

#[test]
fn test_inner_join_with_ttl_both_sides() {
	let with = join_with(&join("forget: { left: 1h, right: 2d }")).unwrap();
	let forget = with.forget.expect("expected forget block");
	assert_eq!(forget.left.expect("left side present"), hours(1));
	assert_eq!(forget.right.expect("right side present"), hours(48));
}

#[test]
fn test_inner_join_with_ttl_only_left() {
	let with = join_with(&join("forget: { left: 10m }")).unwrap();
	let forget = with.forget.expect("expected forget block");
	assert_eq!(forget.left.expect("left present"), Duration::from_minutes(10).unwrap());
	assert!(forget.right.is_none(), "right side must be absent when only left is given");
}

#[test]
fn test_left_join_with_ttl_only_right() {
	let with = join_with("left join { from orders } as o using (id, o.user_id) with { forget: { right: 1d } }")
		.unwrap();
	let forget = with.forget.expect("expected forget block");
	assert!(forget.left.is_none());
	assert_eq!(forget.right.unwrap(), hours(24));
}

#[test]
fn a_join_parses_drop_and_forget_independently_per_side() {
	let with = join_with(&join("drop: { right: 10m }, forget: { left: 1h }")).unwrap();
	let drop_spans = with.drop.clone().expect("drop block present");
	let forget = with.forget.clone().expect("forget block present");
	assert_eq!(drop_spans.left, None);
	assert_eq!(drop_spans.right, Some(Duration::from_minutes(10).unwrap()));
	assert_eq!(forget.left, Some(hours(1)));
	assert_eq!(forget.right, None);
	assert_eq!(with.effective_drop_left(), Some(hours(1)), "a side without drop must cut at its forget");
	assert_eq!(with.effective_drop_right(), Some(Duration::from_minutes(10).unwrap()));

	let drop_only = join_with(&join("drop: { left: 5m }")).unwrap();
	assert!(drop_only.forget.is_none(), "a drop alone must never free stored rows");
	let forget_only = join_with(&join("forget: { left: 5m }")).unwrap();
	assert!(forget_only.drop.is_none(), "a forget alone must leave the drop block unset");
}

#[test]
fn a_join_forget_below_the_drop_of_its_side_is_refused_at_the_forget_key() {
	for clause in [
		"drop: { left: 1h }, forget: { left: 10m }",
		"forget: { right: 10m }, drop: { right: 1h }",
		"drop: { left: 1m, right: 1h }, forget: { left: 1h, right: 10m }",
	] {
		let err = join_with(&join(clause)).expect_err(&format!("must be refused: {clause}"));
		assert_eq!(err.code, "FLOW_081", "wrong diagnostic for: {clause}");
		assert_eq!(err.fragment.text(), "forget", "wrong span for: {clause}");
	}
	assert!(join_with(&join("drop: { left: 1h }, forget: { left: 1h }")).is_ok(), "equal must pass");
	assert!(
		join_with(&join("drop: { left: 1h }, forget: { right: 10m }")).is_ok(),
		"the check is per side, so a short forget on the other side must pass"
	);
}

#[test]
fn test_join_with_ttl_empty_body_rejected() {
	assert!(join_with(&join("forget: { }")).is_err(), "expected error for empty join forget body");
}

#[test]
fn test_join_with_old_single_ttl_shorthand_rejected() {
	assert!(
		join_with(&join("forget: 1h")).is_err(),
		"expected error for legacy shorthand: forget on join now requires explicit 'left'/'right' keys"
	);
}

#[test]
fn test_join_with_unknown_side_key_rejected() {
	assert!(
		join_with(&join("forget: { middle: 1h }")).is_err(),
		"expected error for unknown side key in join forget"
	);
}

#[test]
fn test_join_with_ttl_and_emit() {
	let with = join_with(&join("forget: { left: 5m }, emit: false")).unwrap();
	assert_eq!(with.emit, Emit::Off, "emit should still parse alongside per-side forget");
	let forget = with.forget.expect("expected forget");
	assert!(forget.left.is_some());
	assert!(forget.right.is_none());
}

#[test]
fn test_join_with_latest_flag() {
	let (emit, pick) = parse_inner(&join("emit: false, latest: true, forget: { left: 10s }"));
	assert_eq!(emit, Emit::Off, "emit must parse alongside latest");
	assert_eq!(
		pick,
		Some(vec![(TIME_COLUMN_NAME.to_string(), SortDirection::Desc)]),
		"latest: true must pick by #time"
	);
}

#[test]
fn test_join_latest_defaults_false() {
	let (_, pick) = parse_inner("inner join { from orders } as o using (id, o.user_id)");
	assert_eq!(pick, None, "a join with no with clause must not pick");
}

#[test]
fn test_join_latest_defaults_each_column_to_descending() {
	let (_, pick) = parse_inner(&join("latest: { o.total }"));
	assert_eq!(pick, Some(vec![("total".to_string(), SortDirection::Desc)]));
}

#[test]
fn test_join_earliest_defaults_each_column_to_ascending() {
	let (_, pick) = parse_inner(&join("earliest: { o.total }"));
	assert_eq!(pick, Some(vec![("total".to_string(), SortDirection::Asc)]));
}

#[test]
fn test_join_pick_mixes_directions_across_columns() {
	let (_, pick) = parse_inner(&join("latest: { o.total, o.seq: asc }"));
	assert_eq!(
		pick,
		Some(vec![("total".to_string(), SortDirection::Desc), ("seq".to_string(), SortDirection::Asc),]),
		"an explicit direction must override the keyword default, and only for its own column"
	);
}

#[test]
fn test_join_pick_binds_four_columns_in_written_order() {
	let (_, pick) = parse_inner(&join("earliest: { o.a, o.b: desc, o.c, o.d: desc }"));
	assert_eq!(
		pick,
		Some(vec![
			("a".to_string(), SortDirection::Asc),
			("b".to_string(), SortDirection::Desc),
			("c".to_string(), SortDirection::Asc),
			("d".to_string(), SortDirection::Desc),
		]),
		"lexicographic order is written order, and each column keeps its own direction"
	);
}

#[test]
fn test_join_explicit_direction_equals_the_mirrored_keyword() {
	let (_, explicit) = parse_inner(&join("latest: { o.total: asc }"));
	let (_, keyword) = parse_inner(&join("earliest: { o.total }"));
	assert_eq!(explicit, keyword);
}

#[test]
fn test_join_empty_pick_braces_equal_the_boolean_form() {
	let (_, braces) = parse_inner(&join("latest: { }"));
	let (_, boolean) = parse_inner(&join("latest: true"));
	assert_eq!(braces, boolean, "an empty brace list and the boolean form must be the same pick");
}

#[test]
fn test_join_latest_false_is_no_pick() {
	let (_, pick) = parse_inner(&join("latest: false"));
	assert_eq!(pick, None, "latest: false must leave the join an ordinary fan-out");
}

#[test]
fn test_join_pick_rejects_a_direction_that_is_not_asc_or_desc() {
	let err = parse_err(&join("latest: { o.total: sideways }"));
	assert!(err.contains("asc"), "the rejection must name what is allowed, got: {err}");
}

#[test]
fn a_zero_side_forget_is_refused() {
	assert!(join_with(&join("forget: { left: 0s }")).is_err());
	assert!(join_with(&join("forget: { right: 0s }")).is_err());
	assert!(join_with(&join("forget: { left: 1s }")).is_ok());
}

#[test]
fn test_join_rejects_latest_and_earliest_together() {
	let err = parse_err(&join("latest: { o.total }, earliest: { o.seq }"));
	assert!(err.contains("earliest"), "the rejection must name the clash, got: {err}");
}

#[test]
fn test_join_rejects_a_column_ordered_pick_with_a_right_forget() {
	for source in [
		join("latest: { o.total }, forget: { right: 2s }"),
		join("earliest: { o.total }, forget: { right: 2s }"),
		join("latest: { o.total }, forget: { left: 1h, right: 2s }"),
	] {
		let err = parse_err(&source);
		assert!(err.contains("right"), "the rejection must name the side that cannot be kept, got: {err}");
	}
}

#[test]
fn test_join_rejects_a_column_ordered_pick_with_a_right_drop() {
	for source in [
		join("latest: { o.total }, drop: { right: 2s }"),
		join("earliest: { o.total }, drop: { left: 1h, right: 2s }"),
	] {
		let err = join_with(&source).expect_err(&format!("must be refused: {source}"));
		assert_eq!(err.code, "AST_005", "wrong diagnostic for: {source}");
		assert!(err.to_string().contains("right"), "the rejection must name the side, got: {err}");
	}
	assert!(
		join_with(&join("latest: { o.total }, drop: { left: 1h }")).is_ok(),
		"a left drop alone must stay legal beside a column-ordered pick"
	);
}

#[test]
fn test_join_accepts_a_column_ordered_pick_without_a_right_forget() {
	let (_, pick) = parse_inner(&join("latest: { o.total }, forget: { left: 1h }"));
	assert!(pick.is_some(), "a left forget alone must stay legal beside a column-ordered pick");
}

#[test]
fn test_join_accepts_a_time_ordered_pick_with_a_right_forget() {
	let (_, pick) = parse_inner(&join("latest: true, forget: { left: 1h, right: 2s }"));
	assert_eq!(
		pick,
		Some(vec![(TIME_COLUMN_NAME.to_string(), SortDirection::Desc)]),
		"latest: true must stay legal beside a right forget"
	);
}

#[test]
fn a_join_refuses_a_duration_for_emit_and_names_lookup() {
	let message = parse_err(&join("emit: 1s"));
	assert!(message.contains("lookup"), "{message}");
}

#[test]
fn test_join_emit_off_is_exact_unless_it_opts_out() {
	assert!(join_with(&join("emit: false, latest: true")).unwrap().exact);
	assert!(!join_with(&join("emit: false, exact: false, latest: true")).unwrap().exact);
	assert!(!join_with("inner join { from orders } as o using (id, o.user_id)").unwrap().exact);
}

#[test]
fn test_join_exact_with_emit_false_is_kept() {
	let with = join_with(&join("emit: false, exact: true, latest: true")).unwrap();
	assert!(with.exact);
	assert_eq!(with.emit, Emit::Off);
}

#[test]
fn test_join_exact_without_emit_false_is_refused() {
	for clause in ["exact: true", "emit: true, exact: true"] {
		let message = parse_err(&join(clause));
		assert!(message.contains("emit: false"), "the error must say why for {clause}: {message}");
	}
}
