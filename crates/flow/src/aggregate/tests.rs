// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::{
	AliasExpression,
	binary::{AddExpression, SubExpression},
	compound::{PrefixExpression, PrefixOperator},
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{CallExpression, ColumnExpression, IdentExpression},
};

use super::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
	Expression::Call(CallExpression {
		func: IdentExpression(Fragment::internal(name)),
		args,
		fragment: Fragment::internal(name),
		full_fragment: Fragment::internal(name),
	})
}

fn column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal(name)),
		name: Fragment::internal(name),
	}))
}

fn classify(name: &str, args: Vec<Expression>) -> Option<(SlotKind, SlotArg)> {
	classify_slot(&Routines::empty(), &call(name, args), AggregateContext::Windowed)
}

#[test]
fn window_last_is_not_swallowed_by_the_bare_last_aggregate() {
	let (kind, arg) = classify("window::last", vec![]).expect("window::last must classify");
	assert_eq!(kind, SlotKind::WindowLast);
	assert!(matches!(arg, SlotArg::EventTime), "window::last must read the row event time");
}

#[test]
fn window_last_value_keeps_its_own_slot_kind_and_column_argument() {
	let (kind, arg) =
		classify("window::last_value", vec![column("price")]).expect("window::last_value(price) must classify");
	assert_eq!(kind, SlotKind::Last);
	match arg {
		SlotArg::Column(name) => assert_eq!(name, "price"),
		_ => panic!("window::last_value(price) must read its column"),
	}
}

#[test]
fn window_last_value_without_an_argument_is_still_rejected() {
	assert!(classify("window::last_value", vec![]).is_none());
}

#[test]
fn first_and_last_answer_only_to_their_full_name() {
	// A lookup by the last part of the name also accepts groups that do not exist.
	for name in ["first", "last", "math::first", "math::last", "window::first", "foo::first_value", "first_value"] {
		assert!(classify(name, vec![column("price")]).is_none(), "{name}");
	}
	assert_eq!(classify("window::first_value", vec![column("price")]).unwrap().0, SlotKind::First);
	assert_eq!(classify("window::last_value", vec![column("price")]).unwrap().0, SlotKind::Last);
}

#[test]
fn first_value_and_last_value_are_rejected_in_a_grouped_aggregate() {
	// A group without a window has no order of rows, so the result would depend on arrival.
	for name in ["window::first_value", "window::last_value"] {
		let expr = call(name, vec![column("price")]);
		assert!(classify_slot(&Routines::empty(), &expr, AggregateContext::Grouped).is_none(), "{name}");
	}
}

#[test]
fn every_window_function_maps_to_its_own_slot_kind() {
	assert_eq!(classify("window::start", vec![]).unwrap().0, SlotKind::WindowStart);
	assert_eq!(classify("window::end", vec![]).unwrap().0, SlotKind::WindowEnd);
	assert_eq!(classify("window::duration", vec![]).unwrap().0, SlotKind::WindowDuration);
	assert_eq!(classify("window::last", vec![]).unwrap().0, SlotKind::WindowLast);
}

#[test]
fn the_span_functions_take_no_input_at_all() {
	for name in ["window::start", "window::end", "window::duration"] {
		let (_, arg) = classify(name, vec![]).unwrap();
		assert!(matches!(arg, SlotArg::Star), "{name} must take no input");
	}
}

#[test]
fn a_window_function_given_an_argument_is_rejected() {
	for name in ["window::start", "window::end", "window::duration", "window::last"] {
		assert!(classify(name, vec![column("price")]).is_none(), "{name} must reject an argument");
	}
}

#[test]
fn window_functions_are_rejected_in_a_grouped_aggregate() {
	for name in ["window::start", "window::end", "window::duration", "window::last"] {
		let expr = call(name, vec![]);
		assert!(
			classify_slot(&Routines::empty(), &expr, AggregateContext::Grouped).is_none(),
			"{name} must not classify in a grouped aggregate"
		);
	}
}

#[test]
fn an_aliased_window_function_classifies_through_its_alias() {
	let expr = Expression::Alias(AliasExpression {
		alias: IdentExpression(Fragment::internal("bucket_start")),
		expression: Box::new(call("window::start", vec![])),
		fragment: Fragment::internal("bucket_start"),
	});
	let (kind, _) = classify_slot(&Routines::empty(), &expr, AggregateContext::Windowed)
		.expect("aliased window::start must classify");
	assert_eq!(kind, SlotKind::WindowStart);
}

#[test]
fn only_the_span_functions_require_a_boundary() {
	assert!(SlotKind::WindowStart.requires_span());
	assert!(SlotKind::WindowEnd.requires_span());
	assert!(SlotKind::WindowDuration.requires_span());
	assert!(!SlotKind::WindowLast.requires_span());
	assert!(SlotKind::WindowLast.requires_event_time());
	assert!(!SlotKind::WindowStart.requires_event_time());
}

fn number(text: &str) -> Expression {
	Expression::Constant(ConstantExpression::Number {
		fragment: Fragment::internal(text),
	})
}

fn negative(text: &str) -> Expression {
	Expression::Prefix(PrefixExpression {
		operator: PrefixOperator::Minus(Fragment::internal("-")),
		expression: Box::new(number(text)),
		fragment: Fragment::internal("-"),
	})
}

fn digest(args: Vec<Expression>) -> Expression {
	call("stats::digest", args)
}

#[test]
fn stats_digest_with_a_literal_accuracy_is_a_digest_slot_holding_ppm() {
	for text in ["0.01", "0.010", "1e-2"] {
		let (kind, arg) = classify("stats::digest", vec![column("latency"), number(text)])
			.unwrap_or_else(|| panic!("stats::digest(latency, {text}) must classify"));
		assert_eq!(
			kind,
			SlotKind::Digest {
				accuracy: Some(10_000)
			},
			"{text}"
		);
		assert!(matches!(arg, SlotArg::Column(name) if name == "latency"), "the input must stay the column");
	}
	let (kind, _) = classify("stats::digest", vec![column("latency"), number("0.001001")]).unwrap();
	assert_eq!(
		kind,
		SlotKind::Digest {
			accuracy: Some(1_001)
		},
		"an accuracy that is not a round float must keep its exact ppm"
	);
}

#[test]
fn stats_digest_without_an_accuracy_is_a_digest_slot_with_no_accuracy() {
	let (kind, arg) = classify("stats::digest", vec![column("lat")]).expect("stats::digest(lat) must classify");
	assert_eq!(
		kind,
		SlotKind::Digest {
			accuracy: None
		}
	);
	assert!(matches!(arg, SlotArg::Column(name) if name == "lat"));
}

#[test]
fn stats_digest_over_an_expression_keeps_the_expression_as_its_input() {
	let input = Expression::Add(AddExpression {
		left: Box::new(column("latency")),
		right: Box::new(column("queue")),
		fragment: Fragment::internal("+"),
	});
	let (_, arg) =
		classify("stats::digest", vec![input, number("0.05")]).expect("an expression input must classify");
	assert!(matches!(arg, SlotArg::Expr(Expression::Add(_))), "the input must stay the expression");
}

#[test]
fn stats_digest_is_a_slot_in_a_grouped_aggregate_too() {
	let (kind, _) = classify_slot(
		&Routines::empty(),
		&digest(vec![column("latency"), number("0.01")]),
		AggregateContext::Grouped,
	)
	.expect("stats::digest must classify in a grouped aggregate");
	assert_eq!(
		kind,
		SlotKind::Digest {
			accuracy: Some(10_000)
		}
	);
}

type AccuracyCase = (Expression, fn(&DigestError) -> bool);

#[test]
fn a_bad_accuracy_is_not_a_slot_and_names_its_own_error() {
	let cases: [AccuracyCase; 7] = [
		(number("0.5"), |e| matches!(e, DigestError::AccuracyOutOfRange)),
		(number("0.0009"), |e| matches!(e, DigestError::AccuracyOutOfRange)),
		(negative("0.01"), |e| matches!(e, DigestError::AccuracyOutOfRange)),
		(number("0.0100005"), |e| matches!(e, DigestError::AccuracyNotWholePpm)),
		(number("0x10"), |e| matches!(e, DigestError::AccuracyNotANumber)),
		(column("acc"), |e| matches!(e, DigestError::AccuracyNotANumber)),
		(negative("acc"), |e| matches!(e, DigestError::AccuracyNotANumber)),
	];
	for (accuracy, expected) in cases {
		let expr = digest(vec![column("latency"), accuracy]);
		assert!(classify_slot(&Routines::empty(), &expr, AggregateContext::Windowed).is_none());
		let error = digest_accuracy_error(&expr).expect("a bad accuracy must name an error");
		assert!(expected(&error), "unexpected error {error:?}");
	}
	assert!(digest_accuracy_error(&digest(vec![column("latency"), number("0.1")])).is_none());
	assert!(digest_accuracy_error(&call("math::sum", vec![column("latency"), number("0.5")])).is_none());
}

#[test]
fn stats_digest_with_no_input_or_an_extra_argument_is_rejected() {
	assert!(classify("stats::digest", vec![]).is_none());
	assert!(classify("stats::digest", vec![column("latency"), number("0.01"), number("0.5")]).is_none());
}

fn percentile(args: Vec<Expression>) -> Expression {
	call("stats::approx_percentile", args)
}

fn sub(left: Expression, right: Expression) -> Expression {
	Expression::Sub(SubExpression {
		left: Box::new(left),
		right: Box::new(right),
		fragment: Fragment::internal("-"),
	})
}

fn text(value: &str) -> Expression {
	Expression::Constant(ConstantExpression::Text {
		fragment: Fragment::internal(value),
	})
}

type RenderedSlot = (String, Option<String>);

fn render_call(node: &Expression, origin: Option<&CallExpression>) -> Option<RenderedSlot> {
	match node {
		Expression::Call(call) => {
			Some((call.to_string(), origin.map(|origin| origin.func.0.text().to_string())))
		}
		_ => None,
	}
}

fn rewrite_node(
	expr: &mut Expression,
	slots: &mut Vec<RenderedSlot>,
	digests: &mut DigestSlots,
) -> Result<Option<usize>, PercentileCallError> {
	rewrite_aggregate_calls(expr, &mut render_call, slots, digests)
}

fn rewrite_outputs(mut exprs: Vec<Expression>) -> (Vec<String>, Vec<RenderedSlot>) {
	let mut slots = Vec::new();
	let mut digests = DigestSlots::default();
	let outputs = exprs
		.iter_mut()
		.map(|expr| {
			let reads = rewrite_node(expr, &mut slots, &mut digests)
				.unwrap_or_else(|error| panic!("{expr} must rewrite, got {error:?}"));
			assert!(reads.is_some_and(|reads| reads > 0), "{expr} must read a slot");
			expr.to_string()
		})
		.collect();
	(outputs, slots)
}

fn rewrite_failure(mut expr: Expression) -> PercentileCallError {
	let mut slots = Vec::new();
	let failure = rewrite_node(&mut expr, &mut slots, &mut DigestSlots::default())
		.expect_err("a bad percentile argument must fail the rewrite");
	assert!(slots.is_empty(), "a bad argument must fail before a slot is built, got {slots:?}");
	failure
}

fn digest_slot(rendered: &str) -> RenderedSlot {
	(rendered.to_string(), Some("stats::approx_percentile".to_string()))
}

#[test]
fn percentiles_on_one_column_and_one_accuracy_read_one_digest_slot() {
	let (outputs, slots) = rewrite_outputs(vec![
		percentile(vec![column("latency"), number("0.5"), number("0.01")]),
		percentile(vec![column("latency"), number("0.99"), number("0.010")]),
	]);

	assert_eq!(slots, vec![digest_slot("stats::digest(latency, Constant(0.01))")]);
	assert_eq!(
		outputs,
		vec![
			"stats::approx_percentile(__aggregate0, Constant(0.5))",
			"stats::approx_percentile(__aggregate0, Constant(0.99))"
		]
	);
}

#[test]
fn percentiles_on_one_expression_read_a_digest_slot_each() {
	let (outputs, slots) = rewrite_outputs(vec![
		percentile(vec![sub(column("latency"), column("queue")), number("0.5"), number("0.01")]),
		percentile(vec![sub(column("latency"), column("queue")), number("0.99"), number("0.01")]),
	]);

	assert_eq!(
		slots,
		vec![
			digest_slot("stats::digest((latency - queue), Constant(0.01))"),
			digest_slot("stats::digest((latency - queue), Constant(0.01))")
		]
	);
	assert_eq!(
		outputs,
		vec![
			"stats::approx_percentile(__aggregate0, Constant(0.5))",
			"stats::approx_percentile(__aggregate1, Constant(0.99))"
		]
	);
}

#[test]
fn the_stable_sharing_rule_maps_a_fixed_call_set_to_a_pinned_slot_layout() {
	let (outputs, slots) = rewrite_outputs(vec![
		percentile(vec![column("latency"), number("0.5"), number("0.01")]),
		call("math::sum", vec![column("latency")]),
		percentile(vec![column("latency"), number("0.9"), number("0.05")]),
		percentile(vec![column("queue"), number("0.9"), number("0.01")]),
		percentile(vec![column("lat"), number("0.5")]),
		percentile(vec![sub(column("latency"), column("queue")), number("0.99"), number("0.01")]),
		percentile(vec![column("lat"), number("0.99")]),
		digest(vec![column("latency"), number("0.01")]),
		Expression::Add(AddExpression {
			left: Box::new(percentile(vec![column("latency"), number("0.99"), number("0.01")])),
			right: Box::new(percentile(vec![
				sub(column("latency"), column("queue")),
				number("0.99"),
				number("0.01"),
			])),
			fragment: Fragment::internal("+"),
		}),
		percentile(vec![column("latency"), number("0.75"), number("0.05")]),
	]);

	assert_eq!(
		slots,
		vec![
			digest_slot("stats::digest(latency, Constant(0.01))"),
			("math::sum(latency)".to_string(), None),
			digest_slot("stats::digest(latency, Constant(0.05))"),
			digest_slot("stats::digest(queue, Constant(0.01))"),
			digest_slot("stats::digest(lat)"),
			digest_slot("stats::digest((latency - queue), Constant(0.01))"),
			("stats::digest(latency, Constant(0.01))".to_string(), None),
			digest_slot("stats::digest((latency - queue), Constant(0.01))"),
		]
	);
	assert_eq!(
		outputs,
		vec![
			"stats::approx_percentile(__aggregate0, Constant(0.5))",
			"__aggregate1",
			"stats::approx_percentile(__aggregate2, Constant(0.9))",
			"stats::approx_percentile(__aggregate3, Constant(0.9))",
			"stats::approx_percentile(__aggregate4, Constant(0.5))",
			"stats::approx_percentile(__aggregate5, Constant(0.99))",
			"stats::approx_percentile(__aggregate4, Constant(0.99))",
			"__aggregate6",
			"(stats::approx_percentile(__aggregate0, Constant(0.99)) + stats::approx_percentile(__aggregate7, Constant(0.99)))",
			"stats::approx_percentile(__aggregate2, Constant(0.75))",
		]
	);
}

#[test]
fn a_percentile_inside_an_alias_and_arithmetic_is_still_rewritten() {
	let mut expr = Expression::Alias(AliasExpression {
		alias: IdentExpression(Fragment::internal("p99_ms")),
		expression: Box::new(sub(
			percentile(vec![column("latency"), number("0.99"), number("0.01")]),
			number("1"),
		)),
		fragment: Fragment::internal("p99_ms"),
	});
	let mut slots = Vec::new();

	let reads = rewrite_node(&mut expr, &mut slots, &mut DigestSlots::default()).unwrap();

	assert_eq!(reads, Some(1));
	assert_eq!(slots, vec![digest_slot("stats::digest(latency, Constant(0.01))")]);
	assert_eq!(
		expr.to_string(),
		"(stats::approx_percentile(__aggregate0, Constant(0.99)) - Constant(1)) as p99_ms"
	);
}

#[test]
fn constants_read_no_slot_and_a_bare_column_is_not_representable() {
	let mut slots = Vec::new();
	let mut digests = DigestSlots::default();

	assert_eq!(rewrite_node(&mut number("1"), &mut slots, &mut digests).unwrap(), Some(0));
	assert_eq!(rewrite_node(&mut column("latency"), &mut slots, &mut digests).unwrap(), None);
	assert!(slots.is_empty());
}

#[test]
fn a_bad_p_fails_the_rewrite_with_its_own_error_before_any_slot_is_built() {
	let p = |value: Expression| percentile(vec![column("latency"), value, number("0.01")]);

	assert!(matches!(
		rewrite_failure(p(number("1.5"))),
		PercentileCallError::PercentileOutOfRange { argument } if argument.text() == "1.5"
	));
	assert!(matches!(rewrite_failure(p(negative("0.5"))), PercentileCallError::PercentileOutOfRange { .. }));
	assert!(matches!(
		rewrite_failure(p(column("target"))),
		PercentileCallError::NotLiteral { argument, index: 2 } if argument.text() == "target"
	));
	assert!(matches!(rewrite_failure(p(text("0.5"))), PercentileCallError::PercentileNotANumber { .. }));
	assert!(matches!(rewrite_failure(p(number("nan"))), PercentileCallError::PercentileNotANumber { .. }));
	assert!(matches!(
		rewrite_failure(percentile(vec![column("latency"), number("1.5"), number("0.5")])),
		PercentileCallError::PercentileOutOfRange { .. }
	));
}

#[test]
fn a_bad_accuracy_or_argument_count_fails_the_rewrite_with_its_own_error() {
	let accuracy = |value: Expression| percentile(vec![column("latency"), number("0.5"), value]);

	assert!(matches!(
		rewrite_failure(accuracy(column("acc"))),
		PercentileCallError::NotLiteral { argument, index: 3 } if argument.text() == "acc"
	));
	assert!(matches!(
		rewrite_failure(accuracy(number("0.5"))),
		PercentileCallError::Accuracy {
			error: DigestError::AccuracyOutOfRange,
			..
		}
	));
	assert!(matches!(
		rewrite_failure(accuracy(number("0.0000005"))),
		PercentileCallError::Accuracy {
			error: DigestError::AccuracyNotWholePpm,
			..
		}
	));
	assert!(matches!(
		rewrite_failure(accuracy(text("0.01"))),
		PercentileCallError::Accuracy {
			error: DigestError::AccuracyNotANumber,
			..
		}
	));
	assert!(matches!(
		rewrite_failure(percentile(vec![column("latency")])),
		PercentileCallError::ArgumentCount {
			actual: 1,
			..
		}
	));
	assert!(matches!(
		rewrite_failure(percentile(vec![column("latency"), number("0.5"), number("0.01"), number("0.1")])),
		PercentileCallError::ArgumentCount {
			actual: 4,
			..
		}
	));
}

fn flow_slot(slot: &(SlotKind, SlotArg)) -> (SlotKind, String) {
	let input = match &slot.1 {
		SlotArg::Star => "*".to_string(),
		SlotArg::Column(name) => name.clone(),
		SlotArg::Expr(expr) => expr.to_string(),
		SlotArg::EventTime => "event time".to_string(),
	};
	(slot.0, input)
}

type FlowRewrite = (Vec<String>, Vec<(SlotKind, String)>);

fn flow_rewrite(exprs: Vec<Expression>) -> Result<FlowRewrite, AggregateCallError> {
	let mut slots = Vec::new();
	let mut digests = DigestSlots::default();
	let mut outputs = Vec::new();
	for mut expr in exprs {
		let representable = rewrite_aggregates(
			&Routines::empty(),
			&mut expr,
			&mut slots,
			&mut digests,
			AggregateContext::Windowed,
		)?;
		assert!(representable, "{expr} must be representable");
		outputs.push(expr.to_string());
	}
	Ok((outputs, slots.iter().map(flow_slot).collect()))
}

fn digest_kind(ppm: Option<u32>) -> SlotKind {
	SlotKind::Digest {
		accuracy: ppm,
	}
}

#[test]
fn the_flow_rewrite_shares_one_digest_slot_between_percentile_outputs_of_one_node() {
	let (outputs, slots) = flow_rewrite(vec![
		percentile(vec![column("latency"), number("0.5"), number("0.01")]),
		percentile(vec![column("latency"), number("0.99"), number("0.01")]),
	])
	.unwrap();

	assert_eq!(slots, vec![(digest_kind(Some(10_000)), "latency".to_string())]);
	assert_eq!(
		outputs,
		vec![
			"stats::approx_percentile(__aggregate0, Constant(0.5))",
			"stats::approx_percentile(__aggregate0, Constant(0.99))"
		]
	);
}

#[test]
fn the_flow_rewrite_gives_an_expression_input_and_another_accuracy_their_own_digest_slots() {
	let (outputs, slots) = flow_rewrite(vec![
		percentile(vec![column("latency"), number("0.5"), number("0.01")]),
		percentile(vec![column("latency"), number("0.5"), number("0.05")]),
		percentile(vec![sub(column("latency"), column("queue")), number("0.5"), number("0.01")]),
		percentile(vec![sub(column("latency"), column("queue")), number("0.9"), number("0.01")]),
		percentile(vec![column("lat"), number("0.5")]),
		digest(vec![column("latency"), number("0.01")]),
	])
	.unwrap();

	assert_eq!(
		slots,
		vec![
			(digest_kind(Some(10_000)), "latency".to_string()),
			(digest_kind(Some(50_000)), "latency".to_string()),
			(digest_kind(Some(10_000)), "(latency - queue)".to_string()),
			(digest_kind(Some(10_000)), "(latency - queue)".to_string()),
			(digest_kind(None), "lat".to_string()),
			(digest_kind(Some(10_000)), "latency".to_string()),
		]
	);
	assert_eq!(
		outputs,
		vec![
			"stats::approx_percentile(__aggregate0, Constant(0.5))",
			"stats::approx_percentile(__aggregate1, Constant(0.5))",
			"stats::approx_percentile(__aggregate2, Constant(0.5))",
			"stats::approx_percentile(__aggregate3, Constant(0.9))",
			"stats::approx_percentile(__aggregate4, Constant(0.5))",
			"__aggregate5",
		]
	);
}

#[test]
fn the_flow_rewrite_reports_the_first_bad_call_of_an_output_in_source_order() {
	let bad_digest = || digest(vec![column("latency"), number("0.5")]);
	let bad_percentile = || percentile(vec![column("latency"), number("1.5"), number("0.01")]);
	let add = |left: Expression, right: Expression| {
		Expression::Add(AddExpression {
			left: Box::new(left),
			right: Box::new(right),
			fragment: Fragment::internal("+"),
		})
	};

	assert!(matches!(
		flow_rewrite(vec![add(bad_digest(), bad_percentile())]),
		Err(AggregateCallError::DigestAccuracy(DigestError::AccuracyOutOfRange))
	));
	assert!(matches!(
		flow_rewrite(vec![add(bad_percentile(), bad_digest())]),
		Err(AggregateCallError::Percentile(PercentileCallError::PercentileOutOfRange { .. }))
	));
	assert!(matches!(
		flow_rewrite(vec![percentile(vec![column("latency"), number("0.5"), number("0.0000005")])]),
		Err(AggregateCallError::Percentile(PercentileCallError::Accuracy {
			error: DigestError::AccuracyNotWholePpm,
			..
		}))
	));
}
