// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub mod aggregate;
pub mod external;
pub mod operator;
pub mod parameter;
pub mod sink;
pub mod state;

pub fn flow_error(message: String) -> Diagnostic {
	Diagnostic {
		code: "FLOW_001".to_string(),
		rql: None,
		message: format!("Flow processing error: {}", message),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check view flow configuration".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_remote_source_unsupported() -> Diagnostic {
	Diagnostic {
		code: "FLOW_007".to_string(),
		rql: None,
		message: "Cannot create flow for remote source".to_string(),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Remote tables do not support local flow graphs. Use remote subscription proxying instead."
			.to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_source_required() -> Diagnostic {
	Diagnostic {
		code: "FLOW_008".to_string(),
		rql: None,
		message: "Flow requires at least one source".to_string(),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("A view flow must read from a table, view, ring buffer, or series. \
			Inline data (FROM [...]) cannot be used as the source for a view."
			.to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_queue_view_source_not_supported(view: &str) -> Diagnostic {
	Diagnostic {
		code: "FLOW_040".to_string(),
		rql: None,
		message: format!("Queue view '{view}' cannot be read by a flow"),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("A queue view is an outbox for workers: read its items with queue::claim, \
			or read the source it mirrors."
			.to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_window_requires_a_timed_source() -> Diagnostic {
	Diagnostic {
		code: "FLOW_014".to_string(),
		rql: None,
		message: "a windowed view requires a source that declares a time domain".to_string(),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("declare `time: event(<column>)` or `time: processing` on the source, \
			or drop the window from the view"
			.to_string()),
		notes: vec![
			"an undeclared source is `time: none`, whose rows carry no #time".to_string(),
			"a window buckets and seals on #time, so it can never fire over rows that have none"
				.to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_sort_must_be_terminal() -> Diagnostic {
	Diagnostic {
		code: "FLOW_012".to_string(),
		rql: None,
		message: "sort is only supported as the final operator in a view".to_string(),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some(
			"Move the sort to the end of the pipeline so its output is not consumed by another operator. \
			A view may sort its result, but cannot apply further operators after a sort."
				.to_string(),
		),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_unsupported_aggregate_expression(output: &str) -> Diagnostic {
	Diagnostic {
		code: "FLOW_013".to_string(),
		rql: None,
		message: format!("aggregate output '{}' is not a supported aggregate expression in a view", output),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Window and aggregate views support math::count, math::sum, math::avg, math::min and \
			math::max over a column or scalar expression, and stats::digest over a column or scalar \
			expression with a literal accuracy (or over a digest without one), and \
			stats::approx_percentile with a literal p over the same inputs, optionally combined with \
			arithmetic (for example math::max(x) - math::min(x)). Every output must reduce to such an \
			aggregate."
			.to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_window_span_unavailable(output: &str, kind: &str) -> Diagnostic {
	Diagnostic {
		code: "FLOW_015".to_string(),
		rql: None,
		message: format!(
			"aggregate output '{}' needs a window boundary, but a {} window has none",
			output, kind
		),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("window::start, window::end and window::duration are available on tumbling, sliding \
			and session windows sized by a duration. A rolling window and a window sized by a row \
			count have no boundary; window::last works on every window kind."
			.to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

fn flow_diagnostic(code: &str, message: String, help: &str) -> Diagnostic {
	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some(help.to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_unsupported_operator(kind: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_023",
		format!("operator kind '{}' is not supported in persistent flows", kind),
		"This operator kind cannot appear in a persistent view flow. Rewrite the view without it.",
	)
}

pub fn flow_operator_input_arity(operator: &str, expected: &str, found: usize) -> Diagnostic {
	flow_diagnostic(
		"FLOW_024",
		format!("operator '{}' requires {} inputs, but the DAG provided {}", operator, expected, found),
		"The compiled flow DAG has the wrong number of input edges for this operator. This indicates a flow \
		 compiler or catalog inconsistency.",
	)
}

pub fn flow_append_lane_mismatch(column: &str, expected: &str, found: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_089",
		format!(
			"append lanes disagree on column '{}': the first lane is {}, the second is {}",
			column, expected, found
		),
		"Every lane of an append must carry a column with the same type and dictionary, otherwise rows of one lane \
		 would land in a column typed by the other.",
	)
}

pub fn flow_parent_operator_not_found(input: String) -> Diagnostic {
	flow_diagnostic(
		"FLOW_025",
		format!("parent operator not found while wiring operator input: {}", input),
		"An operator references a parent operator that has not been registered. The flow DAG is incomplete \
		 or operators were registered out of order.",
	)
}

pub fn flow_unknown_operator(operator: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_026",
		format!("unknown flow operator '{}'", operator),
		"The flow references an operator that is not registered in this build. Check for a missing extern \
		 operator or a typo in the operator name.",
	)
}

pub fn flow_extern_unsupported_on_wasm() -> Diagnostic {
	flow_diagnostic(
		"FLOW_027",
		"extern operators are not supported on the wasm target".to_string(),
		"Extern operators cannot be loaded in a wasm runtime. Use only built-in operators.",
	)
}

pub fn flow_missing_input_edge() -> Diagnostic {
	flow_diagnostic(
		"FLOW_028",
		"operator is missing a required input edge; the flow DAG is incomplete".to_string(),
		"The compiled flow DAG is missing an edge that a operator requires. This indicates a flow compiler bug.",
	)
}

pub fn flow_unknown_diff_origin(operator: &str, origin: Option<String>) -> Diagnostic {
	let message = match origin {
		Some(o) => format!("{} operator received a diff from an unknown operator: {}", operator, o),
		None => format!("{} operator received a diff from an unknown operator", operator),
	};
	flow_diagnostic(
		"FLOW_029",
		message,
		"An operator received change data tagged with an origin it does not have wired as an input. This \
		 indicates a flow routing or DAG inconsistency.",
	)
}

pub fn flow_dictionary_source_unsupported() -> Diagnostic {
	flow_diagnostic(
		"FLOW_038",
		"dictionaries cannot source deferred or transactional views".to_string(),
		"Dictionary entries are single-version sequence-like state with no change feed. Query the \
		 dictionary directly with FROM namespace::dictionary instead.",
	)
}

pub fn flow_queue_source_unsupported() -> Diagnostic {
	flow_diagnostic(
		"FLOW_039",
		"queues cannot source deferred or transactional views".to_string(),
		"Queue items are claimed and acknowledged by consumers rather than streamed. Query the \
		 queue directly with FROM namespace::queue instead.",
	)
}

pub fn flow_rolling_lag_requires_event_time(flow: &str) -> Diagnostic {
	Diagnostic {
		code: "FLOW_043".to_string(),
		rql: None,
		message: format!("{flow} uses a rolling window with `lag` but its sources supply no event time"),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some(
			"lag holds a rolling window open for out-of-order arrivals, which only has meaning against a \
			 source-supplied event time. Declare `with { time: event(<column>) }` on the source \
			 object this flow reads, or remove the lag."
				.to_string(),
		),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_join_drop_requires_event_time(flow: &str) -> Diagnostic {
	Diagnostic {
		code: "FLOW_049".to_string(),
		rql: None,
		message: format!("{flow} declares a join drop or forget but its sources supply no event time"),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some(
			"a join drop or forget frees a row once the operator watermark passes its own event time, which only has \
			 meaning against a source-supplied event time. Declare `with { time: event(<column>) }` on the \
			 source object this flow reads, or remove the drop or forget."
				.to_string(),
		),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_view_calls_script_routine(name: &str, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "FLOW_061".to_string(),
		rql: None,
		message: format!("a deferred view cannot call '{}', a routine defined by the script", name),
		column: None,
		fragment,
		label: Some("script routine called in a view".to_string()),
		help: Some(
			"A view flow keeps running after the script ends, so it only sees built-in routines. Inline the \
			 routine body into the view query instead."
				.to_string(),
		),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn flow_step_panicked(reason: String) -> Diagnostic {
	flow_diagnostic(
		"FLOW_062",
		format!("a flow step panicked: {}", reason),
		"An operator in this view panicked instead of returning an error. The flow retries a few times and is \
		 then poisoned, which the flow subsystem reports as degraded health. Fix the operator so it returns an \
		 error.",
	)
}

pub fn flow_transactional_not_supported(what: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_084",
		format!("not supported in transactional views: {}", what),
		"Transactional views support table sources, transactional view sources, filter, map, extend and \
		 append, with table storage and no ttl.",
	)
}

pub fn flow_transactional_reads_deferred_view(name: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_085",
		format!("transactional view cannot read deferred view {}", name),
		"A transactional view updates inside the txn, but a deferred view updates after commit. Read the \
		 source table instead.",
	)
}

pub fn flow_view_poisoned(namespace: &str, view: &str, reason: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_094",
		format!("the flow for view {namespace}::{view} is poisoned: {reason}"),
		"A poisoned flow never runs again. Drop the view and create it again.",
	)
}

pub fn flow_rolling_zero_column_not_option(output: &str, kind: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_095",
		format!(
			"rolling window output {output} uses {kind}, which has no zero, but its view column is not Option(..)"
		),
		"`on: { empty: zero }` writes none for avg, min, max, first, last and digest when the window empties. \
		 Declare the column as Option(..), or drop `on: { empty: zero }`.",
	)
}

pub fn flow_operator_rolling_carry_unsupported(operator: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_096",
		format!("{operator} cannot carry an emptied rolling window: it has no carried row"),
		"Drop `on: { empty: carry }` from the apply, or use an operator that carries its last row.",
	)
}

pub fn flow_subsystem_not_running(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		fragment,
		..flow_diagnostic(
			"FLOW_104",
			"the flow subsystem is not running, so nothing would run this flow".to_string(),
			"Flow is on by default when the `sub_flow` feature is enabled. Remove `without_flow()` from the \
			 builder, or enable the feature.",
		)
	}
}

pub fn flow_subsystem_required(deferred_views: usize, durable_subscriptions: usize) -> Diagnostic {
	let mut stored = Vec::new();
	if deferred_views > 0 {
		stored.push(counted(deferred_views, "deferred view"));
	}
	if durable_subscriptions > 0 {
		stored.push(counted(durable_subscriptions, "durable subscription"));
	}
	flow_diagnostic(
		"FLOW_105",
		format!("{} need the flow subsystem, which is not running", stored.join(" and ")),
		"Enable the `sub_flow` feature so they keep running. To open the database with them frozen, call \
		 `without_flow()` on the builder.",
	)
}

fn counted(count: usize, noun: &str) -> String {
	match count {
		1 => format!("1 {noun}"),
		_ => format!("{count} {noun}s"),
	}
}
