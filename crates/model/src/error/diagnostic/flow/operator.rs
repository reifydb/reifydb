// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::Diagnostic,
	value::{duration::Duration, row_number::RowNumber},
};

use crate::{error::diagnostic::flow::flow_diagnostic, interface::catalog::flow::OperatorId};

pub const FLOW_OPERATOR_DECLARATION_MISMATCH: &str = "FLOW_100";

pub fn flow_operator_with_slots_span(key: &str, count: u64) -> Diagnostic {
	flow_diagnostic(
		"FLOW_063",
		format!(
			"operator setting '{}' is a slot count ({}), but this operator is measured in time",
			key, count
		),
		"Declare the setting as a duration, for example 30s, or use an operator measured in slots.",
	)
}

pub fn flow_operator_with_immutable_not_below_drop(immutable: Duration, drop: Duration) -> Diagnostic {
	flow_diagnostic(
		"FLOW_064",
		format!("immutable {} must be strictly less than drop {}", immutable, drop),
		"A window becomes immutable before it seals, so immutable must be shorter than drop.",
	)
}

pub fn flow_operator_with_window_missing() -> Diagnostic {
	flow_diagnostic(
		"FLOW_065",
		"this operator needs 'window' in its with block".to_string(),
		"Add a window to the apply, for example with { window: tumbling, duration: 1m }.",
	)
}

pub fn flow_operator_with_pane_missing() -> Diagnostic {
	flow_diagnostic(
		"FLOW_075",
		"this operator needs 'pane' in its rolling window's with block".to_string(),
		"Add a pane to the apply, for example with { window: rolling, duration: 1h, pane: 1s }.",
	)
}

pub fn flow_operator_with_window_never_closes() -> Diagnostic {
	flow_diagnostic(
		"FLOW_101",
		"this operator needs 'drop' or 'immutable' in its with block, without one its windows never close"
			.to_string(),
		"Add drop or immutable to the apply so that old windows close and their state is freed.",
	)
}

pub fn flow_operator_rolling_unbounded(operator: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_092",
		format!("{} cannot run a rolling window: its partials would grow with every sample", operator),
		"Use a tumbling or sliding window, or an operator whose rolling state compacts.",
	)
}

pub fn flow_operator_with_window_kind_unsupported(kind: &str, supported: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_066",
		format!("window '{}' is not supported by this operator, use '{}'", kind, supported),
		"Change the window kind in the apply's with block.",
	)
}

pub fn flow_operator_with_window_not_supported(kind: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_067",
		format!("this operator takes no window, but window '{}' was given", kind),
		"Remove window and its size keys from the apply's with block.",
	)
}

pub fn flow_operator_with_window_size_slots(count: u64) -> Diagnostic {
	flow_diagnostic(
		"FLOW_068",
		format!("the window size is a slot count ({}), but this operator windows by time", count),
		"Declare the size as a duration, for example duration: 1m.",
	)
}

pub fn flow_operator_with_window_size_duration(size: Duration) -> Diagnostic {
	flow_diagnostic(
		"FLOW_069",
		format!("the window size is a duration ({}), but this operator counts slots", size),
		"Declare the size as a slot count, for example slots: 1.",
	)
}

pub fn flow_operator_with_window_slide_slots(count: u64) -> Diagnostic {
	flow_diagnostic(
		"FLOW_076",
		format!("the window slide is a slot count ({}), but this operator windows by time", count),
		"Declare the slide as a duration, for example slide: 30s.",
	)
}

pub fn flow_operator_with_window_slide_duration(slide: Duration) -> Diagnostic {
	flow_diagnostic(
		"FLOW_077",
		format!("the window slide is a duration ({}), but this operator counts slots", slide),
		"Declare the slide as a slot count, for example slide: 1.",
	)
}

pub fn flow_operator_with_session_immutable(immutable: Duration) -> Diagnostic {
	flow_diagnostic(
		"FLOW_093",
		format!(
			"a session window splits and merges its sessions and takes no immutable span (immutable: {})",
			immutable
		),
		"Remove immutable, or set immutable: 0s.",
	)
}

pub fn flow_operator_with_session_zero_gap() -> Diagnostic {
	flow_diagnostic(
		"FLOW_079",
		"a session window needs a gap above zero".to_string(),
		"Set gap to a positive duration.",
	)
}

pub fn flow_operator_with_forget_not_supported() -> Diagnostic {
	flow_diagnostic(
		"FLOW_080",
		"this operator takes no 'forget'".to_string(),
		"Only managed operators free state by forget; every other operator refuses it. Remove forget from \
		 the with block.",
	)
}

pub fn flow_operator_with_forget_below_drop(forget: Duration, drop: Duration) -> Diagnostic {
	flow_diagnostic(
		"FLOW_081",
		format!("forget {} must not be below drop {}", forget, drop),
		"Stored rows must outlive the changes still accepted for them, so forget must be at least drop.",
	)
}
pub fn flow_operator_with_duration_span(key: &str, duration: Duration) -> Diagnostic {
	flow_diagnostic(
		"FLOW_070",
		format!(
			"operator setting '{}' is a duration ({}), but this operator is measured in slots",
			key, duration
		),
		"Declare the setting as a count, for example drop: 150.",
	)
}

pub fn flow_operator_with_not_accepted() -> Diagnostic {
	flow_diagnostic(
		"FLOW_071",
		"a nostate operator takes no 'with'".to_string(),
		"Remove the with block from this apply.",
	)
}

pub fn flow_operator_forget_required() -> Diagnostic {
	flow_diagnostic(
		"FLOW_072",
		"a managed operator needs 'forget'".to_string(),
		"Declare forget in the with block; drop alone frees no state.",
	)
}

pub fn flow_managed_operator_requires_event_time(flow: &str, operator: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_073",
		format!("{flow} applies managed operator '{operator}' but its sources supply no event time"),
		"a managed operator's state is freed once the operator watermark passes its last write plus forget, which only \
		 has meaning against a source-supplied event time. Declare `with { time: event(<column>) }` on the \
		 source object this flow reads.",
	)
}

pub fn flow_seal_shorter_below(
	flow: &str,
	lower: &str,
	lower_span: Duration,
	upper: &str,
	upper_span: Duration,
) -> Diagnostic {
	flow_diagnostic(
		"FLOW_099",
		format!("{flow} {lower} seals after {lower_span} below {upper} that seals after {upper_span}"),
		"a row the upper operator keeps may be as late as its seal, and a lower operator with a shorter seal drops \
		 it. Give the lower operator a drop at least as long as the upper one, or move it above.",
	)
}

pub fn flow_operator_timer_kind_reserved(kind: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_074",
		format!("timer kind '{kind}' is reserved for the engine"),
		"Arm a Seal, RowTtl or Tick timer instead.",
	)
}

pub fn flow_operator_timer_kind_not_batched(kind: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_097",
		format!("timer kind '{kind}' keeps one timer per key and cannot be rearmed in a batch"),
		"Arm or disarm it one timer at a time.",
	)
}

pub fn flow_operator_declaration_mismatch(message: String) -> Diagnostic {
	flow_diagnostic(
		FLOW_OPERATOR_DECLARATION_MISMATCH,
		message,
		"The operator's declared input or output columns do not match the columns it receives or emits. Make the \
		 operator declaration match the view, or change the view to match the operator.",
	)
}

pub fn flow_operator_row_without_time(operator: OperatorId, row: RowNumber) -> Diagnostic {
	flow_diagnostic(
		"FLOW_103",
		format!("operator {operator} emitted row {row} without #time"),
		"Every row a flow carries needs a #time. A custom operator must keep the #time of its input rows or \
		 set one on every row it emits.",
	)
}
