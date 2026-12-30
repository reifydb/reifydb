// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub(crate) fn window_slide_too_large(fragment: Fragment, slide_value: String, window_value: String) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_003".to_string(),
		rql: None,
		message: format!(
			"Slide ({}) must be smaller than window duration ({}) for overlapping sliding windows",
			slide_value, window_value
		),
		column: None,
		fragment,
		label: Some("slide too large".to_string()),
		help: Some(
			"Reduce the slide value to be smaller than the window size for overlapping windows".to_string()
		),
		notes: vec![
			"Sliding windows create overlapping segments when slide < window size".to_string(),
			"If slide >= window size, consider using tumbling windows instead".to_string(),
			"Example: For 10-minute windows, use slide values like \"2m\", \"5m\", or \"1m\"".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn window_slide_too_small(
	fragment: Fragment,
	slide_value: String,
	window_value: String,
	windows: u64,
	max: u64,
) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_024".to_string(),
		rql: None,
		message: format!(
			"Slide ({slide_value}) is too small for window ({window_value}): every row would be in {windows} windows, at most {max} are allowed"
		),
		column: None,
		fragment,
		label: Some("slide too small".to_string()),
		help: Some(format!(
			"Make the slide larger or the window smaller, so that window / slide is at most {max}"
		)),
		notes: Vec::new(),
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn window_slide_not_positive(fragment: Fragment, window_value: String) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_008".to_string(),
		rql: None,
		message: format!("Slide must be greater than zero for window duration ({})", window_value),
		column: None,
		fragment,
		label: Some("slide is zero".to_string()),
		help: Some(
			"Give the slide a positive value smaller than the window size, e.g. slide: 1m for a 5m window"
				.to_string(),
		),
		notes: vec![
			"A zero slide has no defined meaning: every window would start at the same place".to_string(),
			"The slide is how far each window advances, so it must be at least one unit".to_string(),
			"For non-overlapping windows, use a tumbling window instead of a slide equal to the size"
				.to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn window_incompatible_slide_type(
	fragment: Fragment,
	window_type: String,
	slide_type: String,
) -> Diagnostic {
	Diagnostic {
			code: "WINDOW_004".to_string(),
			rql: None,
			message: format!("Incompatible slide type {} with window type {}", slide_type, window_type),
			column: None,
			fragment,
			label: Some("mismatched types".to_string()),
			help: Some(
				"Use a duration slide for a window sized by duration, or a slot count slide for a window sized by slots".to_string(),
			),
			notes: vec![
				"A window sized by duration takes a duration slide (e.g., 1m, 30s)".to_string(),
				"A window sized by slots takes a numeric slide (e.g., 10, 50)".to_string(),
				"Example sized by duration: with { window: sliding, duration: 5m, slide: 1m }".to_string(),
				"Example sized by slots: with { window: sliding, slots: 100, slide: 20 }".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn window_immutable_not_smaller_than_drop(
	fragment: Fragment,
	immutable_value: String,
	drop_value: String,
) -> Diagnostic {
	Diagnostic {
			code: "WINDOW_009".to_string(),
			rql: None,
			message: format!(
				"Immutable ({}) must be smaller than drop ({})",
				immutable_value, drop_value
			),
			column: None,
			fragment,
			label: Some("immutable too large".to_string()),
			help: Some(
				"Reduce immutable below drop, or remove it to keep every row for the life of the window".to_string(),
			),
			notes: vec![
				"Drop already bounds the window, so an immutable at or beyond it promises nothing".to_string(),
				"Immutable is how long a row may still be updated or deleted, drop is how long a late insert is still accepted".to_string(),
				"Example: WINDOW TUMBLING { count(*) } WITH { duration: 1h, drop: 20s, immutable: 15s }".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn window_immutable_not_smaller_than_window(
	fragment: Fragment,
	immutable_value: String,
	window_value: String,
) -> Diagnostic {
	Diagnostic {
			code: "WINDOW_010".to_string(),
			rql: None,
			message: format!(
				"Immutable ({}) must be smaller than the window ({})",
				immutable_value, window_value
			),
			column: None,
			fragment,
			label: Some("immutable too large".to_string()),
			help: Some(
				"Reduce immutable below the window duration (or gap), or drop it to keep every row for the life of the window".to_string(),
			),
			notes: vec![
				"An immutable at or beyond the window's own span can never fold anything before the window closes".to_string(),
				"Immutable is how long a row may still be updated or deleted before the accumulator folds it away".to_string(),
				"Example: WINDOW TUMBLING { count(*) } WITH { duration: 1h, immutable: 15s }".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn window_pane_required(fragment: Fragment, window_value: String) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_011".to_string(),
		rql: None,
		message: format!("Rolling window ({}) needs a pane", window_value),
		column: None,
		fragment,
		label: Some("pane missing".to_string()),
		help: Some("Add a pane that divides the duration, e.g. pane: 1m for 60 panes in 1h".to_string()),
		notes: vec![
				"A rolling window keeps one aggregate per pane, so the pane bounds its state to duration / pane".to_string(),
				"The pane is also the step in which an event enters and leaves the window".to_string(),
				"Example: WINDOW ROLLING { count(*) } WITH { duration: 1h, pane: 1m, drop: 20s }".to_string(),
			],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn window_pane_larger_than_window(
	fragment: Fragment,
	pane_value: String,
	window_value: String,
) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_012".to_string(),
		rql: None,
		message: format!("Pane ({}) must not be larger than the window ({})", pane_value, window_value),
		column: None,
		fragment,
		label: Some("pane too large".to_string()),
		help: Some("Use a pane at most the window duration".to_string()),
		notes: vec![
			"A pane wider than the window cannot fit inside it even once".to_string(),
			"Example: WINDOW ROLLING { count(*) } WITH { duration: 1h, pane: 1m, drop: 20s }".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn window_pane_not_dividing_window(
	fragment: Fragment,
	pane_value: String,
	window_value: String,
) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_013".to_string(),
		rql: None,
		message: format!("Pane ({}) must divide the window ({}) evenly", pane_value, window_value),
		column: None,
		fragment,
		label: Some("pane does not fit".to_string()),
		help: Some("Pick a pane that fits a whole number of times into the duration".to_string()),
		notes: vec![
			"A window made of whole panes enters and leaves each pane as one step".to_string(),
			"Example: WINDOW ROLLING { count(*) } WITH { duration: 3m, pane: 1m, drop: 20s }".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}
