// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn the_error_id_pins_the_source_line_so_two_tickets_from_one_seam_collapse() {
	let origin = Origin::new("crates/store-operator/src/commit/buffer.rs", 214, 9);

	assert_eq!(origin.error_id(), "ERR-buffer:214");
	assert_eq!(
		Origin::new("crates/store-operator/src/commit/buffer.rs", 214, 77).error_id(),
		"ERR-buffer:214",
		"the column must not enter the id, or a formatting change would fork the ticket"
	);
}

#[test]
fn a_report_without_an_origin_still_renders_an_id_rather_than_dying() {
	let report = FatalReport::new(FatalKind::Panic, "something impossible");

	assert_eq!(report.error_id(), "ERR-unknown");
	assert!(report.render().contains("id:        ERR-unknown"));
}

#[test]
fn the_render_carries_every_field_a_ticket_needs() {
	let rendered = FatalReport::new(FatalKind::Invariant, "source watermark moved backwards: 9 -> 4")
		.component("flow supervisor")
		.origin(Origin::new("crates/flow/src/x.rs", 12, 3))
		.backtrace("0: reifydb_flow::x::apply\n1: reifydb_runtime::pool::run")
		.with("flow", "7")
		.render();

	assert!(rendered.contains(FATAL_BANNER), "the banner is what makes the block greppable in a log");
	assert!(rendered.contains("id:        ERR-x:12"));
	assert!(rendered.contains("kind:      invariant violated"));
	assert!(rendered.contains("component: flow supervisor"));
	assert!(rendered.contains("reason:    source watermark moved backwards: 9 -> 4"));
	assert!(rendered.contains("location:  crates/flow/src/x.rs:12:3"));
	assert!(rendered.contains("flow:      7"), "caller context must survive into the report");
	assert!(rendered.contains("0: reifydb_flow::x::apply"));
	assert!(rendered.contains(ISSUE_URL), "a report nobody can file is not a report");
	assert!(rendered.contains(env!("CARGO_PKG_VERSION")));
	assert!(rendered.trim_end().ends_with(FATAL_FOOTER));
}

#[test]
fn a_missing_backtrace_says_how_to_get_one_instead_of_going_silent() {
	let rendered = FatalReport::new(FatalKind::Error, "storage flush failed").render();

	assert!(rendered.contains("RUST_BACKTRACE=1"));
}

#[test]
fn the_thread_is_recorded_because_the_hook_fires_far_from_the_caller() {
	let rendered = FatalReport::new(FatalKind::Panic, "boom").render();

	assert!(rendered.contains("thread:    "));
}
