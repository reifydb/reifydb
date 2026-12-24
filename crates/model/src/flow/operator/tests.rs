// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use postcard::{from_bytes, to_stdvec};
use reifydb_value::value::duration::Duration;

use super::{LookupObject, OperatorDef};
use crate::{
	common::{JoinType, OnEmpty, WindowKind, WindowSize},
	interface::catalog::id::object::{TableId, ViewId},
	operator_with::{ApplyWith, DistinctWith, Emit, JoinWith, LookupWith, WindowWith, Windows},
};

fn join() -> OperatorDef {
	OperatorDef::Join {
		join_type: JoinType::Inner,
		left: vec![],
		right: vec![],
		alias: None,
		natural: false,
		with: JoinWith::default(),
	}
}

#[test]
fn join_always_requests_ticks() {
	assert!(join().ticks());
}

#[test]
fn apply_always_requests_ticks() {
	let apply = OperatorDef::Apply {
		operator: "compute_swap_volumes".to_string(),
		params: vec![],
		with: ApplyWith::default(),
	};
	assert!(apply.ticks());
}

#[test]
fn append_and_distinct_always_request_ticks() {
	assert!(OperatorDef::Append {}.ticks());
	assert!(OperatorDef::Distinct {
		expressions: vec![],
		with: DistinctWith {},
	}
	.ticks());
}

#[test]
fn sink_ringbuffer_view_always_requests_ticks() {
	assert!(OperatorDef::SinkRingBufferView {
		view: ViewId(1),
		capacity: 1,
	}
	.ticks());
}

#[test]
fn stateless_nodes_do_not_request_ticks() {
	assert!(!OperatorDef::Map {
		expressions: vec![]
	}
	.ticks());
	assert!(!OperatorDef::Filter {
		conditions: vec![]
	}
	.ticks());
}

fn lookup(right: LookupObject) -> OperatorDef {
	OperatorDef::Lookup {
		join_type: JoinType::Left,
		right,
		left: vec![],
		alias: Some("price".to_string()),
		with: LookupWith {
			drop: None,
			forget: Some(Duration::from_seconds(10).unwrap()),
			emit: Emit::Off,
			exact: false,
		},
	}
}

#[test]
fn lookup_always_requests_ticks() {
	assert!(lookup(LookupObject::Table(TableId::persistent(1))).ticks());
}

#[test]
fn lookup_is_not_a_source_and_has_no_source_object() {
	let node = lookup(LookupObject::View(ViewId(7)));
	assert!(!node.is_source());
	assert!(node.source_object_id().is_none());
}

#[test]
fn lookup_discriminator_is_appended_after_every_existing_operator() {
	let node = lookup(LookupObject::Table(TableId::persistent(1)));
	assert_eq!(node.discriminator(), 22);
	assert_eq!(node.label(), "Lookup");
}

#[test]
fn lookup_survives_the_persisted_encoding_with_its_right_object_and_forget() {
	for right in [LookupObject::Table(TableId::persistent(3)), LookupObject::View(ViewId(4))] {
		let node = lookup(right);
		let bytes = to_stdvec(&node).expect("a lookup node must encode");
		let decoded: OperatorDef = from_bytes(&bytes).expect("a lookup node must decode");
		let OperatorDef::Lookup {
			join_type,
			right: decoded_right,
			alias,
			with,
			..
		} = decoded
		else {
			panic!("a lookup must decode as a lookup, got {decoded:?}");
		};
		assert_eq!(join_type, JoinType::Left);
		assert_eq!(decoded_right, right);
		assert_eq!(alias.as_deref(), Some("price"));
		assert_eq!(with.forget, Some(Duration::from_seconds(10).unwrap()));
	}
}

#[test]
fn a_rolling_window_keeps_its_on_empty_action_through_the_persisted_encoding() {
	for on_empty in [OnEmpty::Remove, OnEmpty::Zero] {
		let node = OperatorDef::Window {
			group_by: vec![],
			aggregations: vec![],
			with: WindowWith {
				windows: Windows::Single(
					WindowKind::Rolling {
						size: WindowSize::Duration(Duration::from_minutes(1).unwrap()),
						lag: None,
						pane: Some(Duration::from_seconds(1).unwrap()),
						on_empty,
					},
					None,
				),
				drop: Some(Duration::from_seconds(20).unwrap()),
			},
		};
		let bytes = to_stdvec(&node).expect("a window node must encode");
		let decoded: OperatorDef = from_bytes(&bytes).expect("a window node must decode");
		assert_eq!(decoded, node, "the window node must decode to itself with {on_empty:?}");
	}
}
