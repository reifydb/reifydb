// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::tag::ValueKind;
use reifydb_model::interface::flow::OperatorCapability;
use reifydb_value::value::{
	Value, constraint::TypeConstraint, datetime::DateTime, row_number::RowNumber, value_type::ValueType,
};

use super::{NODE, host::MemoryHost, info, page, text};
use crate::{
	error::SdkError,
	flow::{
		operator::{
			OperatorMetadata,
			binding::context::PortContext,
			column::{operator::OperatorColumn, row::Row, sink::RowSink},
			context::{GuestEmit, GuestEmitContext, Target},
			parameter::OperatorParameter,
		},
		port::HostPort,
	},
	row,
};

const NUMBER: [RowNumber; 1] = [RowNumber(3)];
const TIME: [DateTime; 1] = [DateTime::MIN];

struct Declared;

impl OperatorMetadata for Declared {
	const NAME: &'static str = "declared";
	const VERSION: &'static str = "1";
	const DESCRIPTION: &'static str = "declares two columns";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "id",
			type_constraint: TypeConstraint::of(ValueType::Uint64),
			description: "",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "note",
			type_constraint: TypeConstraint::optional_of(ValueType::Utf8),
			description: "",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = &[];
}

struct Right {
	id: u64,
	note: Option<String>,
}

row!(Right {
	id: u64,
	note: Option<String>
});

struct Short {
	id: u64,
}

row!(Short {
	id: u64
});

struct Mistyped {
	id: u32,
	note: Option<String>,
}

row!(Mistyped {
	id: u32,
	note: Option<String>
});

struct Required {
	id: u64,
	note: String,
}

row!(Required {
	id: u64,
	note: String
});

fn declared<P: HostPort>(port: &mut P) -> PortContext<'_, P> {
	PortContext::of::<Declared>(port, NODE, info(), page(1))
}

fn right() -> Right {
	Right {
		id: 5,
		note: None,
	}
}

fn refused<R: Row>(row: &R, expected: &str) {
	let mut host = MemoryHost::new(NODE);
	let emits: [fn(&mut PortContext<'_, MemoryHost>, &R) -> Result<(), SdkError>; 3] = [
		|ctx, row| ctx.emit_insert(Target::All, [row], &NUMBER, &TIME),
		|ctx, row| ctx.emit_remove(Target::All, [row], &NUMBER, &TIME),
		|ctx, row| ctx.emit_update(Target::All, [row], [row], &NUMBER, &TIME, &TIME),
	];
	for emit in emits {
		let mut ctx = declared(&mut host);
		let refused = emit(&mut ctx, row);
		assert!(matches!(refused, Err(SdkError::DeclarationMismatch(_))), "{refused:?}");
		assert_eq!(text(refused), expected);
		ctx.emit_insert(Target::All, [&right()], &NUMBER, &TIME).unwrap();
		assert_eq!(text(ctx.finish()), expected, "an operator that drops the error must still fail");
	}
	assert_eq!(host.emitted.len(), 3, "only the three rows that match may cross");
}

#[test]
fn rows_that_differ_from_the_declared_output_never_cross_and_always_fail_the_call() {
	refused(
		&Short {
			id: 1,
		},
		"declared emits 1 columns but declares 2 output columns",
	);
	refused(
		&Mistyped {
			id: 1,
			note: None,
		},
		"declared emits id of Uint32 but declares id of Uint64",
	);
	refused(
		&Required {
			id: 1,
			note: String::new(),
		},
		"declared emits note with optional false but declares note with optional true",
	);
}

#[test]
fn an_emitted_row_carries_its_values_its_number_and_its_time() {
	let mut host = MemoryHost::new(NODE);
	let mut ctx = declared(&mut host);
	ctx.emit_insert(Target::Member(4), [&right()], &NUMBER, &TIME).unwrap();
	ctx.finish().unwrap();
	let [emitted] = host.emitted.as_slice() else {
		panic!("one diff must cross, got {:?}", host.emitted);
	};
	assert_eq!(emitted.target, Target::Member(4));
	let post = emitted.diff.post().unwrap();
	assert_eq!(
		post[0].overlay(),
		[Value::Uint64(5), Value::none_of(ValueType::Utf8), Value::Uint64(3), Value::DateTime(TIME[0])]
	);
}

#[test]
fn an_emit_of_no_rows_never_crosses() {
	let mut host = MemoryHost::new(NODE);
	let mut ctx = declared(&mut host);
	let none: [&Right; 0] = [];
	ctx.emit_insert(Target::All, none, &[], &[]).unwrap();
	ctx.emit_update(Target::All, none, none, &[], &[], &[]).unwrap();
	ctx.emit_remove(Target::All, none, &[], &[]).unwrap();
	assert!(host.calls.is_empty());
}

#[test]
fn an_emit_whose_columns_disagree_with_its_row_numbers_never_crosses() {
	let mut host = MemoryHost::new(NODE);
	let mut ctx = declared(&mut host);
	assert_eq!(
		text(ctx.emit_insert(Target::All, [&right()], &[], &[])),
		"Invalid input: emit of 1 rows with 0 row numbers"
	);
	let mut emit = ctx.insert_emit::<Right>(Target::All, 1).unwrap();
	emit.sink().push_u64(0, 1).unwrap();
	assert_eq!(text(emit.finish(&NUMBER, &TIME)), "Invalid input: column note holds 0 cells in an emit of 1 rows");
	let mut emit = ctx.insert_emit::<Right>(Target::All, 1).unwrap();
	assert_eq!(text(emit.sink().push_none(0)), "Invalid input: column id is not optional and cannot hold none");
	assert!(host.calls.is_empty());
}

struct Blobbed;

impl Row for Blobbed {
	const COLUMNS: &'static [(&'static str, ValueKind, bool)] = &[("id", ValueKind::Any, false)];

	fn encode_into<S: RowSink>(&self, _sink: &mut S) -> Result<(), SdkError> {
		Ok(())
	}
}

#[test]
fn a_column_type_no_sink_supports_is_refused_before_a_row_is_built() {
	let mut host = MemoryHost::new(NODE);
	let mut ctx = declared(&mut host);
	let refused = ctx.insert_emit::<Blobbed>(Target::All, 1).map(|_| ());
	assert_eq!(text(refused), "Not implemented: a row sink does not support column type Any");
	assert!(ctx.finish().is_err(), "an operator that drops the error must still fail");
}
