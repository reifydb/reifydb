// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::view::Row;
use reifydb_flow_async::operator::TargetedDiffs;
use reifydb_model::{
	common::OperatorClass,
	interface::{
		catalog::flow::OperatorId,
		change::{ChangeOrigin, Diff},
	},
};
use reifydb_sdk::flow::{
	operator::context::Target,
	port::{EmitDiff, HostPort, PortColumn},
};
use reifydb_testing::sdk::{in_process::counting::CountingHost, operator::change::trigger};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		blob::Blob,
		constraint::{TypeConstraint, precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		dictionary::DictionaryEntryId,
		duration::Duration,
		time::Time,
		value_type::ValueType,
	},
};

use super::EmitCheck;
use crate::{
	dispatcher::HostDispatcher,
	tests::{Fixture, MINTS, OPERATOR, WIRES, Wire, at, emitted, layout, mint_cell, mint_id_type},
};

fn column(name: &str, type_constraint: TypeConstraint) -> PortColumn {
	PortColumn {
		name: name.to_string(),
		type_constraint,
		description: String::new(),
		dictionary_of: None,
	}
}

fn declared() -> EmitCheck {
	EmitCheck::declared(
		"scripted",
		&[
			column("total", TypeConstraint::of(ValueType::Int64)),
			column("label", TypeConstraint::optional_of(ValueType::Utf8)),
		],
	)
}

fn emit_on(wire: Wire, output: &EmitCheck, diffs: Vec<EmitDiff>) -> Result<TargetedDiffs, ValueError> {
	let mut fixture = Fixture::new();
	fixture.dictionary(&[Value::utf8("usdc")]);
	let mut host = fixture.host();
	let mut dispatcher = HostDispatcher::new(&mut host, OPERATOR, OperatorClass::Nostate, output);
	for diff in diffs {
		wire.reach(&mut dispatcher, |host| host.emit(diff))?;
	}
	dispatcher.finish()
}

fn all(diff: Diff) -> EmitDiff {
	EmitDiff {
		target: Target::All,
		diff,
	}
}

fn insert(output: &EmitCheck, row: Row) -> [Result<TargetedDiffs, ValueError>; WIRES.len()] {
	WIRES.map(|wire| emit_on(wire, output, vec![all(Diff::insert(vec![row.clone()]))]))
}

fn sound(number: u64) -> Row {
	emitted([Value::Int64(5), Value::utf8("a")], number)
}

fn refused(output: &EmitCheck, row: Row, reason: &str) {
	for (wire, answer) in WIRES.into_iter().zip(insert(output, row)) {
		let failure = answer.expect_err(reason).to_string();
		assert!(failure.contains(reason), "over {wire:?}: {failure}");
	}
}

#[test]
fn sound_rows_leave_the_call_as_they_were_emitted() {
	// Order, kind, target and content of the diffs are what the children of the operator read.
	let none = emitted([Value::Int64(6), Value::none_of(ValueType::Utf8)], 2);
	let member = |member, diff| EmitDiff {
		target: Target::Member(member),
		diff,
	};
	for wire in WIRES {
		let diffs = vec![Diff::update(vec![sound(1)], vec![none.clone()]), Diff::remove(vec![sound(3)])];
		let answer = emit_on(wire, &declared(), diffs.iter().cloned().map(all).collect()).unwrap();
		assert_eq!(answer.iter().cloned().collect::<Vec<_>>(), diffs, "{wire:?}");

		let targeted = vec![member(1, Diff::insert(vec![sound(4)])), member(0, Diff::insert(vec![sound(5)]))];
		let TargetedDiffs::PerMember(members) = emit_on(wire, &declared(), targeted).unwrap() else {
			panic!("member emits must stay per member over {wire:?}");
		};
		let of = |member: usize| members[member].iter().cloned().collect::<Vec<_>>();
		assert_eq!((of(0), of(1)), (vec![Diff::insert(vec![sound(5)])], vec![Diff::insert(vec![sound(4)])]));
	}
}

#[test]
fn a_row_that_does_not_match_the_declared_columns_is_refused_before_it_is_read() {
	// A cell a reader trusts and does not find, or finds in another type, is a panic far away from the guest.
	let time = Value::DateTime(at(1));
	let bare = |cells: Vec<Value>| Row::new(Vec::new().into(), cells.into());
	let label = || Value::utf8("a");
	refused(&declared(), bare(vec![]), "a row of 0 cells");
	refused(&declared(), bare(vec![time.clone()]), "a row of 1 cells");
	refused(&declared(), emitted([Value::Int64(5)], 1), "emits 1 columns but declares 2 output columns");
	refused(&declared(), emitted([Value::Int64(5), label(), label()], 1), "emits 3 columns but declares 2");
	refused(
		&declared(),
		emitted([Value::Uint64(5), label()], 1),
		"emits total of Uint64 but declares total of Int64",
	);
	refused(&declared(), emitted([Value::none_of(ValueType::Int64), label()], 1), "column total is not optional");
	refused(
		&declared(),
		emitted([Value::Int64(5), Value::none_of(ValueType::Blob)], 1),
		"emits label of Blob but declares label of Utf8",
	);
	refused(
		&declared(),
		bare(vec![Value::Int64(5), label(), Value::Int64(1), time.clone()]),
		"does not end in a row number and a time",
	);
	refused(
		&declared(),
		bare(vec![Value::Int64(5), label(), Value::Uint64(1), Value::none_of(ValueType::DateTime)]),
		"does not end in a row number and a time",
	);
}

#[test]
fn a_row_over_stored_base_rows_is_refused() {
	// Readers of an emitted row look only at its cells, so a base row would be read past its end.
	let change = trigger();
	let stored = change.diffs[0].post().unwrap()[0].clone();
	assert!(!stored.bases().is_empty(), "precondition: the trigger row has a base");
	refused(&declared(), stored.clone(), "over 1 base rows");
	refused(&EmitCheck::declared("scripted", &[]), stored, "over 1 base rows");
}

#[test]
fn every_row_of_every_diff_is_checked_on_both_sides() {
	// A check of only the first row, the first diff or the post side lets a hostile row through.
	let bad = || emitted([Value::Int64(5)], 9);
	let cases = [
		vec![Diff::insert(vec![sound(1), bad()])],
		vec![Diff::insert(vec![sound(1)]), Diff::insert(vec![bad()])],
		vec![Diff::remove(vec![bad()])],
		vec![Diff::update(vec![bad()], vec![sound(1)])],
		vec![Diff::update(vec![sound(1)], vec![bad()])],
	];
	for diffs in cases {
		for wire in WIRES {
			let answer = emit_on(wire, &declared(), diffs.iter().cloned().map(all).collect());
			let failure = answer.expect_err("one bad row fails the call").to_string();
			assert!(failure.contains("emits 1 columns"), "over {wire:?}: {failure}");
		}
	}
}

#[test]
fn a_diff_the_host_must_name_or_pair_itself_is_refused() {
	// A forged origin attributes rows to another operator, an unpaired update has no row to replace.
	let forged = Diff::Insert {
		post: Arc::from(vec![sound(1)]),
		origin: Some(ChangeOrigin::Flow(OperatorId(3))),
	};
	for wire in WIRES {
		let failure = emit_on(wire, &declared(), vec![all(forged.clone())]).unwrap_err().to_string();
		assert!(failure.contains("names an origin"), "over {wire:?}: {failure}");
	}
	let unpaired = Diff::Update {
		pre: Arc::from(vec![sound(1)]),
		post: Arc::from(vec![]),
		origin: None,
	};
	let failure = emit_on(Wire::Direct, &declared(), vec![all(unpaired.clone())]).unwrap_err().to_string();
	assert!(failure.contains("an update of 1 pre rows and 0 post rows"), "{failure}");
	for wire in [Wire::Bytes, Wire::ExternC] {
		let answer = emit_on(wire, &declared(), vec![all(unpaired.clone())]);
		answer.expect_err("the codec refuses an unpaired update");
	}
}

#[test]
fn an_emit_to_all_and_to_one_member_in_one_call_is_refused() {
	for wire in WIRES {
		let mixed = vec![
			all(Diff::insert(vec![sound(1)])),
			EmitDiff {
				target: Target::Member(0),
				diff: Diff::insert(vec![sound(2)]),
			},
		];
		let failure = emit_on(wire, &declared(), mixed).unwrap_err().to_string();
		assert!(failure.contains("to all children and to single members"), "over {wire:?}: {failure}");
	}
}

#[test]
fn a_decimal_is_accepted_when_it_fits_the_declared_precision_and_scale() {
	// A passed through decimal keeps the scale of its input, so equal parameters are too strict.
	let output = EmitCheck::declared(
		"scripted",
		&[column("price", TypeConstraint::of(ValueType::decimal(Precision::new(4), Scale::new(2))))],
	);
	let decimal = |text: &str| Value::Decimal(text.parse::<Decimal>().unwrap());
	for answer in insert(&output, emitted([decimal("1.5")], 1)) {
		answer.expect("a decimal of a smaller scale fits");
	}
	refused(&output, emitted([decimal("12345.5")], 1), "emits price of");
}

#[test]
fn a_dictionary_id_must_have_the_width_of_the_bound_dictionary() {
	// An id of another width either does not fit the stored column or never equals the id it stands for.
	let mut output = EmitCheck::declared("scripted", &[column("mint", TypeConstraint::of(mint_id_type()))]);
	output.bind(&layout(&[("mint", mint_id_type(), false, Some(MINTS))]));
	for answer in insert(&output, emitted([mint_cell(DictionaryEntryId::U32(1))], 1)) {
		answer.expect("an id of the dictionary's own width is sound");
	}
	refused(&output, emitted([mint_cell(DictionaryEntryId::U64(1))], 1), "emits mint of");
}

#[test]
fn the_id_width_of_a_dictionary_is_looked_up_once_per_bind() {
	// Without the kept width every emitted batch pays a catalog lookup per dictionary column.
	let mut fixture = Fixture::new();
	fixture.dictionary(&[Value::utf8("usdc")]);
	let bound = layout(&[("mint", mint_id_type(), false, Some(MINTS))]);
	let mut output = EmitCheck::declared("scripted", &[column("mint", TypeConstraint::of(mint_id_type()))]);
	for bind in 1..=2 {
		output.bind(&bound);
		let mut calls = Vec::new();
		for number in 1..=3 {
			let mut host = CountingHost::new(fixture.host(), &mut calls);
			let mut dispatcher = HostDispatcher::new(&mut host, OPERATOR, OperatorClass::Nostate, &output);
			let row = emitted([mint_cell(DictionaryEntryId::U32(1))], number);
			dispatcher.emit(all(Diff::insert(vec![row.clone(), row]))).unwrap();
			dispatcher.finish().unwrap();
		}
		assert_eq!(calls, [("dictionary_id_type", 1)], "lookups after bind {bind}");
	}
}

#[test]
fn a_cell_is_accepted_only_in_a_column_of_its_own_type() {
	// The column decides by the shape of the cell alone, so two types that shared one shape would let wrong cells
	// in.
	let cells = [
		Value::Bool(true),
		Value::utf8("a"),
		Value::Blob(Blob::new(vec![1])),
		Value::Int8(1),
		Value::Int16(1),
		Value::Int32(1),
		Value::Int64(1),
		Value::Int128(1),
		Value::Uint8(1),
		Value::Uint16(1),
		Value::Uint32(1),
		Value::Uint64(1),
		Value::Uint128(1),
		Value::float32(1.0f32),
		Value::float64(1.0f64),
		Value::Date(Date::default()),
		Value::DateTime(DateTime::default()),
		Value::Time(Time::default()),
		Value::Duration(Duration::default()),
		Value::Decimal(Decimal::from(1i64)),
		mint_cell(DictionaryEntryId::U32(1)),
	];
	for declared in &cells {
		let output =
			EmitCheck::declared("scripted", &[column("cell", TypeConstraint::of(declared.get_type()))]);
		for cell in &cells {
			for answer in insert(&output, emitted([cell.clone()], 1)) {
				assert_eq!(answer.is_ok(), cell == declared, "{cell:?} in a column of {declared:?}");
			}
		}
	}
}

#[test]
fn a_rebound_column_forgets_the_id_width_of_its_old_dictionary() {
	// A width kept from the old dictionary would refuse every id of the new one.
	let mut output = EmitCheck::declared("scripted", &[column("mint", TypeConstraint::of(mint_id_type()))]);
	output.bind(&layout(&[("mint", mint_id_type(), false, Some(MINTS))]));
	refused(&output, emitted([mint_cell(DictionaryEntryId::U64(1))], 1), "emits mint of");
	output.bind(&layout(&[("mint", mint_id_type(), false, None)]));
	for answer in insert(&output, emitted([mint_cell(DictionaryEntryId::U64(1))], 1)) {
		answer.expect("a column without a dictionary holds ids of any width");
	}
}

#[test]
fn an_operator_that_declares_no_output_is_held_to_the_layout_it_inherits() {
	// Its rows are read through the layout of its input, whatever the guest thinks it emits.
	let mut output = EmitCheck::declared("scripted", &[]);
	for answer in insert(&output, sound(1)) {
		answer.expect("nobody reads these rows, so any cells pass");
	}
	output.bind(&layout(&[("total", ValueType::Int64, false, None)]));
	refused(&output, sound(1), "emits 2 columns but declares 1");
	for answer in insert(&output, emitted([Value::Int64(5)], 1)) {
		answer.expect("a row of the inherited layout is sound");
	}
}
