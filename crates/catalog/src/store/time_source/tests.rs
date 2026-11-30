// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, RowShapeField};
use reifydb_value::value::value_type::ValueType;

use super::*;

const DOMAIN: usize = 1;
const TS: usize = 2;

fn shape() -> RowShape {
	RowShape::new(
		RowFamily::Catalog,
		vec![
			RowShapeField::unconstrained("name", ValueType::Utf8),
			RowShapeField::unconstrained("time_domain", ValueType::Uint1),
			RowShapeField::unconstrained("ts", ValueType::Utf8),
		],
	)
}

fn round_trip(time: &TimeSource) -> TimeSource {
	let shape = shape();
	let mut row = shape.allocate_catalog();
	write_time_source(&shape, &mut row, DOMAIN, TS, time);
	read_time_source(&shape, &row, DOMAIN, TS)
}

#[test]
fn an_event_source_round_trips_its_populator() {
	assert_eq!(
		round_trip(&TimeSource::Event {
			ts: "block_time".to_string(),
		}),
		TimeSource::Event {
			ts: "block_time".to_string()
		}
	);
}

#[test]
fn none_and_processing_are_distinguishable_despite_sharing_an_absent_populator() {
	assert_eq!(round_trip(&TimeSource::None), TimeSource::None);
	assert_eq!(round_trip(&TimeSource::Processing), TimeSource::Processing);
	assert_ne!(round_trip(&TimeSource::None), round_trip(&TimeSource::Processing));
}

#[test]
fn an_unwritten_domain_reads_as_none() {
	let shape = shape();
	let row = shape.allocate_catalog();

	assert_eq!(read_time_source(&shape, &row, DOMAIN, TS), TimeSource::None);
}

#[test]
fn an_event_domain_naming_no_column_degrades_to_none() {
	let shape = shape();
	let mut row = shape.allocate_catalog();
	shape.set::<u8>(&mut row, DOMAIN, TimeDomain::Event.to_u8());
	shape.set_none(&mut row, TS);

	assert_eq!(read_time_source(&shape, &row, DOMAIN, TS), TimeSource::None);
}

#[test]
fn the_domain_always_agrees_with_the_populator() {
	for time in [
		TimeSource::None,
		TimeSource::Processing,
		TimeSource::Event {
			ts: "at".to_string(),
		},
	] {
		let read = round_trip(&time);

		assert_eq!(read.domain() == TimeDomain::Event, read.ts().is_some(), "domain and populator disagree");
		assert_eq!(read, time);
	}
}

#[test]
fn writing_the_populator_leaves_other_fields_intact() {
	let shape = shape();
	let mut row = shape.allocate_catalog();
	shape.set_utf8(&mut row, 0, "trades");

	write_time_source(
		&shape,
		&mut row,
		DOMAIN,
		TS,
		&TimeSource::Event {
			ts: "block_time".to_string(),
		},
	);

	assert_eq!(shape.get_utf8(&row, 0), "trades");
}
