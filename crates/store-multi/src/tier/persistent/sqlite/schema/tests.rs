// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::RangeBounds;

use reifydb_codec::key::encoded::EncodedKeyRange;
use reifydb_model::{
	interface::catalog::id::buffer::SeriesId,
	key::{
		any::TaggedKey,
		series::{SeriesRowKeyRange, partitioned::PartitionedSeriesRowKeyRange},
	},
	partition::partition_of_exact_values,
};
use reifydb_value::value::{Value, partition::Partition};

use super::*;

fn storage() -> StorageId {
	StorageId::series(SeriesId::persistent(7))
}

#[allow(clippy::disallowed_methods)]
fn part(v: &str) -> Partition {
	partition_of_exact_values(&[Value::Utf8(v.to_string())]).unwrap()
}

fn tags() -> Vec<Option<u8>> {
	vec![None, Some(0), Some(1), Some(7), Some(255)]
}

fn series_universe() -> Vec<EncodedKey> {
	let mut out = Vec::new();
	for tag in tags() {
		for key in [0u64, 1, 5, 100, u64::MAX] {
			for sequence in [0u64, 1, 3, u64::MAX] {
				out.push(SeriesRowKey {
					storage: storage(),
					variant_tag: tag,
					key,
					sequence,
				}
				.encode());
			}
		}
	}
	out
}

fn partitions() -> Vec<Partition> {
	vec![
		Partition::from_encoded(&[0]),
		Partition::from_encoded(&[0, 0]),
		Partition::from_encoded(&[0, 0xff]),
		Partition::from_encoded(&[1]),
		part("us"),
		part("eu"),
		part("a partition value far longer than the inline form can hold"),
		Partition::from_encoded(&u128::to_be_bytes(u128::MAX)),
	]
}

fn partitioned_universe() -> Vec<EncodedKey> {
	let mut out = Vec::new();
	for partition in partitions() {
		for tag in tags() {
			for key in [0u64, 5, u64::MAX] {
				for sequence in [0u64, 2, u64::MAX] {
					out.push(PartitionedSeriesRowKey {
						storage: storage(),
						partition: partition.clone(),
						variant_tag: tag,
						key,
						sequence,
					}
					.encode());
				}
			}
		}
	}
	out
}

fn byte_bound(bound: &Bound<EncodedKey>) -> Bound<&[u8]> {
	match bound {
		Bound::Included(key) => Bound::Included(key.as_slice()),
		Bound::Excluded(key) => Bound::Excluded(key.as_slice()),
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn columns_of(schema: SqliteSchema, key: &EncodedKey) -> Vec<KeyColumn> {
	match schema {
		SqliteSchema::Series => {
			let c = series_ident_of(key.as_slice()).expect("a series key decodes").to_sql_columns();
			vec![KeyColumn::Int(c.variant_tag), KeyColumn::Int(c.key), KeyColumn::Int(c.sequence)]
		}
		_ => {
			let c = partitioned_series_ident_of(key.as_slice())
				.expect("a partitioned series key decodes")
				.to_sql_columns();
			vec![
				KeyColumn::Bytes(c.partition),
				KeyColumn::Int(c.variant_tag),
				KeyColumn::Int(c.key),
				KeyColumn::Int(c.sequence),
			]
		}
	}
}

fn selected_by_columns(schema: SqliteSchema, universe: &[EncodedKey], range: &EncodedKeyRange) -> Vec<usize> {
	let widths = series_suffix_widths(schema).expect("a series schema names its field widths");
	let header = series_storage_header(schema, storage()).expect("a series schema names its header");
	let partitioned = schema == SqliteSchema::PartitionedSeries;
	let bounds = series_range_bounds(
		header.as_slice(),
		widths,
		partitioned,
		byte_bound(&range.start),
		byte_bound(&range.end),
	)
	.expect("every bound this suite builds is a bound of the table it names");
	let (lower, upper) = match bounds {
		SeriesRangeBounds::Empty => return Vec::new(),
		SeriesRangeBounds::Range {
			lower,
			upper,
		} => (lower, upper),
	};
	universe.iter()
		.enumerate()
		.filter(|(_, key)| {
			let columns = columns_of(schema, key);
			let above = match &lower {
				Bound::Included(v) => columns >= *v,
				Bound::Excluded(v) => columns > *v,
				Bound::Unbounded => true,
			};
			let below = match &upper {
				Bound::Included(v) => columns <= *v,
				Bound::Excluded(v) => columns < *v,
				Bound::Unbounded => true,
			};
			above && below
		})
		.map(|(i, _)| i)
		.collect()
}

fn selected_by_bytes(universe: &[EncodedKey], range: &EncodedKeyRange) -> Vec<usize> {
	universe.iter().enumerate().filter(|(_, key)| range.contains(key)).map(|(i, _)| i).collect()
}

fn assert_agrees(schema: SqliteSchema, universe: &[EncodedKey], range: &EncodedKeyRange, label: &str) -> usize {
	let by_bytes = selected_by_bytes(universe, range);
	let by_columns = selected_by_columns(schema, universe, range);
	assert_eq!(
		by_bytes, by_columns,
		"{label}: the narrow column range must select exactly the rows the encoded byte range does"
	);
	by_bytes.len()
}

#[test]
fn the_column_tuple_orders_a_series_key_exactly_as_its_encoded_bytes_do() {
	let mut by_bytes = series_universe();
	by_bytes.sort_by_key(|key| key.as_slice().to_vec());
	let mut by_columns = series_universe();
	by_columns.sort_by_key(|key| columns_of(SqliteSchema::Series, key));
	assert_eq!(by_bytes, by_columns);

	let mut partitioned_by_bytes = partitioned_universe();
	partitioned_by_bytes.sort_by_key(|key| key.as_slice().to_vec());
	let mut partitioned_by_columns = partitioned_universe();
	partitioned_by_columns.sort_by_key(|key| columns_of(SqliteSchema::PartitionedSeries, key));
	assert_eq!(partitioned_by_bytes, partitioned_by_columns);
}

#[test]
fn an_absent_variant_tag_sorts_after_every_present_one_in_both_orders() {
	let none = SeriesRowKey {
		storage: storage(),
		variant_tag: None,
		key: 5,
		sequence: 0,
	}
	.encode();
	let tagged = SeriesRowKey {
		storage: storage(),
		variant_tag: Some(0),
		key: 5,
		sequence: 0,
	}
	.encode();
	assert!(tagged.as_slice() < none.as_slice());
	assert!(
		columns_of(SqliteSchema::Series, &tagged) < columns_of(SqliteSchema::Series, &none),
		"an absent tag must sort last in the column order too"
	);
}

#[test]
fn a_storage_only_start_bound_admits_every_row_of_its_table() {
	let universe = series_universe();
	let range = SeriesRowKeyRange::full_scan(storage(), None).encode();
	let header = series_storage_header(SqliteSchema::Series, storage()).unwrap();
	assert_eq!(
		range.start,
		Bound::Included(header.clone()),
		"a full scan start must be the bare storage header, which is the shape this test pins"
	);
	let selected = assert_agrees(SqliteSchema::Series, &universe, &range, "series full scan");
	assert_eq!(selected, universe.len(), "a full scan must reach every row");
}

#[test]
fn a_tag_only_start_bound_admits_exactly_that_tag_and_everything_after_it() {
	let universe = series_universe();
	for tag in [0u8, 1, 7, 255] {
		let range = SeriesRowKeyRange::scan_range(storage(), true, Some(tag), None, None, None).encode();
		let selected = assert_agrees(
			SqliteSchema::Series,
			&universe,
			&range,
			&format!("series tag only start, tag {tag}"),
		);
		assert!(selected > 0, "tag {tag} names rows that exist, so the range must not be empty");
		for i in selected_by_columns(SqliteSchema::Series, &universe, &range) {
			let row_tag = series_ident_of(universe[i].as_slice()).unwrap().variant_tag();
			assert!(
				row_tag.is_none_or(|t| t <= tag),
				"tag {tag} must not admit a row tagged {row_tag:?}, which sorts before it"
			);
		}
		assert_eq!(
			selected == universe.len(),
			tag == 255,
			"only the lowest tag in the descending order opens the scan to every row"
		);
	}
}

#[test]
fn a_tag_and_key_start_bound_stops_short_of_the_next_key() {
	let universe = series_universe();
	for key_end in [1u64, 5, 100, u64::MAX] {
		let range = SeriesRowKeyRange::scan_range(storage(), true, Some(7), None, Some(key_end), None).encode();
		let selected = assert_agrees(
			SqliteSchema::Series,
			&universe,
			&range,
			&format!("series tag and key start, key_end {key_end}"),
		);
		assert!(selected > 0, "key_end {key_end} leaves rows below it, so the range must not be empty");
	}
}

#[test]
fn a_full_key_end_bound_keeps_every_sequence_of_its_key() {
	let universe = series_universe();
	for (key_start, key_end) in [(Some(1u64), None), (Some(5), Some(100)), (Some(0), Some(u64::MAX))] {
		let range = SeriesRowKeyRange::scan_range(storage(), true, Some(7), key_start, key_end, None).encode();
		let selected = assert_agrees(
			SqliteSchema::Series,
			&universe,
			&range,
			&format!("series bounded scan {key_start:?}..{key_end:?}"),
		);
		assert!(selected > 0, "a bounded scan over populated keys must not be empty");
	}
}

#[test]
fn an_untagged_bounded_scan_admits_only_untagged_rows() {
	let universe = series_universe();
	let range = SeriesRowKeyRange::scan_range(storage(), false, None, Some(1), Some(100), None).encode();
	let selected = assert_agrees(SqliteSchema::Series, &universe, &range, "series untagged bounded scan");
	assert!(selected > 0);
	for i in selected_by_columns(SqliteSchema::Series, &universe, &range) {
		assert_eq!(
			series_ident_of(universe[i].as_slice()).unwrap().variant_tag(),
			None,
			"an untagged bounded scan must not admit a tagged row"
		);
	}
}

#[test]
fn a_cursor_start_bound_excludes_the_row_it_names() {
	let universe = series_universe();
	let cursor = TaggedKey::from(SeriesRowKey {
		storage: storage(),
		variant_tag: Some(7),
		key: 5,
		sequence: 1,
	});
	let range = SeriesRowKeyRange::scan_range(storage(), true, Some(7), None, None, Some(&cursor)).encode();
	let selected = assert_agrees(SqliteSchema::Series, &universe, &range, "series resumed scan");
	assert!(selected > 0);
	let index = universe.iter().position(|key| *key == cursor.encode()).expect("the cursor row is in the universe");
	assert!(
		!selected_by_columns(SqliteSchema::Series, &universe, &range).contains(&index),
		"the cursor row itself must not be replayed"
	);
}

#[test]
fn a_range_that_names_no_rows_translates_to_no_rows() {
	let universe = series_universe();
	let range = SeriesRowKeyRange::scan_range(storage(), false, None, None, Some(0), None).encode();
	assert_eq!(selected_by_bytes(&universe, &range), Vec::<usize>::new());
	assert_eq!(selected_by_columns(SqliteSchema::Series, &universe, &range), Vec::<usize>::new());
}

#[test]
fn a_bound_that_names_a_different_object_is_read_as_an_edge_not_as_a_key() {
	let widths = series_suffix_widths(SqliteSchema::Series).unwrap();
	let header = series_storage_header(SqliteSchema::Series, storage()).unwrap();
	let end = SeriesRowKeyRange::full_scan(storage(), None).encode().end;
	let bounds = series_range_bounds(header.as_slice(), widths, false, Bound::Unbounded, byte_bound(&end)).unwrap();
	match bounds {
		SeriesRangeBounds::Range {
			upper: Bound::Unbounded,
			..
		} => {}
		_ => panic!("the past the end edge of a storage must translate to an open upper bound"),
	}
}

fn partial_key(schema: SqliteSchema, prefix_len: usize, key: &EncodedKey) -> EncodedKey {
	let header = series_storage_header(schema, storage()).unwrap();
	EncodedKey::new(&key.as_slice()[..header.len() + prefix_len])
}

#[test]
fn a_partial_upper_bound_excludes_every_row_that_extends_it() {
	let universe = series_universe();
	let boundary = SeriesRowKey {
		storage: storage(),
		variant_tag: Some(7),
		key: 5,
		sequence: 0,
	}
	.encode();
	for prefix_len in [0usize, 2, 10] {
		let partial = partial_key(SqliteSchema::Series, prefix_len, &boundary);
		for end in [Bound::Included(partial.clone()), Bound::Excluded(partial.clone())] {
			let range = EncodedKeyRange::new(Bound::Unbounded, end);
			assert_agrees(
				SqliteSchema::Series,
				&universe,
				&range,
				&format!("partial upper bound of {prefix_len} suffix bytes"),
			);
		}
	}
}

#[test]
fn a_partial_lower_bound_admits_every_row_that_extends_it() {
	let universe = series_universe();
	let boundary = SeriesRowKey {
		storage: storage(),
		variant_tag: Some(7),
		key: 5,
		sequence: 0,
	}
	.encode();
	for prefix_len in [0usize, 2, 10] {
		let partial = partial_key(SqliteSchema::Series, prefix_len, &boundary);
		for start in [Bound::Included(partial.clone()), Bound::Excluded(partial.clone())] {
			let range = EncodedKeyRange::new(start, Bound::Unbounded);
			assert_agrees(
				SqliteSchema::Series,
				&universe,
				&range,
				&format!("partial lower bound of {prefix_len} suffix bytes"),
			);
		}
	}
}

#[test]
fn a_full_key_bound_honours_its_own_inclusivity() {
	let universe = series_universe();
	let boundary = SeriesRowKey {
		storage: storage(),
		variant_tag: Some(7),
		key: 5,
		sequence: 1,
	}
	.encode();
	for range in [
		EncodedKeyRange::new(Bound::Included(boundary.clone()), Bound::Unbounded),
		EncodedKeyRange::new(Bound::Excluded(boundary.clone()), Bound::Unbounded),
		EncodedKeyRange::new(Bound::Unbounded, Bound::Included(boundary.clone())),
		EncodedKeyRange::new(Bound::Unbounded, Bound::Excluded(boundary.clone())),
	] {
		assert_agrees(SqliteSchema::Series, &universe, &range, "full key bound");
	}
	let included = EncodedKeyRange::new(Bound::Included(boundary.clone()), Bound::Unbounded);
	let excluded = EncodedKeyRange::new(Bound::Excluded(boundary.clone()), Bound::Unbounded);
	assert_eq!(
		selected_by_columns(SqliteSchema::Series, &universe, &included).len(),
		selected_by_columns(SqliteSchema::Series, &universe, &excluded).len() + 1,
		"excluding a full key must drop exactly the row it names"
	);
}

#[test]
fn a_partitioned_partial_bound_follows_the_same_rule_at_every_byte() {
	let universe = partitioned_universe();
	for partition in partitions() {
		let boundary = PartitionedSeriesRowKey {
			storage: storage(),
			partition: partition.clone(),
			variant_tag: Some(7),
			key: 5,
			sequence: 0,
		}
		.encode();
		let header = series_storage_header(SqliteSchema::PartitionedSeries, storage()).unwrap();
		// a cut inside the partition bytes must select what the byte range selects, never a neighbour
		// partition.
		for prefix_len in 0..boundary.len() - header.len() {
			let partial = partial_key(SqliteSchema::PartitionedSeries, prefix_len, &boundary);
			for bound in [Bound::Included(partial.clone()), Bound::Excluded(partial.clone())] {
				assert_agrees(
					SqliteSchema::PartitionedSeries,
					&universe,
					&EncodedKeyRange::new(bound.clone(), Bound::Unbounded),
					&format!("{partition:?}: partial lower bound of {prefix_len} bytes"),
				);
				assert_agrees(
					SqliteSchema::PartitionedSeries,
					&universe,
					&EncodedKeyRange::new(Bound::Unbounded, bound),
					&format!("{partition:?}: partial upper bound of {prefix_len} bytes"),
				);
			}
		}
	}
}

#[test]
fn a_start_bound_past_the_end_of_the_table_selects_nothing() {
	let widths = series_suffix_widths(SqliteSchema::Series).unwrap();
	let header = series_storage_header(SqliteSchema::Series, storage()).unwrap();
	let past_the_end = SeriesRowKeyRange::full_scan(storage(), None).encode().end;
	let bounds = series_range_bounds(header.as_slice(), widths, false, byte_bound(&past_the_end), Bound::Unbounded)
		.unwrap();
	assert!(
		matches!(bounds, SeriesRangeBounds::Empty),
		"a start bound above every row must select nothing, not everything"
	);
}

#[test]
fn a_partitioned_full_scan_reaches_every_partition() {
	let universe = partitioned_universe();
	let range = PartitionedSeriesRowKeyRange::full_scan(storage()).encode();
	let selected = assert_agrees(SqliteSchema::PartitionedSeries, &universe, &range, "partitioned full scan");
	assert_eq!(selected, universe.len());
}

#[test]
fn a_partition_prefix_range_admits_exactly_one_partition() {
	let universe = partitioned_universe();
	for partition in partitions() {
		let range = PartitionedSeriesRowKeyRange::partition_range(storage(), partition.clone()).encode();
		let selected = assert_agrees(
			SqliteSchema::PartitionedSeries,
			&universe,
			&range,
			&format!("partition range {partition:?}"),
		);
		assert!(selected > 0, "every partition in the universe holds rows");
		for i in selected_by_columns(SqliteSchema::PartitionedSeries, &universe, &range) {
			assert_eq!(
				partitioned_series_ident_of(universe[i].as_slice()).unwrap().partition(),
				partition,
				"a partition range must not admit a row of another partition"
			);
		}
	}
}

#[test]
fn a_partitioned_scan_translates_every_partial_shape_it_emits() {
	let universe = partitioned_universe();
	let cursor = TaggedKey::from(PartitionedSeriesRowKey {
		storage: storage(),
		partition: part("us"),
		variant_tag: Some(7),
		key: 5,
		sequence: 0,
	});
	let cases: Vec<(&str, EncodedKeyRange)> = vec![
		(
			"partition and tag",
			PartitionedSeriesRowKeyRange::scan_range(
				storage(),
				part("us"),
				true,
				Some(7),
				None,
				None,
				None,
			)
			.encode(),
		),
		(
			"partition, tag and key end",
			PartitionedSeriesRowKeyRange::scan_range(
				storage(),
				part("us"),
				true,
				Some(7),
				None,
				Some(5),
				None,
			)
			.encode(),
		),
		(
			"partition, tag and both key bounds",
			PartitionedSeriesRowKeyRange::scan_range(
				storage(),
				part("us"),
				true,
				Some(7),
				Some(0),
				Some(u64::MAX),
				None,
			)
			.encode(),
		),
		(
			"partition untagged with key bounds",
			PartitionedSeriesRowKeyRange::scan_range(
				storage(),
				part("us"),
				false,
				None,
				Some(0),
				Some(u64::MAX),
				None,
			)
			.encode(),
		),
		(
			"resumed partition scan",
			PartitionedSeriesRowKeyRange::partition_scan_range(storage(), part("us"), Some(&cursor))
				.encode(),
		),
		("resumed full scan", PartitionedSeriesRowKeyRange::full_scan_range(storage(), Some(&cursor)).encode()),
	];
	for (label, range) in cases {
		assert_agrees(SqliteSchema::PartitionedSeries, &universe, &range, label);
	}
}

#[test]
fn a_suffix_longer_than_a_key_is_refused_rather_than_truncated() {
	let widths = series_suffix_widths(SqliteSchema::Series).unwrap();
	let header = series_storage_header(SqliteSchema::Series, storage()).unwrap();
	let mut too_long = SeriesRowKey {
		storage: storage(),
		variant_tag: Some(1),
		key: 1,
		sequence: 1,
	}
	.encode()
	.to_vec();
	too_long.push(0x00);
	assert!(series_range_bounds(header.as_slice(), widths, false, Bound::Included(&too_long), Bound::Unbounded)
		.is_none());
}

use reifydb_core::interface::store::{EntryKind, EntryLayout};
use reifydb_model::interface::catalog::id::object::TableId;
use reifydb_value::value::row_number::RowNumber;

use crate::tier::persistent::sqlite::entry::{SqliteSchema, sqlite_schema};

fn bound_storage() -> StorageId {
	StorageId::Table(TableId::persistent(2))
}

fn partition_prefix(partition: u8) -> Vec<u8> {
	match PartitionedRowKey::partition_range(bound_storage(), Partition::from_encoded(&[partition])).encode().start
	{
		Bound::Included(key) | Bound::Excluded(key) => key.as_slice().to_vec(),
		Bound::Unbounded => panic!("a partition range has no start bound"),
	}
}

fn partition_row(partition: u8, row: u64) -> Vec<u8> {
	PartitionedRowKey::encoded(bound_storage(), Partition::from_encoded(&[partition]), RowNumber(row))
		.as_slice()
		.to_vec()
}

fn row_bounds(start: Bound<&[u8]>, end: Bound<&[u8]>) -> PartitionedRangeBounds {
	let header = partitioned_row_header(bound_storage());
	partitioned_range_bounds(header.as_slice(), start, end).expect("every bound here names the bound storage")
}

#[test]
fn a_partition_prefix_to_a_row_of_the_same_partition_is_an_exact_partition() {
	let prefix = partition_prefix(7);
	let end = partition_row(7, 5);
	for (sent, expected) in [
		(Bound::Excluded(end.as_slice()), Bound::Excluded(row_to_sql(5))),
		(Bound::Included(end.as_slice()), Bound::Included(row_to_sql(5))),
	] {
		match row_bounds(Bound::Included(prefix.as_slice()), sent) {
			PartitionedRangeBounds::ExactPartition {
				partition,
				lower_row,
				upper_row,
			} => {
				assert_eq!(partition, vec![7]);
				// the prefix start must admit every row of the partition, so it is the lowest stored
				// row.
				assert_eq!(lower_row, Bound::Included(i64::MIN));
				assert_eq!(upper_row, expected);
			}
			_ => panic!("a range inside one partition was not classified as an exact partition"),
		}
	}

	let start = partition_row(7, 9);
	match row_bounds(Bound::Excluded(start.as_slice()), Bound::Included(end.as_slice())) {
		PartitionedRangeBounds::ExactPartition {
			lower_row,
			upper_row,
			..
		} => {
			assert_eq!(lower_row, Bound::Excluded(row_to_sql(9)));
			assert_eq!(upper_row, Bound::Included(row_to_sql(5)));
		}
		_ => panic!("a row to row range inside one partition was not classified as an exact partition"),
	}
}

#[test]
fn a_whole_partition_range_is_an_exact_partition_with_no_upper_row() {
	for partition in partitions() {
		let range = PartitionedRowKey::partition_range(bound_storage(), partition.clone()).encode();
		match row_bounds(byte_bound(&range.start), byte_bound(&range.end)) {
			PartitionedRangeBounds::ExactPartition {
				partition: found,
				lower_row,
				upper_row,
			} => {
				// a whole partition scan must take the single partition path, otherwise it reads as an
				// open range.
				assert_eq!(found, partition.as_bytes());
				assert_eq!(lower_row, Bound::Included(i64::MIN));
				assert_eq!(upper_row, Bound::Unbounded);
			}
			_ => panic!("the range of {partition:?} was not classified as an exact partition"),
		}
	}
}

#[test]
fn a_range_ending_at_a_row_of_another_partition_is_not_an_exact_partition() {
	let prefix = partition_prefix(7);
	for other in [6u8, 8] {
		let end = partition_row(other, 5);
		assert!(
			matches!(
				row_bounds(Bound::Included(prefix.as_slice()), Bound::Excluded(end.as_slice())),
				PartitionedRangeBounds::Open { .. }
			),
			"a range from partition 7 to a row of partition {other} must stay open"
		);
	}
}

#[test]
fn a_partition_prefix_start_on_the_open_path_is_a_real_bound() {
	let prefix = partition_prefix(7);
	let end = partition_row(9, 5);
	for start in [Bound::Included(prefix.as_slice()), Bound::Excluded(prefix.as_slice())] {
		match row_bounds(start, Bound::Excluded(end.as_slice())) {
			PartitionedRangeBounds::Open {
				lower,
				upper,
			} => {
				assert_eq!(lower, Bound::Included((vec![7], i64::MIN)));
				assert_eq!(upper, Bound::Excluded((vec![9], row_to_sql(5))));
			}
			_ => panic!("a range across partitions was not classified as open"),
		}
	}
}

#[test]
fn a_partition_prefix_end_on_the_open_path_is_a_real_bound() {
	let start = partition_row(7, 5);
	let prefix = partition_prefix(9);
	for end in [Bound::Included(prefix.as_slice()), Bound::Excluded(prefix.as_slice())] {
		match row_bounds(Bound::Excluded(start.as_slice()), end) {
			PartitionedRangeBounds::Open {
				lower,
				upper,
			} => {
				assert_eq!(lower, Bound::Excluded((vec![7], row_to_sql(5))));
				assert_eq!(upper, Bound::Excluded((vec![9], i64::MIN)));
			}
			_ => panic!("a range across partitions was not classified as open"),
		}
	}
}

#[test]
fn a_higher_row_stores_a_lower_integer() {
	assert!(row_to_sql(1) > row_to_sql(2));
	assert!(row_to_sql(2) > row_to_sql(u64::MAX));
	assert!(row_to_sql(0) > row_to_sql(1));
}

#[test]
fn the_stored_integer_round_trips_across_the_whole_range() {
	for row in [0u64, 1, 2, 42, i64::MAX as u64, u64::MAX / 2, u64::MAX - 1, u64::MAX] {
		assert_eq!(row_from_sql(row_to_sql(row)), row, "row {row} did not survive the mapping");
	}
}

#[test]
fn the_stored_order_matches_the_encoded_key_order() {
	let storage = StorageId::table(TableId::persistent(1));
	let mut rows: Vec<u64> = vec![7, 1, 900, 0, 42, u64::MAX];

	let mut by_key = rows.clone();
	by_key.sort_by_key(|r| RowKey::encoded(storage, RowNumber(*r)).as_slice().to_vec());

	rows.sort_by_key(|r| row_to_sql(*r));

	assert_eq!(rows, by_key, "the stored integer must sort exactly as the encoded key does");
}

#[test]
fn the_stored_partition_and_row_order_as_the_encoded_key_does() {
	let mut keys = Vec::new();
	for partition in partitions() {
		for row in [0u64, 1, 42, u64::MAX] {
			keys.push(PartitionedRowKey::encoded(bound_storage(), partition.clone(), RowNumber(row)));
		}
	}
	let stored = |key: &EncodedKey| {
		let ident = partitioned_ident_of(key.as_slice()).expect("a partitioned row key decodes");
		(ident.partition().as_bytes().to_vec(), row_to_sql(ident.row().0))
	};
	let mut by_key = keys.clone();
	by_key.sort_by_key(|key| key.as_slice().to_vec());
	// the key escapes zero bytes and the blob does not, so the two orders must still agree.
	keys.sort_by_key(stored);
	assert_eq!(keys, by_key);
}

#[test]
fn a_row_range_keeps_the_start_below_the_end() {
	let storage = StorageId::table(TableId::persistent(1));
	let start = RowKey::encoded(storage, RowNumber(9));
	let end = RowKey::encoded(storage, RowNumber(2));
	assert!(start.as_slice() < end.as_slice(), "row 9 must encode below row 2");

	let bounds = row_range_bounds(Bound::Included(start.as_slice()), Bound::Included(end.as_slice()));
	match (bounds.lower, bounds.upper) {
		(Bound::Included(lower), Bound::Included(upper)) => {
			assert!(lower < upper, "the start must bound below and the end above");
			assert_eq!(row_from_sql(lower), 9);
			assert_eq!(row_from_sql(upper), 2);
		}
		other => panic!("expected two included bounds, got {other:?}"),
	}
}

#[test]
fn the_static_row_mapping_follows_the_layout_not_the_storage_kind() {
	assert_eq!(
		sqlite_schema(EntryKind::Source(StorageId::table(TableId::persistent(1)), EntryLayout::Row)),
		SqliteSchema::Row
	);
	assert_eq!(sqlite_schema(EntryKind::Source(StorageId::view(1), EntryLayout::Row)), SqliteSchema::Row);
	assert_eq!(
		sqlite_schema(EntryKind::Source(StorageId::series(SeriesId::persistent(1)), EntryLayout::Series)),
		SqliteSchema::Blob
	);
	assert_eq!(sqlite_schema(EntryKind::Source(StorageId::view(1), EntryLayout::Series)), SqliteSchema::Blob);
	assert_eq!(
		sqlite_schema(EntryKind::PartitionedSource(StorageId::table(TableId::persistent(1)), EntryLayout::Row)),
		SqliteSchema::Partitioned
	);
	assert_eq!(
		sqlite_schema(EntryKind::PartitionedSource(StorageId::view(1), EntryLayout::Row)),
		SqliteSchema::Partitioned
	);
}
