// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicU64, Ordering},
};

use reifydb_codec::log::{NodeId, RecordKind, Term};
use reifydb_runtime::{
	context::clock::{Clock, MockClock},
	io::fs::{
		Len, Open,
		memory::MemoryFs,
		testing::{FileId, NoFaults, ReadOutcome, TestingFs, TestingHooks},
	},
};

use super::*;
use crate::{cursor::tests::drain as drain_cursor, index::read, partition::files::remove, reader::log_floor};

const DIR: &str = "/log/p0";
const BASE: LogVersion = LogVersion::new(500);
const BASE_INDEX: LogIndex = LogIndex::new(1);

fn config() -> Config {
	Config {
		segment_bytes: ByteSize::from_bytes(512),
		segment_age: Duration::from_seconds_const(60),
		index_interval: ByteSize::from_bytes(64),
	}
}

fn record(version: u64, payload: &[u8]) -> Record {
	Record::new(
		LogVersion::new(version),
		LogIndex::new(version - BASE.as_u64() + BASE_INDEX.as_u64()),
		Term::new(1),
		DateTime::from_nanos(i64::try_from(1000 + version).expect("test record timestamp fits in i64 nanos")),
		RecordKind::new(0),
		payload.to_vec(),
	)
}

fn fixture() -> (MemoryFs, MockClock, Partition<MemoryFs, Clock>) {
	let fs = MemoryFs::new();
	fs.mkdir(Path::new("/log")).unwrap();
	let mock = MockClock::from_millis(1_000);
	let partition =
		Partition::create(fs.clone(), Clock::Mock(mock.clone()), Path::new(DIR), config(), BASE, BASE_INDEX)
			.unwrap();
	(fs, mock, partition)
}

#[test]
fn a_name_is_twenty_digits_and_round_trips_through_its_base() {
	assert_eq!(log_name(BASE), "00000000000000000500.log");
	assert_eq!(index_name(BASE), "00000000000000000500.index");

	assert_eq!(base_of("00000000000000000500.log"), Some(BASE));
	assert_eq!(base_of("500.log"), None);
	assert_eq!(base_of("00000000000000000500.index"), None);
	assert_eq!(base_of("0000000000000000050x.log"), None);
}

#[test]
fn names_sort_lexically_in_numeric_order() {
	let mut names: Vec<String> =
		[1000u64, 0, 500].into_iter().map(|base| log_name(LogVersion::new(base))).collect();
	names.sort();

	let bases: Vec<Option<LogVersion>> = names.iter().map(|name| base_of(name)).collect();

	assert_eq!(bases, vec![Some(LogVersion::new(0)), Some(BASE), Some(LogVersion::new(1000))]);
}

#[test]
fn a_full_segment_rolls_and_the_sealed_index_carries_the_range() {
	let (fs, _, mut partition) = fixture();
	let first = record(500, &[0u8; 200]);
	let second = record(501, &[0u8; 200]);
	partition.append(&first).unwrap();
	partition.append(&second).unwrap();

	partition.append(&record(502, &[0u8; 200])).unwrap();

	assert_eq!(partition.bases(), [BASE, LogVersion::new(502)]);
	let (header, _) = read(&fs, &Path::new(DIR).join(index_name(BASE))).unwrap();
	assert_eq!(
		header.timestamps,
		Some(TimestampRange {
			min: first.timestamp,
			max: second.timestamp,
		})
	);
	assert_eq!(
		partition.timestamps(),
		Some(TimestampRange {
			min: DateTime::from_nanos(1502),
			max: DateTime::from_nanos(1502),
		})
	);
}

#[test]
fn a_sealed_log_is_truncated_to_what_it_actually_holds() {
	let (fs, _, mut partition) = fixture();
	partition.append(&record(500, &[0u8; 200])).unwrap();
	let sealed_head = partition.segment().head();

	partition.append(&record(501, &[0u8; 400])).unwrap();

	let len = fs.open(&Path::new(DIR).join(log_name(BASE))).unwrap().len().unwrap();
	assert_eq!(len, sealed_head.as_u64());
	assert!(len < config().segment_bytes.as_bytes());
}

#[test]
fn an_aged_segment_rolls_even_though_it_has_room() {
	let (_, clock, mut partition) = fixture();
	partition.append(&record(500, b"small")).unwrap();

	clock.advance_millis(60_000);
	partition.append(&record(501, b"small")).unwrap();

	assert_eq!(partition.bases(), [BASE, LogVersion::new(501)]);
}

#[test]
fn an_empty_segment_never_rolls_on_age() {
	let (_, clock, mut partition) = fixture();

	clock.advance_millis(600_000);
	partition.append(&record(500, b"first")).unwrap();

	assert_eq!(partition.bases(), [BASE]);
}

#[test]
fn route_picks_the_newest_segment_at_or_below_a_version() {
	let (_, _, mut partition) = fixture();
	for version in [500u64, 501, 502, 503] {
		partition.append(&record(version, &[0u8; 200])).unwrap();
	}

	let dir = Path::new(DIR);
	assert_eq!(partition.bases(), [BASE, LogVersion::new(502)]);
	assert_eq!(partition.route(LogVersion::new(501)), dir.join(log_name(BASE)));
	assert_eq!(partition.route(LogVersion::new(502)), dir.join(log_name(LogVersion::new(502))));
	assert_eq!(partition.route(LogVersion::new(900)), dir.join(log_name(LogVersion::new(502))));
	assert_eq!(partition.route(LogVersion::new(1)), dir.join(log_name(BASE)));
}

#[test]
fn reopening_adopts_the_newest_pair_and_rebuilds_the_range() {
	let (fs, mock, mut partition) = fixture();
	partition.append(&record(500, &[0u8; 200])).unwrap();
	partition.append(&record(501, &[0u8; 200])).unwrap();
	partition.append(&record(502, b"in the new segment")).unwrap();
	sync(&fs, partition.dir(), partition.base()).unwrap();

	let (reopened, scan) =
		Partition::<MemoryFs, Clock>::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap();

	assert_eq!(reopened.base(), LogVersion::new(502));
	assert_eq!(scan.records, vec![record(502, b"in the new segment")]);
	assert_eq!(
		reopened.timestamps(),
		Some(TimestampRange {
			min: DateTime::from_nanos(1502),
			max: DateTime::from_nanos(1502),
		})
	);
}

#[test]
fn a_crash_after_seal_but_before_the_next_pair_leaves_a_segment_nothing_fits_in() {
	let (fs, mock, mut partition) = fixture();
	partition.append(&record(500, &[0u8; 200])).unwrap();
	partition.seal().unwrap();

	let (mut reopened, _) =
		Partition::<MemoryFs, Clock>::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap();
	reopened.append(&record(501, b"after the gap")).unwrap();

	assert_eq!(reopened.bases(), [BASE, LogVersion::new(501)]);
}

fn versions<C: ClockNow>(partition: &Partition<MemoryFs, C>) -> Vec<u64> {
	drain(partition).unwrap().iter().map(|record| record.version.as_u64()).collect()
}

fn at_index(version: u64, index: u64) -> Record {
	let mut record = record(version, b"replacement");
	record.index = LogIndex::new(index);
	record
}

fn in_term(version: u64, term: u64) -> Record {
	let mut record = record(version, b"x");
	record.term = Term::new(term);
	record
}

#[test]
fn a_term_below_the_tail_is_refused_and_changes_nothing() {
	let (_, _, mut partition) = fixture();
	partition.append(&in_term(500, 4)).unwrap();

	let error = partition.append(&in_term(501, 3)).unwrap_err();

	assert!(matches!(error, StoreLogError::TermRegression { last, found, .. }
		if last == Term::new(4) && found == Term::new(3)));
	assert_eq!(partition.last_index(), Some(BASE_INDEX));
	assert_eq!(partition.last_term(), Some(Term::new(4)));
	assert_eq!(drain(&partition).unwrap().len(), 1);
}

#[test]
fn a_term_that_holds_or_rises_is_accepted() {
	let (_, _, mut partition) = fixture();

	partition.append(&in_term(500, 4)).unwrap();
	partition.append(&in_term(501, 4)).unwrap();
	partition.append(&in_term(502, 9)).unwrap();

	assert_eq!(partition.last_term(), Some(Term::new(9)));
}

#[test]
fn the_term_guard_survives_a_reopen() {
	let (fs, mock, mut partition) = fixture();
	partition.append(&in_term(500, 4)).unwrap();
	drop(partition);

	let (mut reopened, _) =
		Partition::<MemoryFs, Clock>::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap();
	let error = reopened.append(&in_term(501, 1)).unwrap_err();

	assert!(matches!(error, StoreLogError::TermRegression { .. }));
}

fn rolled() -> (MemoryFs, MockClock, Partition<MemoryFs, Clock>) {
	let (fs, mock, mut partition) = fixture();
	for version in 500..=507 {
		partition.append(&record(version, &[0u8; 200])).unwrap();
	}
	assert_eq!(partition.bases(), [BASE, LogVersion::new(502), LogVersion::new(504), LogVersion::new(506)]);
	(fs, mock, partition)
}

#[test]
fn the_base_index_map_holds_one_entry_per_segment_and_ascends() {
	let (_, _, partition) = rolled();

	assert_eq!(partition.bases().len(), partition.base_indexes().len());
	assert_eq!(partition.base_indexes(), [LogIndex::new(1), LogIndex::new(3), LogIndex::new(5), LogIndex::new(7)]);
}

#[test]
fn the_base_index_map_is_rebuilt_from_disk_on_open() {
	let (fs, mock, partition) = rolled();
	let live = partition.base_indexes().to_vec();
	drop(partition);

	let (reopened, _) =
		Partition::<MemoryFs, Clock>::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap();

	assert_eq!(reopened.base_indexes(), live.as_slice());
}

#[test]
fn a_record_is_found_by_index_in_a_sealed_segment() {
	let (_, _, partition) = rolled();

	let found = partition.record_at(LogIndex::new(3)).unwrap().unwrap();

	assert_eq!(found.version, LogVersion::new(502));
	assert_eq!(found.index, LogIndex::new(3));
}

#[test]
fn a_record_is_found_by_index_in_the_active_segment() {
	let (_, _, partition) = rolled();

	let found = partition.record_at(LogIndex::new(8)).unwrap().unwrap();

	assert_eq!(found.version, LogVersion::new(507));
}

#[test]
fn an_index_above_the_tail_is_absent_rather_than_an_error() {
	let (_, _, partition) = rolled();

	assert!(partition.record_at(LogIndex::new(9)).unwrap().is_none());
}

#[test]
fn an_index_below_the_oldest_segment_is_absent_rather_than_misrouted() {
	let (_, _, mut partition) = rolled();
	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	partition.compact_to(tail).unwrap();
	drop_compacted(&mut partition).unwrap();

	assert_eq!(partition.base_indexes(), [LogIndex::new(7)]);
	assert!(partition.record_at(LogIndex::new(3)).unwrap().is_none());
}

#[test]
fn dropping_from_a_single_segment_partition_costs_no_syscall_at_all() {
	let fs = TestingFs::new(MemoryFs::new(), Arc::new(NoFaults));
	fs.mkdir(Path::new("/log")).unwrap();
	let mock = MockClock::from_millis(1_000);
	let mut partition =
		Partition::create(fs.clone(), Clock::Mock(mock.clone()), Path::new(DIR), config(), BASE, BASE_INDEX)
			.unwrap();
	partition.append(&record(500, &[0u8; 200])).unwrap();
	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	assert_eq!(partition.bases(), [BASE]);
	let before = fs.calls();

	assert_eq!(partition.detach_below(tail, None), []);

	assert_eq!(fs.calls(), before, "a drop with nothing to drop reached the filesystem");
}

#[test]
fn an_index_below_the_oldest_segment_costs_no_syscall_at_all() {
	let fs = TestingFs::new(MemoryFs::new(), Arc::new(NoFaults));
	fs.mkdir(Path::new("/log")).unwrap();
	let mock = MockClock::from_millis(1_000);
	let mut partition =
		Partition::create(fs.clone(), Clock::Mock(mock.clone()), Path::new(DIR), config(), BASE, BASE_INDEX)
			.unwrap();
	for version in 500..=507 {
		partition.append(&record(version, &[0u8; 200])).unwrap();
	}
	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	partition.compact_to(tail).unwrap();
	drop_compacted(&mut partition).unwrap();
	let before = fs.calls();

	assert!(partition.record_at(LogIndex::new(3)).unwrap().is_none());

	assert_eq!(fs.calls(), before, "a lookup below the log floor reached the filesystem");
}

#[test]
fn a_commit_index_advances_and_rides_out_on_the_next_vote() {
	let (fs, mock, mut partition) = fixture();
	for version in 500..=503 {
		partition.append(&record(version, b"x")).unwrap();
	}

	partition.commit(LogIndex::new(3)).unwrap();
	partition
		.save_vote(State {
			term: Term::new(2),
			voted_for: Some(NodeId::new(7)),
			commit_index: partition.commit_index(),
			..State::EMPTY
		})
		.unwrap();
	drop(partition);

	let (reopened, _) =
		Partition::<MemoryFs, Clock>::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap();

	assert_eq!(reopened.commit_index(), LogIndex::new(3));
}

#[test]
fn a_commit_index_above_the_tail_is_refused() {
	let (_, _, mut partition) = fixture();
	partition.append(&record(500, b"x")).unwrap();

	let error = partition.commit(LogIndex::new(2)).unwrap_err();

	assert!(matches!(error, StoreLogError::CommitOutOfRange { high, found, .. }
		if high == LogIndex::new(1) && found == LogIndex::new(2)));
	assert_eq!(partition.commit_index(), LogIndex::ZERO);
}

#[test]
fn a_commit_index_that_goes_backwards_is_refused_rather_than_ignored() {
	let (_, _, mut partition) = fixture();
	for version in 500..=502 {
		partition.append(&record(version, b"x")).unwrap();
	}
	partition.commit(LogIndex::new(3)).unwrap();

	let error = partition.commit(LogIndex::new(1)).unwrap_err();

	assert!(matches!(error, StoreLogError::CommitOutOfRange { low, .. } if low == LogIndex::new(3)));
	assert_eq!(partition.commit_index(), LogIndex::new(3));
}

#[test]
fn a_stored_commit_index_above_the_recovered_tail_is_clamped_when_read() {
	let (fs, mock, mut partition) = fixture();
	partition.append(&record(500, b"x")).unwrap();
	partition
		.save_vote(State {
			term: Term::new(2),
			voted_for: None,
			commit_index: LogIndex::new(9),
			..State::EMPTY
		})
		.unwrap();
	drop(partition);

	let (reopened, _) =
		Partition::<MemoryFs, Clock>::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap();

	assert_eq!(reopened.commit_index(), LogIndex::new(1));
}

#[test]
fn dropping_unlinks_every_sealed_pair_below_the_compaction_point() {
	let (fs, _, mut partition) = rolled();

	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	partition.compact_to(tail).unwrap();
	let dropped = drop_compacted(&mut partition).unwrap();

	assert_eq!(dropped, [BASE, LogVersion::new(502), LogVersion::new(504)]);
	assert_eq!(partition.bases(), [LogVersion::new(506)]);
	for base in dropped {
		assert!(fs.open(&PathBuf::from(DIR).join(log_name(base))).is_err());
		assert!(fs.open(&PathBuf::from(DIR).join(index_name(base))).is_err());
	}
}

#[test]
fn purge_never_unlinks_the_active_segment() {
	let (_, _, mut partition) = fixture();
	partition.append(&record(500, b"only")).unwrap();

	assert_eq!(drop_compacted(&mut partition).unwrap(), []);
	assert_eq!(partition.bases(), [BASE]);
}

#[test]
fn a_sealed_segment_that_is_still_the_active_one_is_never_purged() {
	let (fs, mock, mut partition) = fixture();
	partition.append(&record(500, b"only")).unwrap();
	partition.seal().unwrap();
	drop(partition);
	let (mut reopened, _) = Partition::open(fs.clone(), Clock::Mock(mock), Path::new(DIR), config()).unwrap();

	assert_eq!(drop_compacted(&mut reopened).unwrap(), []);
	assert_eq!(reopened.bases(), [BASE]);
	assert_eq!(drain(&reopened).unwrap().len(), 1);
}

#[test]
fn purge_stops_at_the_first_segment_a_reader_still_needs() {
	let (_, _, mut partition) = rolled();
	partition.register("flow-3").unwrap();
	partition.record("flow-3", LogVersion::new(503)).unwrap();

	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	partition.compact_to(tail).unwrap();
	let dropped = drop_compacted(&mut partition).unwrap();

	assert_eq!(dropped, [BASE]);
	assert_eq!(partition.bases(), [LogVersion::new(502), LogVersion::new(504), LogVersion::new(506)]);
}

#[test]
fn a_reader_that_has_recorded_nothing_holds_every_segment() {
	let (_, _, mut partition) = rolled();
	partition.register("flow-3").unwrap();

	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	partition.compact_to(tail).unwrap();
	assert_eq!(drop_compacted(&mut partition).unwrap(), []);
	assert_eq!(partition.bases().len(), 4);
}

#[test]
fn purging_twice_drops_nothing_the_second_time() {
	let (_, _, mut partition) = rolled();
	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	partition.compact_to(tail).unwrap();
	drop_compacted(&mut partition).unwrap();

	assert_eq!(drop_compacted(&mut partition).unwrap(), []);
	assert_eq!(partition.bases(), [LogVersion::new(506)]);
}

#[test]
fn an_index_whose_log_is_gone_is_swept_on_open() {
	let (fs, mock, partition) = rolled();
	drop(partition);
	remove(&fs, &PathBuf::from(DIR).join(log_name(BASE))).unwrap();

	let (reopened, _) = Partition::open(fs.clone(), Clock::Mock(mock), Path::new(DIR), config()).unwrap();

	assert_eq!(reopened.bases(), [LogVersion::new(502), LogVersion::new(504), LogVersion::new(506)]);
	assert!(fs.open(&PathBuf::from(DIR).join(index_name(BASE))).is_err());
}

#[test]
fn a_truncation_inside_the_active_segment_drops_only_its_tail() {
	let (_, _, mut partition) = rolled();

	partition.truncate_from(LogIndex::new(8)).unwrap();

	assert_eq!(partition.bases(), [BASE, LogVersion::new(502), LogVersion::new(504), LogVersion::new(506)]);
	assert_eq!(partition.last_index(), Some(LogIndex::new(7)));
	assert_eq!(partition.head(), Some(LogVersion::new(506)));
	assert_eq!(versions(&partition), (500..=506).collect::<Vec<_>>());
}

#[test]
fn a_truncation_drops_every_segment_that_starts_at_or_above_the_cut() {
	let (fs, _, mut partition) = rolled();

	partition.truncate_from(LogIndex::new(5)).unwrap();

	assert_eq!(partition.bases(), [BASE, LogVersion::new(502)]);
	assert_eq!(partition.last_index(), Some(LogIndex::new(4)));
	assert_eq!(versions(&partition), vec![500, 501, 502, 503]);
	for base in [LogVersion::new(504), LogVersion::new(506)] {
		assert!(fs.open(&PathBuf::from(DIR).join(log_name(base))).is_err());
		assert!(fs.open(&PathBuf::from(DIR).join(index_name(base))).is_err());
	}
}

#[test]
fn a_cut_on_a_segment_boundary_keeps_the_segment_below_it_whole() {
	let (_, _, mut partition) = rolled();

	partition.truncate_from(LogIndex::new(7)).unwrap();

	assert_eq!(partition.bases(), [BASE, LogVersion::new(502), LogVersion::new(504)]);
	assert_eq!(partition.last_index(), Some(LogIndex::new(6)));
	assert_eq!(versions(&partition), (500..=505).collect::<Vec<_>>());
}

#[test]
fn a_truncation_below_the_oldest_surviving_index_is_refused() {
	let (_, _, mut partition) = rolled();
	let tail = partition.last_index().unwrap();
	partition.commit(tail).unwrap();
	partition.compact_to(tail).unwrap();
	drop_compacted(&mut partition).unwrap();

	let error = partition.truncate_from(LogIndex::new(6)).unwrap_err();

	assert!(matches!(error, StoreLogError::TruncateCommitted { .. }), "{error}");
	assert_eq!(partition.last_index(), Some(LogIndex::new(8)));
	assert_eq!(versions(&partition), (506..=507).collect::<Vec<_>>());
}

#[test]
fn a_cut_at_the_oldest_index_empties_the_partition() {
	let (fs, _, mut partition) = rolled();

	partition.truncate_from(LogIndex::new(1)).unwrap();

	assert_eq!(partition.bases(), [BASE]);
	assert_eq!(partition.base_indexes(), [LogIndex::new(1)]);
	assert_eq!(partition.last_index(), None);
	assert_eq!(partition.head(), None);
	assert!(versions(&partition).is_empty());
	for base in [LogVersion::new(502), LogVersion::new(504), LogVersion::new(506)] {
		assert!(fs.open(&PathBuf::from(DIR).join(log_name(base))).is_err());
	}
}

#[test]
fn an_emptied_partition_takes_records_again() {
	let (_, _, mut partition) = rolled();
	partition.truncate_from(LogIndex::new(1)).unwrap();

	partition.append(&at_index(600, 1)).unwrap();

	assert_eq!(partition.last_index(), Some(LogIndex::new(1)));
	assert_eq!(versions(&partition), vec![600]);
}

#[test]
fn an_emptied_partition_reopens_empty_rather_than_missing() {
	let (fs, mock, mut partition) = rolled();
	partition.truncate_from(LogIndex::new(1)).unwrap();
	drop(partition);

	let (reopened, _) = Partition::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap();

	assert_eq!(reopened.bases(), [BASE]);
	assert_eq!(reopened.last_index(), None);
	assert_eq!(reopened.head(), None);
}

#[test]
fn a_reader_pinned_when_the_partition_empties_is_pulled_back_to_the_start() {
	let (fs, _, mut partition) = rolled();
	partition.register("sub").unwrap();
	partition.record("sub", LogVersion::new(507)).unwrap();

	partition.truncate_from(LogIndex::new(1)).unwrap();

	assert_eq!(version_of(&fs, Path::new(DIR), "sub").unwrap(), LogVersion::ZERO);
}

#[test]
fn a_truncation_at_or_below_the_commit_index_is_refused() {
	let (_, _, mut partition) = rolled();
	partition.commit(LogIndex::new(4)).unwrap();

	let at = partition.truncate_from(LogIndex::new(4)).unwrap_err();
	let below = partition.truncate_from(LogIndex::new(3)).unwrap_err();

	assert!(matches!(at, StoreLogError::TruncateCommitted { .. }), "{at}");
	assert!(matches!(below, StoreLogError::TruncateCommitted { .. }), "{below}");
	assert_eq!(versions(&partition), (500..=507).collect::<Vec<_>>());
	partition.truncate_from(LogIndex::new(5)).unwrap();
}

#[test]
fn a_truncation_above_the_tail_changes_nothing() {
	let (_, _, mut partition) = rolled();

	partition.truncate_from(LogIndex::new(9)).unwrap();

	assert_eq!(partition.bases(), [BASE, LogVersion::new(502), LogVersion::new(504), LogVersion::new(506)]);
	assert_eq!(partition.last_index(), Some(LogIndex::new(8)));
	assert_eq!(versions(&partition), (500..=507).collect::<Vec<_>>());
}

#[test]
fn a_truncated_partition_takes_the_replacement_records() {
	let (_, _, mut partition) = rolled();
	partition.truncate_from(LogIndex::new(7)).unwrap();

	partition.append(&at_index(600, 7)).unwrap();

	assert_eq!(partition.last_index(), Some(LogIndex::new(7)));
	assert_eq!(versions(&partition), vec![500, 501, 502, 503, 504, 505, 600]);
}

#[test]
fn a_truncation_holds_across_a_reopen() {
	let (fs, mock, mut partition) = rolled();
	partition.truncate_from(LogIndex::new(5)).unwrap();
	drop(partition);

	let (reopened, _) = Partition::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap();

	assert_eq!(reopened.bases(), [BASE, LogVersion::new(502)]);
	assert_eq!(reopened.last_index(), Some(LogIndex::new(4)));
	assert_eq!(reopened.head(), Some(LogVersion::new(503)));
}

#[test]
fn a_reader_pinned_above_the_cut_is_pulled_down_to_it() {
	let (fs, _, mut partition) = rolled();
	partition.register("sub").unwrap();
	partition.record("sub", LogVersion::new(507)).unwrap();

	partition.truncate_from(LogIndex::new(6)).unwrap();

	assert_eq!(version_of(&fs, Path::new(DIR), "sub").unwrap(), LogVersion::new(504));
}

#[test]
fn a_reader_below_the_cut_is_left_where_it_is() {
	let (fs, _, mut partition) = rolled();
	partition.register("sub").unwrap();
	partition.record("sub", LogVersion::new(501)).unwrap();

	partition.truncate_from(LogIndex::new(6)).unwrap();

	assert_eq!(version_of(&fs, Path::new(DIR), "sub").unwrap(), LogVersion::new(501));
}

#[test]
fn a_truncated_segment_is_full_so_the_next_append_rolls() {
	let (_, _, mut partition) = rolled();
	partition.truncate_from(LogIndex::new(8)).unwrap();
	let before = partition.bases().len();

	partition.append(&at_index(600, 8)).unwrap();

	assert_eq!(partition.bases().len(), before + 1);
	assert_eq!(partition.base(), LogVersion::new(600));
}

fn termed() -> (MemoryFs, MockClock, Partition<MemoryFs, Clock>) {
	let (fs, mock, mut partition) = fixture();
	for (version, term) in [(500, 1), (501, 2), (502, 3), (503, 4)] {
		partition.append(&in_term(version, term)).unwrap();
	}
	partition.commit(LogIndex::new(3)).unwrap();
	(fs, mock, partition)
}

fn reopen(fs: MemoryFs, mock: MockClock) -> (Partition<MemoryFs, Clock>, Scan) {
	Partition::<MemoryFs, Clock>::open(fs, Clock::Mock(mock), Path::new(DIR), config()).unwrap()
}

#[test]
fn a_compaction_point_carries_the_term_of_the_record_it_names() {
	let (_, _, mut partition) = termed();

	partition.compact_to(LogIndex::new(2)).unwrap();

	let state = partition.vote().state();
	assert_eq!(state.snapshot_index, LogIndex::new(2));
	assert_eq!(state.snapshot_term, Term::new(2));
}

#[test]
fn a_compaction_point_survives_a_reopen() {
	let (fs, mock, mut partition) = termed();
	partition.compact_to(LogIndex::new(3)).unwrap();
	drop(partition);

	let (reopened, _) = reopen(fs, mock);

	assert_eq!(reopened.vote().state().snapshot_index, LogIndex::new(3));
	assert_eq!(reopened.vote().state().snapshot_term, Term::new(3));
}

#[test]
fn a_compaction_point_above_the_commit_index_is_refused() {
	let (_, _, mut partition) = termed();

	let error = partition.compact_to(LogIndex::new(4)).unwrap_err();

	assert!(matches!(error, StoreLogError::CompactOutOfRange { low, high, found, .. }
		if low == LogIndex::ZERO && high == LogIndex::new(3) && found == LogIndex::new(4)));
	assert_eq!(partition.vote().state().snapshot_index, LogIndex::ZERO);
}

#[test]
fn a_compaction_point_never_moves_backwards() {
	let (_, _, mut partition) = termed();
	partition.compact_to(LogIndex::new(3)).unwrap();

	let error = partition.compact_to(LogIndex::new(2)).unwrap_err();

	assert!(matches!(error, StoreLogError::CompactOutOfRange { low, found, .. }
		if low == LogIndex::new(3) && found == LogIndex::new(2)));
	assert_eq!(partition.vote().state().snapshot_index, LogIndex::new(3));
}

#[test]
fn purge_drops_nothing_until_a_compaction_point_exists() {
	let (_, _, mut partition) = rolled();
	partition.commit(LogIndex::new(8)).unwrap();

	assert_eq!(drop_compacted(&mut partition).unwrap(), []);
	assert_eq!(partition.bases().len(), 4);
}

#[test]
fn purge_drops_only_the_segments_wholly_below_the_compaction_point() {
	let (_, _, mut partition) = rolled();
	partition.commit(LogIndex::new(8)).unwrap();
	partition.compact_to(LogIndex::new(4)).unwrap();

	assert_eq!(drop_compacted(&mut partition).unwrap(), [BASE, LogVersion::new(502)]);
	assert_eq!(partition.base_indexes(), [LogIndex::new(5), LogIndex::new(7)]);

	partition.compact_to(LogIndex::new(5)).unwrap();
	assert_eq!(drop_compacted(&mut partition).unwrap(), []);

	partition.compact_to(LogIndex::new(6)).unwrap();
	assert_eq!(drop_compacted(&mut partition).unwrap(), [LogVersion::new(504)]);
	assert_eq!(partition.base_indexes(), [LogIndex::new(7)]);
}

#[test]
fn an_emptied_log_answers_its_tail_from_the_compaction_point() {
	let (_, _, mut partition) = rolled();
	partition.commit(LogIndex::new(4)).unwrap();
	partition.compact_to(LogIndex::new(4)).unwrap();
	drop_compacted(&mut partition).unwrap();
	partition.truncate_from(LogIndex::new(5)).unwrap();

	assert_eq!(versions(&partition), Vec::<u64>::new());
	assert_eq!(partition.last_index(), Some(LogIndex::new(4)));
	assert_eq!(partition.last_term(), Some(Term::new(1)));
	assert_eq!(partition.commit_index(), LogIndex::new(4));
}

#[test]
fn a_rebase_empties_the_log_and_restarts_it_above_the_snapshot() {
	let (fs, _, mut partition) = rolled();

	partition.rebase(LogIndex::new(20), Term::new(5)).unwrap();

	assert_eq!(versions(&partition), Vec::<u64>::new());
	assert_eq!(partition.bases(), [BASE]);
	assert_eq!(partition.base_indexes(), [LogIndex::new(21)]);
	assert_eq!(partition.last_index(), Some(LogIndex::new(20)));
	assert_eq!(partition.last_term(), Some(Term::new(5)));
	assert_eq!(partition.commit_index(), LogIndex::new(20));
	assert_eq!(partition.head(), None);
	for base in [502, 504, 506] {
		assert!(fs.open(&PathBuf::from(DIR).join(log_name(LogVersion::new(base)))).is_err());
		assert!(fs.open(&PathBuf::from(DIR).join(index_name(LogVersion::new(base)))).is_err());
	}
}

#[test]
fn a_rebased_partition_takes_the_entry_after_the_snapshot_and_nothing_else() {
	let (_, _, mut partition) = rolled();
	partition.rebase(LogIndex::new(20), Term::new(5)).unwrap();

	let error = partition.append(&at_index(600, 22)).unwrap_err();
	assert!(matches!(error, StoreLogError::IndexGap { expected, .. } if expected == LogIndex::new(21)));
	let mut stale = at_index(600, 21);
	stale.term = Term::new(4);
	let error = partition.append(&stale).unwrap_err();
	assert!(matches!(error, StoreLogError::TermRegression { last, .. } if last == Term::new(5)));

	let mut next = at_index(600, 21);
	next.term = Term::new(5);
	partition.append(&next).unwrap();

	assert_eq!(versions(&partition), [600]);
	assert_eq!(
		partition.record_at(LogIndex::new(21)).unwrap().map(|found| found.version),
		Some(LogVersion::new(600))
	);
	assert_eq!(partition.record_at(LogIndex::new(20)).unwrap(), None);
}

#[test]
fn a_rebase_survives_a_reopen() {
	let (fs, mock, mut partition) = rolled();
	partition.rebase(LogIndex::new(20), Term::new(5)).unwrap();
	let mut next = at_index(600, 21);
	next.term = Term::new(5);
	partition.append(&next).unwrap();
	drop(partition);

	let (reopened, scan) = reopen(fs, mock);

	assert_eq!(scan.records.len(), 1);
	assert_eq!(reopened.bases(), [BASE]);
	assert_eq!(reopened.base_indexes(), [LogIndex::new(21)]);
	assert_eq!(reopened.last_index(), Some(LogIndex::new(21)));
	assert_eq!(reopened.last_term(), Some(Term::new(5)));
	assert_eq!(reopened.commit_index(), LogIndex::new(20));
	assert_eq!(reopened.record_at(LogIndex::new(20)).unwrap(), None);
}

#[test]
fn a_snapshot_saved_ahead_of_the_log_empties_it_on_open() {
	let (fs, mock, mut partition) = rolled();
	partition
		.save_vote(State {
			commit_index: LogIndex::new(20),
			snapshot_index: LogIndex::new(20),
			snapshot_term: Term::new(5),
			..State::EMPTY
		})
		.unwrap();
	drop(partition);

	let (reopened, scan) = reopen(fs.clone(), mock);

	assert!(scan.records.is_empty());
	assert_eq!(versions(&reopened), Vec::<u64>::new());
	assert_eq!(reopened.bases(), [BASE]);
	assert_eq!(reopened.base_indexes(), [LogIndex::new(21)]);
	assert_eq!(reopened.last_index(), Some(LogIndex::new(20)));
	assert_eq!(reopened.last_term(), Some(Term::new(5)));
	for base in [502, 504, 506] {
		assert!(fs.open(&PathBuf::from(DIR).join(log_name(LogVersion::new(base)))).is_err());
	}
}

#[test]
fn a_snapshot_the_log_already_covers_leaves_it_alone_on_open() {
	let (fs, mock, mut partition) = rolled();
	partition.commit(LogIndex::new(8)).unwrap();
	partition.compact_to(LogIndex::new(4)).unwrap();
	drop(partition);

	let (reopened, _) = reopen(fs, mock);

	assert_eq!(versions(&reopened), (500..=507).collect::<Vec<_>>());
	assert_eq!(reopened.bases().len(), 4);
	assert_eq!(reopened.last_index(), Some(LogIndex::new(8)));
}

#[test]
fn a_snapshot_at_the_tail_leaves_the_log_alone_on_open() {
	let (fs, mock, mut partition) = rolled();
	partition.commit(LogIndex::new(8)).unwrap();
	partition.compact_to(LogIndex::new(8)).unwrap();
	drop(partition);

	let (reopened, _) = reopen(fs, mock);

	assert_eq!(versions(&reopened), (500..=507).collect::<Vec<_>>());
	assert_eq!(reopened.last_index(), Some(LogIndex::new(8)));
}

#[test]
fn a_rebase_pulls_a_pinned_reader_back_to_the_start() {
	let (fs, _, mut partition) = rolled();
	partition.register("sub").unwrap();
	partition.record("sub", LogVersion::new(507)).unwrap();

	partition.rebase(LogIndex::new(20), Term::new(5)).unwrap();

	assert_eq!(version_of(&fs, Path::new(DIR), "sub").unwrap(), LogVersion::ZERO);
}

pub(crate) fn drain<F: Filesystem + Open + ReadDir, C: ClockNow>(
	partition: &Partition<F, C>,
) -> Result<Vec<Record>, StoreLogError> {
	drain_cursor(&partition.fs, &partition.dir)
}

pub(crate) fn drop_compacted<F, C>(partition: &mut Partition<F, C>) -> Result<Vec<LogVersion>, StoreLogError>
where
	F: Filesystem + Create + Mkdir + Open + OpenMut + ReadDir + Rename + SyncDir + Unlink,
	C: ClockNow,
{
	// Detaching forgets the files and deleting unlinks them; a caller that skips the second half leaks them on
	// disk.
	let point = partition.vote().state().snapshot_index;
	let pinned = log_floor(&partition.fs, &partition.dir)?;
	let bases = partition.detach_below(point, pinned);
	files::delete_bases(&partition.fs, &partition.dir, &bases)?;
	Ok(bases)
}

#[derive(Default)]
struct Reads(AtomicU64);

impl TestingHooks for Reads {
	fn on_pread(&self, _file: FileId, _offset: u64, _len: usize) -> ReadOutcome {
		self.0.fetch_add(1, Ordering::SeqCst);
		ReadOutcome::Clean
	}
}

fn one_file_with_one_anchor(reads: Arc<Reads>, records: u64) -> Partition<TestingFs, Clock> {
	let fs = TestingFs::new(MemoryFs::new(), reads);
	fs.mkdir(Path::new("/log")).unwrap();
	let one_file_one_anchor = Config {
		segment_bytes: ByteSize::from_bytes(1 << 20),
		segment_age: Duration::from_seconds_const(60),
		index_interval: ByteSize::from_bytes(1 << 20),
	};
	let mut partition = Partition::create(
		fs,
		Clock::Mock(MockClock::from_millis(1_000)),
		Path::new(DIR),
		one_file_one_anchor,
		BASE,
		BASE_INDEX,
	)
	.unwrap();
	for at in 0..records {
		partition.append(&record(BASE.as_u64() + at, &[7u8; 100])).unwrap();
	}
	assert_eq!(partition.bases(), [BASE], "precondition: every record sits in one file");
	partition
}

fn reads_to_find_the_second_record(followers: u64) -> u64 {
	let reads = Arc::new(Reads::default());
	let partition = one_file_with_one_anchor(reads.clone(), 2 + followers);
	reads.0.store(0, Ordering::SeqCst);

	let found = partition.record_at(LogIndex::new(2)).unwrap().unwrap();

	assert_eq!(found.version, LogVersion::new(501));
	reads.0.load(Ordering::SeqCst)
}

#[test]
fn finding_a_record_never_reads_the_records_that_follow_it_to_the_end_of_the_file() {
	// The cleanup looks one record up under the log lock, so a lookup that reads on to the end of a full file
	// stalls every commit.
	let few = reads_to_find_the_second_record(100);
	let many = reads_to_find_the_second_record(800);

	assert_eq!(many, few, "the lookup read more of the file because more records followed the one it wanted");
}

#[test]
fn a_record_far_past_its_index_entry_is_still_found_and_one_past_the_tail_is_absent() {
	// The lookup reads in small steps, so a step that loses its place returns the wrong record or never ends.
	let partition = one_file_with_one_anchor(Arc::new(Reads::default()), 100);

	let found = partition.record_at(LogIndex::new(70)).unwrap().unwrap();

	assert_eq!(found.version, LogVersion::new(569));
	assert_eq!(found.index, LogIndex::new(70));
	assert_eq!(
		partition.record_at(LogIndex::new(100)).unwrap().map(|last| last.version),
		Some(LogVersion::new(599))
	);
	assert!(partition.record_at(LogIndex::new(101)).unwrap().is_none());
}
