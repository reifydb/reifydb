// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	factory::time::at_millis,
	value::{duration::Duration, row_number::RowNumber},
};

use super::{Insertion, Member, OpenSession, OpenSessions, Removal};
use crate::{factory::coord::event_coord_at_millis, operator::state::seal::coord::Coord, window::coord::ByDateTime};

fn sessions() -> OpenSessions<ByDateTime> {
	OpenSessions::new(Duration::from_milliseconds_const(1_000))
}

fn id(millis: i64) -> u64 {
	event_coord_at_millis(millis).to_order()
}

fn member(millis: i64, row: u64) -> Member<ByDateTime> {
	Member {
		at: event_coord_at_millis(millis),
		row: RowNumber(row),
	}
}

fn far_past() -> ByDateTime {
	event_coord_at_millis(0)
}

fn seeded(points: &[(i64, u64)]) -> OpenSessions<ByDateTime> {
	let mut open = sessions();
	for &(millis, row) in points {
		open.insert(event_coord_at_millis(millis), RowNumber(row), far_past());
	}
	open
}

fn bounds(open: &OpenSessions<ByDateTime>) -> Vec<(u64, ByDateTime, ByDateTime, usize)> {
	open.sessions().iter().map(|s| (s.id, s.start, s.last, s.members.len())).collect()
}

#[test]
fn removing_the_bridge_row_splits_the_session_and_the_back_half_gets_a_new_id() {
	let mut open = seeded(&[(10_000, 1), (10_800, 2), (11_600, 3)]);
	assert_eq!(bounds(&open), vec![(id(10_000), event_coord_at_millis(10_000), event_coord_at_millis(11_600), 3)]);

	let removal = open.remove(id(10_000), RowNumber(2)).unwrap();

	assert_eq!(
		removal,
		Some(Removal::Split {
			kept: id(10_000),
			moved: OpenSession {
				id: id(11_600),
				start: event_coord_at_millis(11_600),
				last: event_coord_at_millis(11_600),
				members: vec![member(11_600, 3)],
			},
		})
	);
	assert_eq!(
		bounds(&open),
		vec![
			(id(10_000), event_coord_at_millis(10_000), event_coord_at_millis(10_000), 1),
			(id(11_600), event_coord_at_millis(11_600), event_coord_at_millis(11_600), 1),
		]
	);
}

#[test]
fn removing_an_end_row_shrinks_the_bounds_so_a_later_row_one_gap_away_opens_a_new_session() {
	let mut open = seeded(&[(11_000, 1), (11_200, 2)]);

	assert_eq!(open.remove(id(11_000), RowNumber(2)).unwrap(), Some(Removal::Shrunk(id(11_000))));
	assert_eq!(bounds(&open), vec![(id(11_000), event_coord_at_millis(11_000), event_coord_at_millis(11_000), 1)]);
	assert_eq!(open.insert(event_coord_at_millis(12_050), RowNumber(2), far_past()), Insertion::Opened(id(12_050)));
}

#[test]
fn removing_the_only_member_empties_the_session_and_drops_it() {
	let mut open = seeded(&[(10_000, 1)]);

	assert_eq!(open.remove(id(10_000), RowNumber(1)).unwrap(), Some(Removal::Emptied(id(10_000))));
	assert!(open.sessions().is_empty());
}

#[test]
fn a_row_exactly_one_gap_after_the_last_member_opens_a_new_session() {
	let open = seeded(&[(11_100, 1), (12_100, 2)]);

	assert_eq!(
		bounds(&open),
		vec![
			(id(11_100), event_coord_at_millis(11_100), event_coord_at_millis(11_100), 1),
			(id(12_100), event_coord_at_millis(12_100), event_coord_at_millis(12_100), 1)
		]
	);
}

#[test]
fn a_row_within_the_gap_of_two_sessions_merges_them_and_the_earlier_one_survives() {
	let mut open = seeded(&[(11_100, 1), (12_100, 2)]);

	let insertion = open.insert(event_coord_at_millis(11_650), RowNumber(3), far_past());

	assert_eq!(
		insertion,
		Insertion::Merged {
			survivor: id(11_100),
			absorbed: vec![OpenSession {
				id: id(12_100),
				start: event_coord_at_millis(12_100),
				last: event_coord_at_millis(12_100),
				members: vec![member(12_100, 2)],
			}],
		}
	);
	assert_eq!(
		open.sessions(),
		&[OpenSession {
			id: id(11_100),
			start: event_coord_at_millis(11_100),
			last: event_coord_at_millis(12_100),
			members: vec![member(11_100, 1), member(11_650, 3), member(12_100, 2)],
		}]
	);
}

#[test]
fn a_row_that_reaches_only_one_session_extends_it_at_either_end() {
	let mut open = seeded(&[(10_000, 1)]);

	assert_eq!(
		open.insert(event_coord_at_millis(9_500), RowNumber(2), far_past()),
		Insertion::Extended(id(10_000))
	);
	assert_eq!(
		open.insert(event_coord_at_millis(10_900), RowNumber(3), far_past()),
		Insertion::Extended(id(10_000))
	);
	assert_eq!(bounds(&open), vec![(id(10_000), event_coord_at_millis(9_500), event_coord_at_millis(10_900), 3)]);
}

#[test]
fn a_bridge_into_a_closed_session_is_refused_and_leaves_the_open_session_untouched() {
	let mut open = seeded(&[(10_000, 1), (11_300, 2)]);

	let closed = open.close(event_coord_at_millis(11_100));

	assert_eq!(closed.iter().map(|s| s.id).collect::<Vec<_>>(), vec![id(10_000)]);
	assert_eq!(open.sealed_last(), Some(event_coord_at_millis(10_000)));
	assert_eq!(
		open.insert(event_coord_at_millis(10_600), RowNumber(3), event_coord_at_millis(11_100)),
		Insertion::Refused
	);
	assert_eq!(bounds(&open), vec![(id(11_300), event_coord_at_millis(11_300), event_coord_at_millis(11_300), 1)]);
}

#[test]
fn a_split_off_front_half_behind_first_admitted_closes_and_then_refuses_rows_near_it() {
	let mut open = seeded(&[(10_100, 1), (10_900, 2), (11_700, 3)]);

	open.remove(id(10_100), RowNumber(2)).unwrap();
	let closed = open.close(event_coord_at_millis(11_100));

	assert_eq!(closed.iter().map(|s| s.id).collect::<Vec<_>>(), vec![id(10_100)]);
	assert_eq!(
		open.insert(event_coord_at_millis(10_500), RowNumber(4), event_coord_at_millis(11_100)),
		Insertion::Refused
	);
	assert_eq!(bounds(&open), vec![(id(11_700), event_coord_at_millis(11_700), event_coord_at_millis(11_700), 1)]);
}

#[test]
fn a_row_behind_first_admitted_is_refused_even_with_no_closed_session_yet() {
	let mut open = sessions();

	assert_eq!(
		open.insert(event_coord_at_millis(9_000), RowNumber(1), event_coord_at_millis(9_500)),
		Insertion::Refused
	);
	assert!(open.sessions().is_empty());
}

#[test]
fn a_row_far_after_the_newest_closed_session_opens_normally() {
	let mut open = seeded(&[(10_000, 1)]);
	open.close(event_coord_at_millis(10_500));

	assert_eq!(
		open.insert(event_coord_at_millis(11_000), RowNumber(2), event_coord_at_millis(10_500)),
		Insertion::Opened(id(11_000))
	);
}

#[test]
fn removing_a_member_of_a_closed_session_changes_nothing() {
	let mut open = seeded(&[(10_000, 1), (12_000, 2)]);
	open.close(event_coord_at_millis(11_500));

	assert_eq!(open.remove(id(10_000), RowNumber(1)).unwrap(), None);
	assert_eq!(bounds(&open), vec![(id(12_000), event_coord_at_millis(12_000), event_coord_at_millis(12_000), 1)]);
}

#[test]
fn removing_a_row_the_open_session_does_not_hold_is_an_error_not_a_no_op() {
	let mut open = seeded(&[(10_000, 1)]);

	assert!(open.remove(id(10_000), RowNumber(99)).is_err());
	assert_eq!(bounds(&open), vec![(id(10_000), event_coord_at_millis(10_000), event_coord_at_millis(10_000), 1)]);
}

#[test]
fn a_row_within_the_gap_after_a_closed_session_is_refused_even_ahead_of_first_admitted() {
	let mut open = seeded(&[(10_000, 1)]);
	open.close(event_coord_at_millis(10_500));

	assert_eq!(
		open.insert(event_coord_at_millis(10_600), RowNumber(2), event_coord_at_millis(10_500)),
		Insertion::Refused
	);
	assert!(open.sessions().is_empty());
}

#[test]
fn a_late_row_behind_first_admitted_extends_an_open_session_it_reaches() {
	let mut open = seeded(&[(11_300, 1)]);

	assert_eq!(
		open.insert(event_coord_at_millis(11_050), RowNumber(2), event_coord_at_millis(11_099)),
		Insertion::Extended(id(11_300))
	);
	assert_eq!(bounds(&open), vec![(id(11_300), event_coord_at_millis(11_050), event_coord_at_millis(11_300), 2)]);
}

#[test]
fn a_session_opened_at_the_epoch_still_splits_off_a_row_one_gap_later() {
	let mut open = seeded(&[(0, 1)]);

	assert_eq!(open.insert(event_coord_at_millis(1_000), RowNumber(2), far_past()), Insertion::Opened(id(1_000)));
	assert_eq!(
		bounds(&open),
		vec![
			(id(0), event_coord_at_millis(0), event_coord_at_millis(0), 1),
			(id(1_000), event_coord_at_millis(1_000), event_coord_at_millis(1_000), 1)
		]
	);
}

#[test]
fn a_zero_gap_puts_every_distinct_instant_in_its_own_session() {
	let mut open = OpenSessions::new(Duration::from_milliseconds_const(0));

	assert_eq!(open.insert(event_coord_at_millis(5_000), RowNumber(1), far_past()), Insertion::Opened(id(5_000)));
	assert_eq!(open.insert(event_coord_at_millis(5_000), RowNumber(2), far_past()), Insertion::Extended(id(5_000)));
	assert_eq!(
		open.insert(
			ByDateTime(at_millis(5_000).saturating_add(Duration::from_nanoseconds_const(1))),
			RowNumber(3),
			far_past()
		),
		Insertion::Opened(
			ByDateTime(at_millis(5_000).saturating_add(Duration::from_nanoseconds_const(1))).to_order()
		)
	);
}

#[test]
fn a_split_whose_back_half_starts_at_the_kept_id_gets_a_distinct_id() {
	let mut open = seeded(&[(4_639, 2), (4_000, 8), (3_400, 9)]);
	assert_eq!(bounds(&open), vec![(id(4_639), event_coord_at_millis(3_400), event_coord_at_millis(4_639), 3)]);

	let Some(Removal::Split {
		kept,
		moved,
	}) = open.remove(id(4_639), RowNumber(8)).unwrap()
	else {
		panic!("removing the middle row must split the session");
	};

	assert_eq!(kept, id(4_639));
	assert_ne!(moved.id, kept, "two open sessions must never share an id");
	assert_eq!(open.sessions().len(), 2);
}

#[test]
fn with_a_zero_gap_removing_one_of_several_rows_at_one_instant_shrinks_rather_than_splits() {
	let mut open = OpenSessions::new(Duration::from_milliseconds_const(0));
	open.insert(event_coord_at_millis(1), RowNumber(4), far_past());
	open.insert(event_coord_at_millis(1), RowNumber(18), far_past());
	open.insert(event_coord_at_millis(1), RowNumber(25), far_past());

	assert_eq!(open.remove(id(1), RowNumber(4)).unwrap(), Some(Removal::Shrunk(id(1))));
	assert_eq!(bounds(&open), vec![(id(1), event_coord_at_millis(1), event_coord_at_millis(1), 2)]);
}
