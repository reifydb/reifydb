// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{num::NonZeroUsize, ops::Bound};

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow};
use reifydb_model::key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId};

use super::{
	NODE,
	calls::{slot, window_key},
	host::MemoryHost,
	page, plain, text, window_state,
};
use crate::{
	error::SdkError,
	flow::{
		operator::context::{GuestBound, GuestState},
		port::{
			HostPort, HostPortCall, HostPortClient, HostPortReply, RangePage,
			message::{HostTransport, decode_all},
			tests::encoded,
		},
	},
};

const SPACE: KeyspaceId = KeyspaceId::GUEST_ACCUMULATOR;
const ROWS: usize = 7;
const ALL: GuestBound<'static> = GuestBound::Unbounded;

type Row = (GroupStateKey, EncodedPodRow);

fn pod(value: u64) -> EncodedPodRow {
	value.encode_state().unwrap()
}

fn suffix(id: usize) -> Vec<u8> {
	let mut suffix = vec![0xaa; slot(b"").len()];
	*suffix.last_mut().unwrap() = 10 * id as u8;
	suffix
}

fn stored() -> Vec<Row> {
	let key = |id| GroupStateKey::new(GroupId::ROOT, SPACE, suffix(id));
	(1..=ROWS).map(|id| (key(id), pod(id as u64))).collect()
}

fn host() -> MemoryHost {
	let mut host = MemoryHost::new(NODE);
	host.state_set(stored()).unwrap();
	let neighbours = [
		GroupStateKey::new(GroupId::UNKEYED, SPACE, suffix(3)),
		GroupStateKey::new(GroupId::ROOT, KeyspaceId::SESSION_MEMBER, suffix(3)),
	];
	host.state_set(neighbours.map(|key| (key, pod(99))).to_vec()).unwrap();
	host.calls.clear();
	host
}

fn read<P: HostPort>(
	port: &mut P,
	size: NonZeroUsize,
	start: GuestBound<'_>,
	end: GuestBound<'_>,
	limit: Option<usize>,
) -> Result<Vec<Row>, SdkError> {
	let mut rows = Vec::new();
	window_state(&mut plain(port, size)).range_bytes_visit(
		GroupId::ROOT,
		SPACE,
		start,
		end,
		limit,
		&mut |key, row| {
			rows.push((key, row));
			Ok(())
		},
	)?;
	Ok(rows)
}

#[test]
fn every_page_size_returns_exactly_the_rows_of_the_one_page_read() {
	// all suffixes share one long prefix, so a resume built from less than the full key skips or repeats rows
	let (third, sixth) = (suffix(3), suffix(6));
	let shared = &third[..third.len() - 1];
	let ranges = [
		(ALL, ALL, 0..7),
		(GuestBound::Included(&third), ALL, 2..7),
		(GuestBound::Excluded(&third), GuestBound::Included(&sixth), 3..6),
		(GuestBound::Included(&third), GuestBound::Excluded(&sixth), 2..5),
		(GuestBound::Included(shared), GuestBound::Included(shared), 0..7),
		(GuestBound::Excluded(shared), ALL, 0..0),
	];
	for (start, end, expected) in ranges {
		let expected = &stored()[expected];
		let n = expected.len();
		for size in [1, 2, n.max(2) - 1, n.max(1), n + 1, usize::MAX] {
			for limit in [None, Some(0), Some(1), Some(2), Some(n.max(1) - 1), Some(n), Some(n + 1)] {
				let mut host = host();
				let rows = read(&mut host, page(size), start, end, limit).unwrap();
				let wanted = limit.unwrap_or(usize::MAX).min(n);
				assert_eq!(
					rows,
					expected[..wanted],
					"page {size}, limit {limit:?}, {start:?} to {end:?}"
				);
				let pages = host.called("state_range");
				assert!(pages <= wanted / size + 1, "page {size}, limit {limit:?} took {pages} pages");
			}
		}
	}
}

#[test]
fn an_unbounded_page_reads_a_whole_range_in_one_call() {
	let mut host = host();
	read(&mut host, NonZeroUsize::MAX, ALL, ALL, None).unwrap();
	assert_eq!(host.called("state_range"), 1);
}

#[test]
fn a_page_never_asks_for_more_rows_than_are_still_wanted() {
	let mut host = host();
	read(&mut host, page(3), ALL, ALL, Some(5)).unwrap();
	let asked: Vec<_> = host.calls.iter().map(|call| call.trim_end_matches(')').rsplit(", ").next()).collect();
	assert_eq!(asked, [Some("3"), Some("2")]);
}

#[test]
fn a_visitor_may_read_state_and_its_error_ends_the_range() {
	// a borrow of the port held across the visit would panic here
	let mut host = host();
	let mut ctx = plain(&mut host, page(2));
	let state = window_state(&mut ctx);
	let mut seen = 0;
	let refused = state.range_bytes_visit(GroupId::ROOT, SPACE, ALL, ALL, None, &mut |key, _| {
		assert_eq!(state.contains(&[key])?, [true]);
		seen += 1;
		match seen {
			3 => Err(SdkError::Other("stop here".to_string())),
			_ => Ok(()),
		}
	});
	assert_eq!((text(refused).as_str(), seen), ("stop here", 3));
	drop(state);
	assert_eq!(host.called("state_range"), 2, "no page may be read after the visitor failed");
}

struct Hostile {
	pages: fn(Bound<&[u8]>) -> RangePage,
	calls: usize,
}

impl HostTransport for &mut Hostile {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		self.calls += 1;
		assert!(self.calls < 5, "the binding follows a hostile resume forever");
		let HostPortCall::StateRange {
			start,
			..
		} = decode_all(message).unwrap()
		else {
			panic!("only ranges are read here");
		};
		Ok([vec![0], encoded(&HostPortReply::StateRange((self.pages)(start)))].concat())
	}
}

fn row(id: &[u8]) -> Row {
	(window_key(id), pod(1))
}

fn paged(id: &[u8], resume: Bound<Vec<u8>>) -> RangePage {
	RangePage {
		rows: vec![row(id)],
		resume: Some(resume),
	}
}

#[test]
fn a_resume_that_does_not_move_forward_is_an_error() {
	let forward = "must move forward";
	let excluded = "must resume after an excluded key";
	let last = "after the last row of its page";
	type Pages = fn(Bound<&[u8]>) -> RangePage;
	let hostile: [(&str, Pages, usize, &str); 7] = [
		("unbounded", |_| paged(b"b", Bound::Unbounded), 1, excluded),
		("included", |_| paged(b"b", Bound::Included(slot(b"b"))), 1, excluded),
		("same key", |_| paged(b"b", Bound::Excluded(slot(b"b"))), 2, forward),
		(
			"backwards",
			|start| match start {
				Bound::Unbounded => paged(b"m", Bound::Excluded(slot(b"m"))),
				_ => paged(b"c", Bound::Excluded(slot(b"c"))),
			},
			2,
			forward,
		),
		(
			"no rows",
			|_| RangePage {
				rows: Vec::new(),
				resume: Some(Bound::Excluded(slot(b"b"))),
			},
			1,
			last,
		),
		("ahead of its rows", |_| paged(b"b", Bound::Excluded(slot(b"c"))), 1, last),
		("a prefix of its last row", |_| paged(b"b", Bound::Excluded(b"b".to_vec())), 1, last),
	];
	for (name, pages, calls, expected) in hostile {
		let mut host = Hostile {
			pages,
			calls: 0,
		};
		let mut client = HostPortClient {
			transport: &mut host,
		};
		let refused = text(read(&mut client, page(1), ALL, ALL, None));
		assert!(refused.contains(expected), "{name}: {refused}");
		assert_eq!(host.calls, calls, "{name}");
	}
}

#[test]
fn a_first_page_that_resumes_before_its_start_is_an_error() {
	let start = slot(b"m");
	for bound in [GuestBound::Included(&start), GuestBound::Excluded(&start)] {
		let mut host = Hostile {
			pages: |_| paged(b"b", Bound::Excluded(slot(b"b"))),
			calls: 0,
		};
		let mut client = HostPortClient {
			transport: &mut host,
		};
		assert!(text(read(&mut client, page(1), bound, ALL, None)).contains("must move forward"));
	}
}

#[test]
fn a_page_with_more_rows_than_asked_is_an_error() {
	// the count of rows still wanted would go below zero
	let mut host = Hostile {
		pages: |_| RangePage {
			rows: vec![row(b"a"), row(b"b")],
			resume: None,
		},
		calls: 0,
	};
	let mut client = HostPortClient {
		transport: &mut host,
	};
	let refused = text(read(&mut client, page(9), ALL, ALL, Some(1)));
	assert_eq!(refused, "the host answered a state range page of 1 rows with 2 rows");
}

#[test]
fn a_short_page_with_a_resume_is_followed_to_the_end() {
	// a host may cut a page early to keep one message small, stopping there would lose rows
	let mut host = Hostile {
		pages: |start| match start {
			Bound::Unbounded => paged(b"a", Bound::Excluded(slot(b"a"))),
			_ => RangePage {
				rows: vec![row(b"b")],
				resume: None,
			},
		},
		calls: 0,
	};
	let mut client = HostPortClient {
		transport: &mut host,
	};
	assert_eq!(read(&mut client, page(9), ALL, ALL, None).unwrap(), [row(b"a"), row(b"b")]);
}

#[test]
fn a_direct_range_hands_over_the_stored_bytes_without_a_copy() {
	let mut host = host();
	let address = |rows: &[Row]| rows.iter().map(|(_, row)| row.bytes().as_ptr() as usize).collect::<Vec<_>>();
	let kept: Vec<GroupStateKey> = stored().into_iter().map(|(key, _)| key).collect();
	let held: Vec<Row> = kept.iter().cloned().zip(host.state_get(&kept).unwrap().into_iter().flatten()).collect();
	let ranged = read(&mut host, NonZeroUsize::MAX, ALL, ALL, None).unwrap();
	assert_eq!(address(&ranged), address(&held));
}
