// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, num::NonZeroUsize, ops::Bound};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_flow_async::{operator::host::HostContext, timer::wheel::TimerWheel, transaction::FlowTransaction};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	common::OperatorClass,
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::suffix_width_of,
		state::{
			GroupStateKey, KeyspaceId,
			group::GroupId,
			group_key::GroupStateRange,
			mask::{KeyspaceMask, guest_may_address},
			range::{managed_key_in, unmanaged_key_in},
		},
	},
	state::{
		batch::StateBatch,
		timer::{TimerKind, TimerMove},
	},
};
use reifydb_sdk::{
	error::SdkError,
	flow::port::{HostPort, RangePage},
};
use reifydb_value::{
	count::Count,
	value::{Value, dictionary::DictionaryId, row_number::RowNumber},
};

use crate::tests::{Fixture, MEMBER, MINTS, OPERATOR, WIRES, Wire, at, group, key, key_in, pod};

const QUEUE: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_ROLLING_AGE_OUT;
const UNBOUNDED: (Bound<&[u8]>, Bound<&[u8]>) = (Bound::Unbounded, Bound::Unbounded);
const OWNED: &str = "must name a keyspace its class owns";
const NO_READ: &str = "may not read keyspace";
const WINDOWED: &str = "only a Windowed guest may";
const QUEUES: &str = "may not use operator queue";
const WIDTH: &str = "must be 24 bytes";
const ROOT: &str = "may not name the root group";

const REFUSED: &[Refused] = &[
	("get outside the class", OperatorClass::Managed, |host| host.state_get(&[key(1)]).map(drop), OWNED),
	("get of a short key", OperatorClass::Unmanaged, |host| host.state_get(&[key(1), short()]).map(drop), OWNED),
	("set outside the class", OperatorClass::Nostate, |host| host.state_set(vec![(key(1), pod(1))]), OWNED),
	(
		"set of a good and a short key",
		OperatorClass::Unmanaged,
		|host| host.state_set(vec![(key(1), pod(1)), (short(), pod(1))]),
		OWNED,
	),
	("remove outside the class", OperatorClass::Windowed, |host| host.state_remove(&[key(1)]), OWNED),
	("batch outside the class", OperatorClass::Managed, |host| host.state_batch(vec![key(1)]).map(drop), OWNED),
	(
		"write batch outside the class",
		OperatorClass::Managed,
		|host| host.state_write_batch(batch_of(key(1))),
		OWNED,
	),
	(
		"write batch of a short key",
		OperatorClass::Unmanaged,
		|host| host.state_write_batch(batch_of(short())),
		OWNED,
	),
	(
		"range outside the class",
		OperatorClass::Managed,
		|host| {
			host.state_range(
				GroupId::ROOT,
				KeyspaceId::CUSTOM_UNMANAGED,
				Bound::Unbounded,
				Bound::Unbounded,
				page(1),
			)
			.map(drop)
		},
		NO_READ,
	),
	(
		"range over a queue",
		OperatorClass::Windowed,
		|host| host.state_range(GroupId::ROOT, QUEUE, Bound::Unbounded, Bound::Unbounded, page(1)).map(drop),
		NO_READ,
	),
	(
		"last over a queue",
		OperatorClass::Windowed,
		|host| host.state_last(GroupId::ROOT, QUEUE, Bound::Unbounded, Bound::Unbounded).map(drop),
		NO_READ,
	),
	(
		"sweep",
		OperatorClass::Unmanaged,
		|host| host.state_sweep(&[group(1)], 1, KeyspaceMask::all()).map(drop),
		WINDOWED,
	),
	("scanned cells", OperatorClass::Managed, |host| host.take_scanned_cells().map(drop), WINDOWED),
	("forget", OperatorClass::Managed, |host| host.forget_group_identities(&[group(1)], 1).map(drop), WINDOWED),
	("forget at flush", OperatorClass::Nostate, |host| host.forget_groups_at_flush(&[group(1)]), WINDOWED),
	(
		"forget of the root group",
		OperatorClass::Windowed,
		|host| host.forget_group_identities(&[GroupId::ROOT], 1).map(drop),
		ROOT,
	),
	(
		"flush forget of the root group",
		OperatorClass::Windowed,
		|host| host.forget_groups_at_flush(&[group(1), GroupId::ROOT]),
		ROOT,
	),
	(
		"queue push of another class",
		OperatorClass::Unmanaged,
		|host| host.operator_queue_push(QUEUE, vec![]),
		QUEUES,
	),
	(
		"queue peek of the timer wheel",
		OperatorClass::Windowed,
		|host| host.operator_queue_peek(KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, Bound::Unbounded, 1).map(drop),
		QUEUES,
	),
	(
		"queue first of a state keyspace",
		OperatorClass::Windowed,
		|host| host.operator_queue_first(KeyspaceId::GUEST_ACCUMULATOR, Bound::Unbounded).map(drop),
		QUEUES,
	),
	(
		"queue pop of an unknown keyspace",
		OperatorClass::Windowed,
		|host| host.operator_queue_pop(KeyspaceId(0xEF), Bound::Unbounded, &[], 1).map(drop),
		QUEUES,
	),
	(
		"queue push of a short key",
		OperatorClass::Windowed,
		|host| host.operator_queue_push(QUEUE, vec![(name("abc"), pod(1))]),
		WIDTH,
	),
	(
		"queue remove of the empty key",
		OperatorClass::Windowed,
		|host| host.operator_queue_remove(QUEUE, &[name("")]),
		WIDTH,
	),
	(
		"arm of a reserved kind",
		OperatorClass::Managed,
		|host| host.arm_timer(at(1), TimerKind::ForgetPass, &name("t")),
		"FLOW_074",
	),
	(
		"disarm of a reserved kind",
		OperatorClass::Managed,
		|host| host.disarm_timer(at(1), TimerKind::ForgetPass, &name("t")),
		"FLOW_074",
	),
	(
		"rearm of a reserved kind",
		OperatorClass::Managed,
		|host| host.rearm_timers(TimerKind::ForgetPass, &[]),
		"FLOW_074",
	),
	(
		"managed arm of a cell close",
		OperatorClass::Managed,
		|host| host.arm_timer(at(1), TimerKind::CellClose, &name("")),
		WINDOWED,
	),
	(
		"unmanaged arm of a cell close",
		OperatorClass::Unmanaged,
		|host| host.arm_timer(at(1), TimerKind::CellClose, &name("")),
		WINDOWED,
	),
	(
		"nostate arm of a cell close",
		OperatorClass::Nostate,
		|host| host.arm_timer(at(1), TimerKind::CellClose, &name("")),
		WINDOWED,
	),
	(
		"arm of a cell close with no queued cell",
		OperatorClass::Windowed,
		|host| host.arm_timer(at(1), TimerKind::CellClose, &name("")),
		"needs a queued cell",
	),
	(
		"disarm of a cell close",
		OperatorClass::Managed,
		|host| host.disarm_timer(at(1), TimerKind::CellClose, &name("")),
		WINDOWED,
	),
	(
		"rearm of a cell close",
		OperatorClass::Managed,
		|host| host.rearm_timers(TimerKind::CellClose, &[]),
		WINDOWED,
	),
	("rearm of a unique kind", OperatorClass::Managed, |host| host.rearm_timers(TimerKind::Tick, &[]), "FLOW_097"),
	(
		"rearm that moves one key twice",
		OperatorClass::Managed,
		|host| host.rearm_timers(TimerKind::Seal, &[moved("t", Some(1), Some(2)), moved("t", None, Some(3))]),
		"moves one Seal timer key twice",
	),
	(
		"row number remove of the empty key",
		OperatorClass::Managed,
		|host| host.remove_row_number(group(1), &[name("a"), name("")]),
		"at slot 1 is empty",
	),
	(
		"row number key past sixteen bytes",
		OperatorClass::Managed,
		|host| host.get_or_create_row_numbers(group(1), &[name("seventeen bytes!!")]).map(drop),
		"17",
	),
	("target outside the node", OperatorClass::Managed, |host| host.state_target(OperatorId(99)), "operator 99"),
	(
		"intern into an unknown dictionary",
		OperatorClass::Managed,
		|host| host.dictionary_intern(DictionaryId(9_999), &[Value::utf8("x")]).map(drop),
		"dictionary 9999 not found",
	),
];

type Refused = (&'static str, OperatorClass, fn(&mut dyn HostPort) -> Result<(), SdkError>, &'static str);

fn on_every_wire<R: PartialEq + Debug>(
	class: OperatorClass,
	guest: impl Fn(&mut dyn HostPort) -> Result<R, SdkError>,
) -> R {
	let [direct, bytes, extern_c] = WIRES.map(|wire| Fixture::new().answered(wire, class, &guest));
	assert_eq!(direct, bytes, "the bytes answer differently");
	assert_eq!(direct, extern_c, "the C functions answer differently");
	direct
}

fn windowed_key(keyspace: KeyspaceId, group: GroupId, id: u8) -> GroupStateKey {
	GroupStateKey::new(group, keyspace, vec![id; suffix_width_of(keyspace).unwrap()])
}

fn queue_key(due: u64, owner: u8) -> EncodedKey {
	EncodedKey::new([due.to_be_bytes().to_vec(), vec![owner; 16]].concat())
}

fn name(text: &str) -> EncodedKey {
	EncodedKey::new(text.as_bytes())
}

fn page(size: usize) -> NonZeroUsize {
	NonZeroUsize::new(size).unwrap()
}

fn moved(text: &str, before: Option<u64>, after: Option<u64>) -> TimerMove {
	TimerMove {
		key: name(text),
		before: before.map(at),
		after: after.map(at),
	}
}

#[test]
fn state_calls_read_and_write_through_to_the_stored_rows() {
	// A dispatcher that drops, reorders or misroutes one state call shows here on either transport.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		fixture.answered(wire, OperatorClass::Unmanaged, |host| {
			host.state_set(vec![(key(1), pod(1)), (key(2), pod(2))])
		});
		fixture.commit();

		let answered = fixture.answered(wire, OperatorClass::Unmanaged, |host| {
			host.state_set(vec![(key(3), pod(3))])?;
			host.state_remove(&[key(1)])?;
			let read = host.state_get(&[key(3), key(1), key(2)])?;
			let mut batch = host.state_batch(vec![key(2), key(4), key(3)])?;
			let values = (0..batch.len()).map(|slot| batch.value(slot).cloned()).collect::<Vec<_>>();
			batch.set(1, pod(4));
			batch.remove(2);
			host.state_write_batch(batch)?;
			Ok((read, values))
		});

		assert_eq!(answered.0, vec![Some(pod(3)), None, Some(pod(2))], "{wire:?}");
		assert_eq!(answered.1, vec![Some(pod(2)), None, Some(pod(3))], "{wire:?}");
		fixture.commit();
		let stored = [1, 2, 3, 4].map(|id| fixture.stored(&key(id)));
		assert_eq!(stored, [None, Some(pod(2)), None, Some(pod(4))], "{wire:?}");
	}
}

fn paged(
	host: &mut dyn HostPort,
	group: GroupId,
	(start, end): (Bound<&[u8]>, Bound<&[u8]>),
	size: usize,
) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, SdkError> {
	let mut rows = Vec::new();
	let mut from: Bound<Vec<u8>> = start.map(<[u8]>::to_vec);
	loop {
		let answer = host.state_range(
			group,
			KeyspaceId::CUSTOM_UNMANAGED,
			from.as_ref().map(Vec::as_slice),
			end,
			page(size),
		)?;
		assert!(answer.rows.len() <= size, "a page of {size} carries {} rows", answer.rows.len());
		assert!(answer.resume.is_none() || answer.rows.len() == size, "only a full page may resume");
		rows.extend(answer.rows);
		assert!(rows.len() <= 100, "the pages of {size} never reach the end of the range");
		match answer.resume {
			Some(resume) => from = resume,
			None => return Ok(rows),
		}
	}
}

#[test]
fn every_page_size_reads_the_rows_an_unpaged_read_answers() {
	// Fails when a page skips, repeats or ends early around rows this batch wrote or removed but did not commit.
	let low = 3u64.to_be_bytes();
	let high = 17u64.to_be_bytes();
	let bounds = [
		UNBOUNDED,
		(Bound::Included(&low[..]), Bound::Excluded(&high[..])),
		(Bound::Excluded(&low[..]), Bound::Included(&high[..])),
	];
	for wire in WIRES {
		let mut fixture = Fixture::new();
		fixture.answered(wire, OperatorClass::Unmanaged, |host| {
			host.state_set((0..20).map(|id| (key_in(group(1), id), pod(id as u8))).collect())?;
			host.state_set(vec![(key_in(group(2), 5), pod(99))])
		});
		fixture.commit();
		fixture.answered(wire, OperatorClass::Unmanaged, |host| {
			host.state_remove(&(4..11).map(|id| key_in(group(1), id)).collect::<Vec<_>>())?;
			host.state_set((9..23).step_by(4).map(|id| (key_in(group(1), id), pod(200))).collect())
		});

		for (start, end) in bounds {
			let whole = fixture
				.host()
				.state_range(GroupStateRange::Keyspace {
					group: group(1),
					keyspace: KeyspaceId::CUSTOM_UNMANAGED,
					start: start.map(<[u8]>::to_vec),
					end: end.map(<[u8]>::to_vec),
				})
				.unwrap();
			assert!(whole.len() > 6, "precondition: the range holds rows, got {}", whole.len());
			for size in [1, 2, 3, 5, whole.len(), whole.len() + 1, usize::MAX] {
				let read = fixture.answered(wire, OperatorClass::Unmanaged, |host| {
					paged(host, group(1), (start, end), size)
				});
				assert_eq!(read, whole, "page size {size} over {wire:?}");
			}
		}
	}
}

#[test]
fn a_page_resumes_after_the_full_suffix_of_its_last_row_and_only_when_it_is_full() {
	// A resume key that is included, shortened or framed restarts or skips; a resume on a short page never ends.
	let read = |size| {
		on_every_wire(OperatorClass::Unmanaged, |host| {
			host.state_set((1..=3).map(|id| (key(id), pod(id as u8))).collect())?;
			host.state_range(
				GroupId::ROOT,
				KeyspaceId::CUSTOM_UNMANAGED,
				Bound::Unbounded,
				Bound::Unbounded,
				page(size),
			)
		})
	};
	let suffix = |id: u64| key(id).as_slice()[GroupId::WIDTH + 1..].to_vec();

	assert_eq!(read(2).resume, Some(Bound::Excluded(suffix(2))));
	assert_eq!(read(3).resume, Some(Bound::Excluded(suffix(3))), "the host cannot know that nothing follows");
	assert_eq!(read(4).resume, None);
}

#[test]
fn a_range_that_ends_before_it_starts_is_empty_and_never_a_host_panic() {
	// The pending map panics on an inverted range as soon as it holds one row, so the host must answer first.
	let (low, high) = (2u64.to_be_bytes(), 4u64.to_be_bytes());
	let inverted: [(Bound<&[u8]>, Bound<&[u8]>); 4] = [
		(Bound::Included(&high), Bound::Included(&low)),
		(Bound::Excluded(&high), Bound::Excluded(&low)),
		(Bound::Excluded(&low), Bound::Included(&low)),
		(Bound::Included(&low), Bound::Excluded(&low)),
	];
	for (start, end) in inverted {
		let answered = on_every_wire(OperatorClass::Unmanaged, |host| {
			host.state_set((1..=5).map(|id| (key(id), pod(id as u8))).collect())?;
			let keyspace = KeyspaceId::CUSTOM_UNMANAGED;
			let range = host.state_range(GroupId::ROOT, keyspace, start, end, page(3))?;
			Ok((range, host.state_last(GroupId::ROOT, keyspace, start, end)?))
		});
		let empty = RangePage {
			rows: Vec::new(),
			resume: None,
		};
		assert_eq!(answered, (empty, None), "{start:?}..{end:?}");
	}
}

#[test]
fn a_range_from_a_key_to_itself_reads_that_key() {
	// Treating an included pair of equal bounds as empty would lose the row.
	let only = key(2).as_slice()[GroupId::WIDTH + 1..].to_vec();
	let read = on_every_wire(OperatorClass::Unmanaged, |host| {
		host.state_set((1..=3).map(|id| (key(id), pod(id as u8))).collect())?;
		paged(host, GroupId::ROOT, (Bound::Included(&only), Bound::Included(&only)), 5)
	});
	assert_eq!(read, vec![(key(2), pod(2))]);
}

#[test]
fn a_bound_shorter_than_a_key_covers_every_key_that_starts_with_it() {
	// A short excluded start filled up with zeros would hand back rows the guest asked to skip.
	let id = |[lead, tail]: [u8; 2]| -> GroupStateKey {
		unmanaged_key_in(GroupId::ROOT, &[lead, tail]).unwrap().into()
	};
	let stored = [[1, 0], [2, 0], [2, 9], [3, 0]];
	let cases: [(Bound<&[u8]>, Bound<&[u8]>, &[[u8; 2]]); 4] = [
		(Bound::Included(&[2]), Bound::Unbounded, &stored[1..]),
		(Bound::Excluded(&[2]), Bound::Unbounded, &stored[3..]),
		(Bound::Unbounded, Bound::Included(&[2]), &stored[..3]),
		(Bound::Unbounded, Bound::Excluded(&[2]), &stored[..1]),
	];
	for (start, end, expected) in cases {
		let read = on_every_wire(OperatorClass::Unmanaged, |host| {
			host.state_set(stored.map(|at| (id(at), pod(1))).to_vec())?;
			paged(host, GroupId::ROOT, (start, end), 5)
		});
		let keys = read.into_iter().map(|(key, _)| key).collect::<Vec<_>>();
		assert_eq!(keys, expected.iter().map(|at| id(*at)).collect::<Vec<_>>(), "{start:?}..{end:?}");
	}
}

#[test]
fn state_last_answers_the_greatest_row_inside_the_bounds() {
	// Fails when a bound is dropped or swapped on its way to the host.
	let last = |end: Bound<&[u8]>| {
		on_every_wire(OperatorClass::Unmanaged, |host| {
			host.state_set((1..=5).map(|id| (key(id), pod(id as u8))).collect())?;
			host.state_last(GroupId::ROOT, KeyspaceId::CUSTOM_UNMANAGED, Bound::Unbounded, end)
		})
	};
	assert_eq!(last(Bound::Unbounded), Some((key(5), pod(5))));
	assert_eq!(last(Bound::Excluded(&4u64.to_be_bytes())), Some((key(3), pod(3))));
}

#[test]
fn a_sweep_answers_only_windowed_keyspaces_and_says_when_rows_are_left() {
	// An unmasked sweep would hand the guest rows it may not read; a wrong flag ends or repeats its clean up.
	let mine = windowed_key(KeyspaceId::GUEST_ACCUMULATOR, group(1), 1);
	let other = windowed_key(KeyspaceId::ROW_INDEX, group(1), 2);
	let foreign = key_in(group(1), 9);
	for wire in WIRES {
		let mut fixture = Fixture::new();
		fixture.answered(wire, OperatorClass::Unmanaged, |host| {
			host.state_set(vec![(foreign.clone(), pod(9))])
		});
		let (all, limited, masked) = fixture.answered(wire, OperatorClass::Windowed, |host| {
			host.state_set(vec![(mine.clone(), pod(1)), (other.clone(), pod(2))])?;
			Ok((
				host.state_sweep(&[group(1)], 10, KeyspaceMask::all())?,
				host.state_sweep(&[group(1)], 1, KeyspaceMask::all())?,
				host.state_sweep(&[group(1)], 10, KeyspaceMask::of([KeyspaceId::ROW_INDEX]))?,
			))
		});
		let mut keys = all.0.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
		keys.sort();
		let mut expected = vec![mine.clone(), other.clone()];
		expected.sort();
		assert_eq!((keys, all.1), (expected, true), "{wire:?}");
		assert_eq!((limited.0.len(), limited.1), (1, false), "{wire:?}");
		assert_eq!(masked, (vec![(other.clone(), pod(2))], true), "{wire:?}");
	}
}

#[test]
fn scanned_cells_carry_the_rows_of_every_queued_group() {
	// A lost cell row closes a window over the wrong content.
	let cell = windowed_key(KeyspaceId::GUEST_WINDOW_CELL, group(1), 3);
	let cells = on_every_wire(OperatorClass::Windowed, |host| {
		let close = EncodedKey::new(group(1).as_bytes().map(|byte| !byte));
		host.operator_queue_push(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, vec![(close, pod(0))])?;
		host.state_set(vec![(cell.clone(), pod(3))])?;
		host.take_scanned_cells()
	});
	assert_eq!(cells.len(), 1);
	assert_eq!((cells[0].group, &cells[0].rows), (group(1), &vec![(cell, pod(3))]));
}

#[test]
fn row_number_calls_keep_one_number_per_key_and_group() {
	// Fails when a row number call is routed to its neighbour or answers slots out of order.
	on_every_wire(OperatorClass::Unmanaged, |host| {
		let created = host.get_or_create_row_numbers(group(1), &[name("a"), name("b"), name("a")])?;
		let [(a, true), (b, true), (again, false)] = created[..] else {
			panic!("two new keys and one repeat, got {created:?}");
		};
		assert!(a == again && a != b);
		assert_eq!(
			host.get_row_numbers(group(1), &[name("b"), name("c"), name("a")])?,
			vec![Some(b), None, Some(a)]
		);
		host.remove_row_number(group(1), &[name("a")])?;
		assert_eq!(host.get_row_numbers(group(1), &[name("a"), name("b")])?, vec![None, Some(b)]);

		let first = host.mint_row_numbers(3)?;
		let next = host.mint_row_numbers(1)?;
		assert_eq!(next.0, first.0 + 3, "a mint of three reserves three numbers");

		let groups = host.get_or_create_row_numbers_for_groups(&[group(2), group(3)])?;
		assert!(groups.iter().all(|(_, created)| *created));
		host.set_row_numbers_for_groups(&[(group(4), RowNumber(77))])?;
		host.remove_row_number_for_group(&[group(2)])?;
		assert_eq!(
			host.get_row_numbers_for_groups(&[group(4), group(2), group(3)])?,
			vec![Some(RowNumber(77)), None, Some(groups[1].0)]
		);
		Ok(())
	});
}

#[test]
fn a_mint_past_the_end_of_the_counter_is_an_error_and_never_a_wrap() {
	// A wrapped counter hands out row numbers that live rows already carry.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let ((first, refused), finished) = fixture.call(wire, OperatorClass::Unmanaged, |host| {
			(host.mint_row_numbers(5), host.mint_row_numbers(usize::MAX))
		});
		assert_eq!(first.unwrap(), RowNumber(1));
		assert!(refused.unwrap_err().to_string().contains("the counter ends at"), "{wire:?}");
		finished.expect_err("the failed mint must fail the call");
	}
}

#[test]
fn timer_calls_arm_disarm_and_move_the_timers_of_the_operator() {
	// Fails when kind, key or instant is lost between the guest and the wheel.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		fixture.answered(wire, OperatorClass::Unmanaged, |host| {
			host.arm_timer(at(10), TimerKind::Tick, &name("tick"))?;
			host.arm_timer(at(20), TimerKind::Seal, &name("gone"))?;
			host.disarm_timer(at(20), TimerKind::Seal, &name("gone"))?;
			host.arm_timer(at(30), TimerKind::Seal, &name("moved"))?;
			host.rearm_timers(
				TimerKind::Seal,
				&[
					moved("moved", Some(30), Some(40)),
					moved("still", Some(9), Some(9)),
					moved("still", Some(9), Some(9)),
				],
			)
		});
		let due = TimerWheel::pop_due(OPERATOR, &mut fixture.txn, at(1_000), 16).unwrap();
		let due = due.into_iter().map(|timer| (timer.due, timer.kind, timer.key)).collect::<Vec<_>>();
		assert_eq!(
			due,
			vec![(at(10), TimerKind::Tick, name("tick")), (at(40), TimerKind::Seal, name("moved"))],
			"{wire:?}"
		);
	}
}

#[test]
fn the_flow_watermark_reaches_the_guest() {
	for wire in WIRES {
		let mut fixture = Fixture::new();
		assert_eq!(fixture.answered(wire, OperatorClass::Nostate, |host| host.flow_watermark()), None);
		fixture.txn.set_flow_watermark(at(500));
		assert_eq!(fixture.answered(wire, OperatorClass::Nostate, |host| host.flow_watermark()), Some(at(500)));
	}
}

#[test]
fn dictionary_calls_find_interned_values_and_intern_new_ones() {
	// A find of a value nobody interned is an answer, an intern into an unknown dictionary is an error.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let usdc = fixture.dictionary(&[Value::utf8("usdc")])[0];
		let (found, interned, unknown) = fixture.answered(wire, OperatorClass::Nostate, |host| {
			let interned = host.dictionary_intern(MINTS, &[Value::utf8("usdc"), Value::utf8("sol")])?;
			let found = host.dictionary_find(MINTS, &[Value::utf8("sol"), Value::utf8("bonk")])?;
			let unknown = host.dictionary_find(DictionaryId(9_999), &[Value::utf8("usdc")])?;
			Ok((found, interned, unknown))
		});
		assert_eq!(interned[0], usdc, "{wire:?}");
		assert_eq!(found, vec![Some(interned[1]), None], "{wire:?}");
		assert_eq!(unknown, vec![None], "{wire:?}");
	}
}

#[test]
fn a_queue_orders_pops_and_removes_by_key() {
	// Fails when a bound or limit of a queue call is lost, which fires windows twice or never.
	let read = on_every_wire(OperatorClass::Windowed, |host| {
		host.operator_queue_push(QUEUE, (1..=5).map(|due| (queue_key(due, 1), pod(due as u8))).collect())?;
		let first = host.operator_queue_first(QUEUE, Bound::Excluded(&2u64.to_be_bytes()))?;
		let peeked = host.operator_queue_peek(QUEUE, Bound::Included(&2u64.to_be_bytes()), 2)?;
		host.operator_queue_remove(QUEUE, &[queue_key(3, 1), queue_key(9, 9)])?;
		let popped = host.operator_queue_pop(QUEUE, Bound::Unbounded, &4u64.to_be_bytes(), 2)?;
		let inverted =
			host.operator_queue_pop(QUEUE, Bound::Included(&9u64.to_be_bytes()), &1u64.to_be_bytes(), 9)?;
		Ok((first, peeked, popped, inverted, host.operator_queue_peek(QUEUE, Bound::Unbounded, 9)?))
	});
	let entry = |due: u64| (queue_key(due, 1), pod(due as u8));
	assert_eq!(read.0, Some(entry(3)));
	assert_eq!(read.1, vec![entry(2), entry(3)]);
	assert_eq!(read.2, vec![entry(1), entry(2)]);
	assert_eq!(read.3, Vec::new());
	assert_eq!(read.4, vec![entry(4), entry(5)]);
}

#[test]
fn forgetting_groups_removes_their_identity_now_or_at_flush() {
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let (outcomes, left) = fixture.answered(wire, OperatorClass::Windowed, |host| {
			host.get_or_create_row_numbers_for_groups(&[group(1), group(2)])?;
			let outcomes = host.forget_group_identities(&[group(1), group(2)], 1)?;
			host.forget_groups_at_flush(&[group(3)])?;
			Ok((outcomes, host.get_row_numbers_for_groups(&[group(1), group(2)])?))
		});
		assert_eq!(outcomes[0].removed, Count::new(1), "{wire:?}");
		assert_eq!(
			outcomes[1],
			ForgetPassOutcome {
				removed: Count::ZERO,
				more: true,
			},
			"a used up limit must say that the second group is left, {wire:?}"
		);
		assert!(left[0].is_none() && left[1].is_some(), "{wire:?}: {left:?}");
		assert_eq!(fixture.txn.pending().forgets(), &[(OPERATOR, group(3))], "{wire:?}");
	}
}

#[test]
fn a_member_target_moves_state_and_never_timers() {
	// State written under a member must not land on the node, and a member id outside the node is refused.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let (armed, finished) = fixture.call(wire, OperatorClass::Unmanaged, |host| {
			host.state_target(MEMBER).unwrap();
			host.state_set(vec![(key(1), pod(1))]).unwrap();
			let armed = host.arm_timer(at(1), TimerKind::Tick, &name("t"));
			host.state_target(OPERATOR).unwrap();
			host.state_set(vec![(key(2), pod(2))]).unwrap();
			armed
		});
		assert!(armed.unwrap_err().to_string().contains("timers live under the node id"), "{wire:?}");
		finished.expect_err("a refused timer must fail the call");
		assert_eq!([1, 2].map(|id| fixture.stored(&key(id))), [None, Some(pod(2))], "{wire:?}");
		let mut host = fixture.host();
		HostContext::state_target(&mut host, MEMBER).unwrap();
		let member = HostContext::state_range(
			&mut host,
			GroupStateRange::Keyspace {
				group: GroupId::ROOT,
				keyspace: KeyspaceId::CUSTOM_UNMANAGED,
				start: Bound::Unbounded,
				end: Bound::Unbounded,
			},
		);
		assert_eq!(member.unwrap(), vec![(key(1), pod(1))], "{wire:?}");
	}
}

fn batch_of(key: GroupStateKey) -> StateBatch {
	let mut batch = StateBatch::from_parts(vec![key], vec![None], vec![None]).unwrap();
	batch.set(0, pod(1));
	batch
}

fn short() -> GroupStateKey {
	GroupStateKey::new(GroupId::ROOT, KeyspaceId::CUSTOM_UNMANAGED, [1, 2, 3])
}

#[test]
fn a_refused_call_is_an_error_with_a_reason_that_writes_nothing_and_fails_the_call() {
	// A refusal that panics takes the host down, one that writes first corrupts state, and one that the guest
	// may swallow hides a broken guest.
	for (case, class, guest, reason) in REFUSED {
		for wire in WIRES {
			let mut fixture = Fixture::new();
			let (answer, finished) = fixture.call(wire, *class, guest);
			let told = answer.expect_err(case).to_string();
			assert!(told.contains(reason), "{case} over {wire:?}: {told}");
			let kept = finished.expect_err(case).to_string();
			assert_eq!(kept, told, "{case} over {wire:?}");
			assert!(fixture.txn.pending().is_empty(), "{case} over {wire:?} must write nothing");
		}
	}
}

#[test]
fn a_windowed_guest_arms_a_cell_close() {
	// Refused here, the cells of a sealed window are never folded and their state is never freed.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		fixture.answered(wire, OperatorClass::Windowed, |host| {
			let close = EncodedKey::new(group(1).as_bytes().map(|byte| !byte));
			host.operator_queue_push(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, vec![(close, pod(0))])?;
			host.arm_timer(at(1), TimerKind::CellClose, &name(""))
		});
		let armed = TimerWheel::earliest(OPERATOR, &mut fixture.txn).unwrap();
		assert_eq!(armed, Some(at(1)), "{wire:?}");
	}
}

#[test]
fn a_key_without_group_and_keyspace_never_reaches_the_host() {
	// The pending map would keep such a key and every later scan over it panics. Over bytes the codec refuses it.
	for (id, bytes) in [("short", &[1, 2, 3][..]), ("empty", &[][..])] {
		let unframed = || GroupStateKey::bound_unchecked(EncodedKey::new(bytes));
		for wire in WIRES {
			let mut fixture = Fixture::new();
			let ((), finished) = fixture.call(wire, OperatorClass::Unmanaged, |host| {
				host.state_get(&[unframed()]).unwrap_err();
				host.state_set(vec![(unframed(), pod(1))]).unwrap_err();
				host.state_remove(&[unframed()]).unwrap_err();
				host.state_batch(vec![unframed()]).unwrap_err();
			});
			assert!(fixture.txn.pending().is_empty(), "{id} over {wire:?}");
			if wire == Wire::Direct {
				let kept = finished.expect_err("the refusal must fail the call").to_string();
				assert!(kept.contains(OWNED), "{id}: {kept}");
			}
		}
	}
}

#[test]
fn the_first_failure_of_a_call_survives_a_guest_that_swallows_it() {
	// A later failure or a later success must not hide the one that came first.
	for wire in WIRES {
		let ((), finished) = Fixture::new().call(wire, OperatorClass::Unmanaged, |host| {
			host.arm_timer(at(1), TimerKind::ForgetPass, &name("t")).unwrap_err();
			host.state_get(&[short()]).unwrap_err();
			host.state_set(vec![(key(1), pod(1))]).unwrap();
		});
		let kept = finished.expect_err("a swallowed failure must fail the call");
		assert_eq!(kept.0.code, "FLOW_074", "{wire:?}");
	}
}

#[test]
fn a_managed_write_is_queued_to_be_forgotten() {
	// A managed row outside the forget queue is state that is never freed.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let managed: GroupStateKey = managed_key_in(group(1), &[1; 8]).unwrap().into();
		fixture.answered(wire, OperatorClass::Managed, |host| host.state_set(vec![(managed.clone(), pod(1))]));
		assert_eq!(fixture.stored(&managed), Some(pod(1)), "{wire:?}");
		let armed = TimerWheel::earliest(OPERATOR, &mut fixture.txn).unwrap();
		assert!(armed.is_some(), "{wire:?}");
	}
}

#[test]
fn every_keyspace_a_guest_may_read_has_a_fixed_suffix_width() {
	// A range bound over a keyspace of variable width is decoded and panics when it does not fit.
	for class in [OperatorClass::Managed, OperatorClass::Unmanaged, OperatorClass::Nostate, OperatorClass::Windowed]
	{
		for keyspace in (0..=u8::MAX).map(KeyspaceId) {
			if guest_may_address(class, keyspace) && !keyspace.is_operator_queue() {
				assert!(suffix_width_of(keyspace).is_some(), "{class:?} reads {}", keyspace.name());
			}
		}
	}
}
