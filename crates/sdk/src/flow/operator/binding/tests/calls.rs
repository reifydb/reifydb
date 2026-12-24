// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, collections::BTreeSet, fmt::Debug, ops::Bound, slice::from_ref};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{operator::state::OperatorState, pod::EncodedPodRow, view::Row},
};
use reifydb_flow_window::state::forget_pass_outcome::ForgetPassOutcome;
use reifydb_model::{
	common::OperatorClass,
	error::CoreError,
	interface::{catalog::flow::OperatorId, change::Diff},
	key::operator::{
		keyspace::suffix_width_of,
		state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask, range::managed_key_in},
	},
	state::{
		batch::StateBatch,
		operator_queue::OperatorQueueEntry,
		timer::{ScannedCell, TimerKind, TimerMove},
	},
};
use reifydb_value::{
	count::Count,
	error::ValueError,
	value::{
		Value,
		datetime::DateTime,
		dictionary::{DictionaryEntryId, DictionaryId},
		row_number::RowNumber,
	},
};

use super::{NODE, Plain, host::MemoryHost, info, page, plain, text, window_state};
use crate::{
	error::SdkError,
	flow::{
		operator::{
			binding::{context::PortContext, state::PortState},
			context::{
				ClassState, GuestBound, GuestContext, GuestEmitContext, GuestState, Managed,
				StateTarget, Target, Windowed,
			},
		},
		port::{
			EmitDiff, HostPortCall, HostPortClient, HostPortReply, RangePage,
			message::{HostTransport, decode_all, reply},
			tests::encoded,
		},
	},
	row,
};

const SPACE: KeyspaceId = KeyspaceId::GUEST_ACCUMULATOR;
const QUEUE: KeyspaceId = KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL;
const GROUP: GroupId = GroupId::UNKEYED;
const FLOOR: Bound<&[u8]> = Bound::Included(&[3]);
const CEILING: Bound<&[u8]> = Bound::Excluded(&[9]);

struct Scripted {
	answer: Option<Vec<u8>>,
	calls: Vec<String>,
}

impl HostTransport for &mut Scripted {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let call: HostPortCall<'_> = decode_all(message).unwrap();
		self.calls.push(format!("{call:?}"));
		match &self.answer {
			Some(answer) => Ok([vec![0], answer.clone()].concat()),
			None => Ok(reply::<()>(
				message[0],
				Err(ValueError::from(CoreError::OperatorWithPaneMissing).into()),
			)?),
		}
	}
}

type Scripting<'s> = HostPortClient<&'s mut Scripted>;

thread_local! {
	static CROSSED: RefCell<BTreeSet<u8>> = const { RefCell::new(BTreeSet::new()) };
}

fn crossing<R: Debug + PartialEq>(
	expected: HostPortCall<'_>,
	answer: HostPortReply,
	outcome: R,
	run: impl Fn(&mut PortContext<'_, Scripting<'_>>) -> Result<R, SdkError>,
) {
	let answer = encoded(&answer);
	CROSSED.with_borrow_mut(|crossed| crossed.insert(answer[0]));
	let mut host = Scripted {
		answer: Some(answer),
		calls: Vec::new(),
	};
	let mut client = HostPortClient {
		transport: &mut host,
	};
	assert_eq!(run(&mut plain(&mut client, page(9))).unwrap(), outcome, "the answer to {expected:?}");
	assert_eq!(host.calls, [format!("{expected:?}")], "exactly this call must reach the port");

	host.answer = None;
	let mut client = HostPortClient {
		transport: &mut host,
	};
	let refused = run(&mut plain(&mut client, page(9))).unwrap_err();
	let SdkError::Engine(refused) = refused else {
		panic!("the host error of {expected:?} arrived as {refused:?}");
	};
	assert_eq!(refused.0.code, ValueError::from(CoreError::OperatorWithPaneMissing).0.code);
}

pub(crate) fn slot(id: &[u8]) -> Vec<u8> {
	let mut slot = id.to_vec();
	slot.resize(suffix_width_of(KeyspaceId::GUEST_ACCUMULATOR).unwrap(), 0);
	slot
}

pub(crate) fn window_key(id: &[u8]) -> GroupStateKey {
	GroupStateKey::new(GroupId::ROOT, KeyspaceId::GUEST_ACCUMULATOR, slot(id))
}

fn pod(value: u64) -> EncodedPodRow {
	value.encode_state().unwrap()
}

fn key(id: u8) -> EncodedKey {
	EncodedKey::new([id])
}

row!(Priced {
	price: u64
});

struct Priced {
	price: u64,
}

fn state_calls() {
	let (a, b) = (window_key(b"a"), window_key(b"b"));
	crossing(
		HostPortCall::StateTarget {
			operator: OperatorId(3),
		},
		HostPortReply::StateTarget(()),
		(),
		|ctx| ctx.state_target(OperatorId(3)),
	);
	let get = || HostPortCall::StateGet {
		keys: vec![a.clone(), b.clone()],
	};
	let got = || HostPortReply::StateGet(vec![None, Some(pod(4))]);
	let keys = [a.clone(), b.clone()];
	crossing(get(), got(), vec![None, Some(4u64)], |ctx| GuestState::get(&window_state(ctx), &keys));
	crossing(get(), got(), vec![false, true], |ctx| GuestState::contains(&window_state(ctx), &keys));
	crossing(get(), got(), vec![(b.clone(), pod(4))], |ctx| {
		let mut seen = Vec::new();
		window_state(ctx).get_bytes(&keys, &mut |key, row| {
			seen.push((key, row));
			Ok(())
		})?;
		Ok(seen)
	});
	let set = || HostPortCall::StateSet {
		rows: vec![(a.clone(), pod(6))],
	};
	crossing(set(), HostPortReply::StateSet(()), (), |ctx| {
		GuestState::set(&mut window_state(ctx), &[(a.clone(), 6u64)])
	});
	crossing(set(), HostPortReply::StateSet(()), (), |ctx| window_state(ctx).set_bytes(vec![(a.clone(), pod(6))]));
	let remove = || HostPortCall::StateRemove {
		keys: vec![b.clone()],
	};
	crossing(remove(), HostPortReply::StateRemove(()), (), |ctx| {
		GuestState::remove(&mut window_state(ctx), from_ref(&b))
	});
	crossing(remove(), HostPortReply::StateRemove(()), (), |ctx| window_state(ctx).remove_bytes(from_ref(&b)));
	let batch = || StateBatch::from_parts(vec![a.clone()], vec![Some(pod(1))], vec![None]).unwrap();
	crossing(
		HostPortCall::StateBatch {
			keys: vec![a.clone()],
		},
		HostPortReply::StateBatch(batch()),
		batch(),
		|ctx| window_state(ctx).batch_bytes(vec![a.clone()]),
	);
	crossing(
		HostPortCall::StateWriteBatch {
			batch: batch(),
		},
		HostPortReply::StateWriteBatch(()),
		(),
		|ctx| window_state(ctx).write_batch_bytes(batch()),
	);
}

fn scan_calls() {
	let a = window_key(b"a");
	let range = |page| HostPortCall::StateRange {
		group: GROUP,
		keyspace: SPACE,
		start: FLOOR,
		end: CEILING,
		page,
	};
	for (limit, asked) in [(None, 9), (Some(4), 4), (Some(40), 9)] {
		let answer = RangePage {
			rows: vec![(a.clone(), pod(2))],
			resume: None,
		};
		crossing(range(page(asked)), HostPortReply::StateRange(answer), vec![(a.clone(), pod(2))], |ctx| {
			let mut seen = Vec::new();
			let (start, end) = (GuestBound::Included(&[3]), GuestBound::Excluded(&[9]));
			window_state(ctx).range_bytes_visit(GROUP, SPACE, start, end, limit, &mut |key, row| {
				seen.push((key, row));
				Ok(())
			})?;
			Ok(seen)
		});
	}
	crossing(
		HostPortCall::StateLast {
			group: GROUP,
			keyspace: SPACE,
			start: FLOOR,
			end: CEILING,
		},
		HostPortReply::StateLast(Some((a.clone(), pod(2)))),
		Some((a.clone(), pod(2))),
		|ctx| {
			let (start, end) = (GuestBound::Included(&[3]), GuestBound::Excluded(&[9]));
			window_state(ctx).last_bytes(GROUP, SPACE, start, end)
		},
	);
	crossing(
		HostPortCall::StateSweep {
			groups: vec![GROUP, GroupId::ROOT],
			limit: 12,
			keyspaces: KeyspaceMask::windowed(),
		},
		HostPortReply::StateSweep((vec![(a.clone(), pod(2))], true)),
		(vec![(a.clone(), pod(2))], true),
		|ctx| window_state(ctx).sweep_bytes(&[GROUP, GroupId::ROOT], 12, KeyspaceMask::all()),
	);
	let scanned = || {
		vec![ScannedCell {
			group: GROUP,
			rows: vec![(a.clone(), pod(2))],
		}]
	};
	crossing(HostPortCall::TakeScannedCells {}, HostPortReply::TakeScannedCells(scanned()), scanned(), |ctx| {
		window_state(ctx).take_scanned_cells()
	});
}

fn row_number_calls() {
	let created = || vec![(RowNumber(4), true), (RowNumber(9), false)];
	let found = || vec![Some(RowNumber(4)), None];
	let keys = || vec![key(1), key(2)];
	let groups = || vec![GROUP, GroupId::ROOT];
	crossing(
		HostPortCall::GetOrCreateRowNumbers {
			group: GROUP,
			keys: keys(),
		},
		HostPortReply::GetOrCreateRowNumbers(created()),
		created(),
		|ctx| ctx.get_or_create_row_numbers(GROUP, &keys()),
	);
	crossing(
		HostPortCall::GetOrCreateRowNumbersForGroups {
			groups: groups(),
		},
		HostPortReply::GetOrCreateRowNumbersForGroups(created()),
		created(),
		|ctx| ctx.get_or_create_row_numbers_for_groups(&groups()),
	);
	crossing(
		HostPortCall::GetRowNumbers {
			group: GROUP,
			keys: keys(),
		},
		HostPortReply::GetRowNumbers(found()),
		found(),
		|ctx| ctx.get_row_numbers(GROUP, &keys()),
	);
	crossing(
		HostPortCall::RemoveRowNumber {
			group: GROUP,
			keys: keys(),
		},
		HostPortReply::RemoveRowNumber(()),
		(),
		|ctx| ctx.remove_row_number(GROUP, &keys()),
	);
	crossing(
		HostPortCall::RemoveRowNumberForGroup {
			groups: groups(),
		},
		HostPortReply::RemoveRowNumberForGroup(()),
		(),
		|ctx| ctx.remove_row_number_for_group(&groups()),
	);
	crossing(
		HostPortCall::MintRowNumbers {
			count: 5,
		},
		HostPortReply::MintRowNumbers(RowNumber(70)),
		RowNumber(70),
		|ctx| ctx.mint_row_numbers(5),
	);
	crossing(
		HostPortCall::GetRowNumbersForGroups {
			groups: groups(),
		},
		HostPortReply::GetRowNumbersForGroups(found()),
		found(),
		|ctx| ctx.get_row_numbers_for_groups(&groups()),
	);
	crossing(
		HostPortCall::SetRowNumbersForGroups {
			rows: vec![(GROUP, RowNumber(8))],
		},
		HostPortReply::SetRowNumbersForGroups(()),
		(),
		|ctx| ctx.set_row_numbers_for_groups(&[(GROUP, RowNumber(8))]),
	);
}

fn timer_and_dictionary_calls() {
	let due = DateTime::from_nanos(77);
	crossing(
		HostPortCall::ArmTimer {
			due,
			kind: TimerKind::Tick,
			key: key(1),
		},
		HostPortReply::ArmTimer(()),
		(),
		|ctx| ctx.arm_timer(due, TimerKind::Tick, &key(1)),
	);
	crossing(
		HostPortCall::DisarmTimer {
			due,
			kind: TimerKind::Tick,
			key: key(1),
		},
		HostPortReply::DisarmTimer(()),
		(),
		|ctx| ctx.disarm_timer(due, TimerKind::Tick, &key(1)),
	);
	let moves = || {
		vec![TimerMove {
			key: key(1),
			before: None,
			after: Some(due),
		}]
	};
	crossing(
		HostPortCall::RearmTimers {
			kind: TimerKind::Seal,
			moves: moves(),
		},
		HostPortReply::RearmTimers(()),
		(),
		|ctx| ctx.rearm_timers(TimerKind::Seal, &moves()),
	);
	crossing(HostPortCall::FlowWatermark {}, HostPortReply::FlowWatermark(Some(due)), Some(due), |ctx| {
		ctx.flow_watermark()
	});
	let values = [Value::utf8("a"), Value::utf8("b")];
	let id = DictionaryEntryId::U32(3);
	crossing(
		HostPortCall::DictionaryFind {
			dictionary: DictionaryId(6),
			values: values.to_vec(),
		},
		HostPortReply::DictionaryFind(vec![None, Some(id)]),
		vec![None, Some(id)],
		|ctx| ctx.dictionary_find(DictionaryId(6), &values),
	);
	crossing(
		HostPortCall::DictionaryIntern {
			dictionary: DictionaryId(6),
			values: values.to_vec(),
		},
		HostPortReply::DictionaryIntern(vec![id, id]),
		vec![id, id],
		|ctx| ctx.dictionary_intern(DictionaryId(6), &values),
	);
}

fn window_calls() {
	let outcome = || {
		vec![ForgetPassOutcome {
			removed: Count::new(2),
			more: true,
		}]
	};
	crossing(
		HostPortCall::ForgetGroupIdentities {
			groups: vec![GROUP],
			limit: 3,
		},
		HostPortReply::ForgetGroupIdentities(outcome()),
		outcome(),
		|ctx| GuestContext::<Windowed>::forget_group_identities(ctx, &[GROUP], 3),
	);
	crossing(
		HostPortCall::ForgetGroupsAtFlush {
			groups: vec![GROUP],
		},
		HostPortReply::ForgetGroupsAtFlush(()),
		(),
		|ctx| GuestContext::<Windowed>::forget_groups_at_flush(ctx, &[GROUP]),
	);
	let rows = || -> Vec<OperatorQueueEntry> { vec![(key(5), pod(1))] };
	crossing(
		HostPortCall::OperatorQueuePush {
			queue: QUEUE,
			rows: rows(),
		},
		HostPortReply::OperatorQueuePush(()),
		(),
		|ctx| GuestContext::<Windowed>::operator_queue_push(ctx, QUEUE, rows()),
	);
	crossing(
		HostPortCall::OperatorQueuePop {
			queue: QUEUE,
			from: FLOOR,
			through: &[8],
			limit: 2,
		},
		HostPortReply::OperatorQueuePop(rows()),
		rows(),
		|ctx| GuestContext::<Windowed>::operator_queue_pop(ctx, QUEUE, FLOOR, &[8], 2),
	);
	crossing(
		HostPortCall::OperatorQueueFirst {
			queue: QUEUE,
			from: FLOOR,
		},
		HostPortReply::OperatorQueueFirst(rows().pop()),
		rows().pop(),
		|ctx| GuestContext::<Windowed>::operator_queue_first(ctx, QUEUE, FLOOR),
	);
	crossing(
		HostPortCall::OperatorQueuePeek {
			queue: QUEUE,
			from: FLOOR,
			limit: 2,
		},
		HostPortReply::OperatorQueuePeek(rows()),
		rows(),
		|ctx| GuestContext::<Windowed>::operator_queue_peek(ctx, QUEUE, FLOOR, 2),
	);
	crossing(
		HostPortCall::OperatorQueueRemove {
			queue: QUEUE,
			keys: vec![key(5)],
		},
		HostPortReply::OperatorQueueRemove(()),
		(),
		|ctx| GuestContext::<Windowed>::operator_queue_remove(ctx, QUEUE, &[key(5)]),
	);
}

fn emit_calls() {
	let row = |price| {
		let time = DateTime::from_nanos(2);
		Row::new(Vec::new().into(), vec![Value::Uint64(price), Value::Uint64(1), Value::DateTime(time)].into())
	};
	let (number, time) = ([RowNumber(1)], [DateTime::from_nanos(2)]);
	let emit = |diff| HostPortCall::Emit {
		diff: EmitDiff {
			target: Target::Member(2),
			diff,
		},
	};
	let priced = |price| Priced {
		price,
	};
	let (old, new) = (priced(4), priced(5));
	crossing(emit(Diff::insert(vec![row(5)])), HostPortReply::Emit(()), (), |ctx| {
		ctx.emit_insert(Target::Member(2), [&new], &number, &time)
	});
	crossing(emit(Diff::remove(vec![row(5)])), HostPortReply::Emit(()), (), |ctx| {
		ctx.emit_remove(Target::Member(2), [&new], &number, &time)
	});
	crossing(emit(Diff::update(vec![row(4)], vec![row(5)])), HostPortReply::Emit(()), (), |ctx| {
		ctx.emit_update(Target::Member(2), [&old], [&new], &number, &time, &time)
	});
}

#[test]
fn every_binding_call_crosses_as_its_own_method_with_its_own_arguments() {
	// each crossing also answers with an error, which must reach the operator with its code
	state_calls();
	scan_calls();
	row_number_calls();
	timer_and_dictionary_calls();
	window_calls();
	emit_calls();
	let crossed = CROSSED.with_borrow(|crossed| crossed.clone());
	let methods = (0..=u8::MAX).take_while(|tag| match decode_all::<HostPortCall<'_>>(from_ref(tag)) {
		Ok(_) => true,
		Err(error) => !error.to_string().contains("HostPort"),
	});
	assert_eq!(crossed.into_iter().collect::<Vec<_>>(), methods.collect::<Vec<u8>>(), "a port method is untested");
}

fn silent(run: impl FnOnce(&mut PortContext<'_, Scripting<'_>>)) {
	let mut host = Scripted {
		answer: None,
		calls: Vec::new(),
	};
	let mut client = HostPortClient {
		transport: &mut host,
	};
	run(&mut plain(&mut client, page(9)));
	assert!(host.calls.is_empty(), "nothing may cross, got {:?}", host.calls);
}

#[test]
fn a_call_the_guest_may_not_make_never_reaches_the_host() {
	let unframed = GroupStateKey::bound_unchecked(EncodedKey::new([0xff; 3]));
	let foreign: GroupStateKey = managed_key_in(GROUP, b"x").unwrap().into();
	for key in [unframed, foreign] {
		silent(|ctx| {
			let mut state = window_state(ctx);
			let refused = "a keyspace its class owns";
			let keys = from_ref(&key);
			assert!(text(GuestState::get::<u64>(&state, keys)).contains(refused));
			assert!(text(GuestState::contains(&state, keys)).contains(refused));
			assert!(text(state.get_bytes(keys, &mut |_, _| Ok(()))).contains(refused));
			assert!(text(state.set_bytes(vec![(key.clone(), pod(1))])).contains(refused));
			assert!(text(state.remove_bytes(keys)).contains(refused));
			assert!(text(state.batch_bytes(vec![key.clone()])).contains(refused));
		});
	}
	silent(|ctx| {
		let state = window_state(ctx);
		let all = GuestBound::Unbounded;
		for space in [KeyspaceId::CUSTOM_MANAGED, QUEUE] {
			let refused = "may not read keyspace";
			let visited = state.range_bytes_visit(GROUP, space, all, all, None, &mut |_, _| Ok(()));
			assert!(text(visited).contains(refused));
			assert!(text(state.last_bytes(GROUP, space, all, all)).contains(refused));
		}
	});
	silent(|ctx| {
		let due = DateTime::from_nanos(1);
		assert!(text(ctx.arm_timer(due, TimerKind::ForgetPass, &key(1))).contains("FLOW_074"));
		assert!(text(ctx.disarm_timer(due, TimerKind::ForgetPass, &key(1))).contains("FLOW_074"));
		assert!(text(ctx.rearm_timers(TimerKind::ForgetPass, &[])).contains("FLOW_074"));
		assert!(text(ctx.rearm_timers(TimerKind::Tick, &[])).contains("FLOW_097"));
		assert!(text(ctx.remove_row_number(GROUP, &[key(1), EncodedKey::new([])])).contains("slot 1 is empty"));
	});
}

#[test]
fn a_write_of_nothing_never_reaches_the_host() {
	silent(|ctx| {
		window_state(ctx).set_bytes(Vec::new()).unwrap();
		window_state(ctx).remove_bytes(&[]).unwrap();
		ctx.remove_row_number(GROUP, &[]).unwrap();
		ctx.remove_row_number_for_group(&[]).unwrap();
	});
}

#[test]
fn an_answer_with_the_wrong_number_of_rows_is_an_error() {
	// zipping a short answer would read the missing keys as absent
	let mut host = Scripted {
		answer: Some(encoded(&HostPortReply::StateGet(vec![None]))),
		calls: Vec::new(),
	};
	let mut client = HostPortClient {
		transport: &mut host,
	};
	let keys = [window_key(b"a"), window_key(b"b")];
	let read = window_state(&mut plain(&mut client, page(9))).get_bytes(&keys, &mut |_, _| Ok(()));
	assert_eq!(text(read), "the host answered 1 rows for 2 state keys");
}

#[test]
fn a_managed_guest_reads_its_own_keys_through_its_class() {
	let id = managed_key_in(GROUP, b"x").unwrap();
	crossing(
		HostPortCall::StateGet {
			keys: vec![id.clone().into()],
		},
		HostPortReply::StateGet(vec![Some(pod(3))]),
		vec![Some(3u64)],
		|ctx| GuestContext::<Managed>::state(ctx).get(from_ref(&id)),
	);
	let mut host = MemoryHost::new(NODE);
	let nostate = PortState::new(&mut host, OperatorClass::Nostate, page(1));
	assert!(text(GuestState::get::<u64>(&nostate, &[id.into()])).contains("a Nostate guest state key"));
}

#[test]
fn the_context_answers_the_call_info_without_asking_the_host() {
	for forgets_groups in [false, true] {
		let mut host = Scripted {
			answer: None,
			calls: Vec::new(),
		};
		let mut client = HostPortClient {
			transport: &mut host,
		};
		let mut told = info();
		told.forgets_groups = forgets_groups;
		let ctx = PortContext::of::<Plain>(&mut client, NODE, told, page(1));
		assert_eq!(GuestContext::<Windowed>::state_forgets_groups(&ctx), forgets_groups);
		assert_eq!((ctx.operator_id(), ctx.batch_time()), (NODE, told.batch_time));
		assert!(host.calls.is_empty());
	}
}

#[test]
fn the_context_answers_the_place_of_a_batch_from_the_call_info() {
	// A guest that always sees a whole change would judge lateness again in every batch.
	for (continues, more) in [(false, false), (false, true), (true, true), (true, false)] {
		let mut host = MemoryHost::new(NODE);
		let mut told = info();
		(told.continues, told.more) = (continues, more);
		let ctx = PortContext::of::<Plain>(&mut host, NODE, told, page(1));
		assert_eq!((ctx.batch_place().continues, ctx.batch_place().more), (continues, more));
	}
}
