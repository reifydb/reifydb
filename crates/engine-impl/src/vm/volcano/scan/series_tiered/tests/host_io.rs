// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_store_column::store::ColumnStore;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	params::Params,
	value::identity::IdentityId,
};
use vortex_buffer::ByteBuffer;

use super::{SCAN, batched, block_on, drive, inline, next_wait, user_rows, windows};
use crate::{
	engine::EngineInternals,
	session::{AsyncSession, Session},
	vm::volcano::query::{
		WaitId,
		io::{IoRequest, IoSlot},
	},
};

fn host_read(store: &ColumnStore, request: &IoRequest) -> ByteBuffer {
	// Offset by one byte so the slot must realign host bytes before decoding.
	let handle = store.open(&request.block).unwrap().expect("sealed block");
	let bytes = handle.fetch(&request.read).unwrap();
	let mut raw = Vec::with_capacity(bytes.len() + 1);
	raw.push(0u8);
	raw.extend_from_slice(bytes.as_slice());
	ByteBuffer::from(raw).slice(1..)
}

#[test]
fn a_sealed_scan_through_the_sync_driver_pauses_once_per_window_and_matches_the_inline_rows() {
	// A driver read that lost a window, or a window that paused per chunk or never, would change rows or the count.
	let (engine, _, _seed) = batched();
	let want = inline(&engine);
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (result, waits) = drive(&mut run, |run, _| run.read_requests());
	assert_eq!(user_rows(&result), want, "the deferred reads lost, repeated or reordered rows");
	assert_eq!(waits, windows(), "every block window must pause exactly once with its chunk reads");
	let session = Session::trusted(engine.clone(), IdentityId::root()).query(SCAN, Params::None);
	assert_eq!(user_rows(&session), want, "the sync session must serve the reads it is handed");
}

#[test]
fn a_sealed_scan_through_the_async_session_serves_every_window_and_matches_the_inline_rows() {
	// An async driver that yielded without serving the requests would spin forever or lose the window.
	let (engine, _, _seed) = batched();
	let want = inline(&engine);
	let (result, _) = block_on(AsyncSession::trusted(engine, IdentityId::root()).query(SCAN, Params::None));
	assert_eq!(user_rows(&result), want, "the async session lost, repeated or reordered rows");
}

#[test]
fn an_expert_host_completing_its_own_misaligned_reads_in_reverse_order_gets_the_inline_rows() {
	// Completions keyed by wait id must not depend on order, and host bytes must be realigned before decode.
	let (engine, store, _seed) = batched();
	let want = inline(&engine);
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (result, waits) = drive(&mut run, |run, requests| {
		for (id, request) in requests.into_iter().rev() {
			run.complete(id, Ok(host_read(&store, &request)));
		}
	});
	assert_eq!(user_rows(&result), want, "host-read bytes produced different rows");
	assert_eq!(waits, windows());
}

#[test]
fn a_read_error_completed_by_the_host_becomes_the_query_error() {
	// A failed chunk read swallowed at resume would return a scan with rows silently missing.
	let (engine, _, _seed) = batched();
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (result, waits) = drive(&mut run, |run, requests| {
		for (index, (id, request)) in requests.into_iter().enumerate() {
			let read = match index {
				0 => Err(ValueError(Box::new(Diagnostic {
					code: "TEST_IO_001".to_string(),
					message: "the device lost the chunk".to_string(),
					..Default::default()
				}))),
				_ => request.read(),
			};
			run.complete(id, read);
		}
	});
	assert_eq!(waits, 1, "the query must end at the first failed window");
	assert_eq!(result.error.expect("the read error must surface").0.code, "TEST_IO_001");
	assert!(result.result_sets.is_empty(), "a failed scan must not return partial rows");
}

#[test]
fn a_wait_left_incomplete_pauses_again_with_the_same_requests_and_loses_no_rows() {
	// A re-step that dropped, reissued or duplicated an outstanding read would spin or change the rows.
	let (engine, _, _seed) = batched();
	let want = inline(&engine);
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let first = loop {
		let requests = next_wait(&mut run).expect("a sealed scan must pause");
		if !requests.is_empty() {
			break requests;
		}
	};
	let ids: Vec<WaitId> = first.iter().map(|(id, _)| *id).collect();
	assert!(ids.len() > 1, "the window must carry several chunk reads to complete some of them");
	let again = next_wait(&mut run).expect("an incomplete wait must pause again");
	assert_eq!(again.iter().map(|(id, _)| *id).collect::<Vec<_>>(), ids, "the same reads must stay open");
	let (last_id, last) = first.last().unwrap();
	run.complete(*last_id, last.read());
	let rest = next_wait(&mut run).expect("a partly completed wait must pause again");
	assert_eq!(rest.iter().map(|(id, _)| *id).collect::<Vec<_>>(), ids[..ids.len() - 1].to_vec());
	for (id, request) in rest {
		run.complete(id, request.read());
	}
	let (result, _) = drive(&mut run, |run, _| run.read_requests());
	assert_eq!(user_rows(&result), want, "re-stepping an incomplete wait lost or duplicated rows");
}

#[test]
fn a_sealed_scan_outside_a_query_run_reads_inline_and_never_pauses() {
	// Executor rql has no driver, so a deferred read there would panic on the unexpected pause.
	let (engine, _, _seed) = batched();
	let want = inline(&engine);
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (result, _) = drive(&mut run, |run, _| run.read_requests());
	assert_eq!(want, user_rows(&result), "the inline path and the query run disagree");
	let mut admin = engine.begin_admin(IdentityId::root()).unwrap();
	let nested = engine.executor().rql(&mut Transaction::Admin(&mut admin), SCAN, Params::None);
	assert_eq!(user_rows(&nested), want, "tx rql over sealed blocks must read inline");
}

#[test]
fn a_misaligned_host_completion_is_realigned_to_the_block_alignment_before_decode() {
	// Decoding host bytes at a misaligned address is unsound for typed buffers, so the slot must realign them.
	let (engine, store, _seed) = batched();
	let mut run = engine.begin_query_run(IdentityId::root(), SCAN, Params::None);
	let (_, request) = loop {
		let requests = next_wait(&mut run).expect("a sealed scan must pause");
		if let Some(first) = requests.into_iter().next() {
			break first;
		}
	};
	let reference = request.read().unwrap();
	assert!(reference.alignment().is_ptr_aligned(reference.as_ptr()));
	let misaligned = host_read(&store, &request);
	assert!(
		!reference.alignment().is_ptr_aligned(misaligned.as_ptr()),
		"the fixture must hand over misaligned bytes"
	);
	let slot = IoSlot::default();
	let id = slot.request(vec![request])[0];
	slot.complete(id, Ok(misaligned));
	let delivered = slot.take(&[id]).expect("a completed wait must be taken").remove(0).unwrap();
	assert!(reference.alignment().is_ptr_aligned(delivered.as_ptr()), "host bytes reached decode misaligned");
	assert_eq!(delivered.as_slice(), reference.as_slice(), "realigning must not change the bytes");
}
