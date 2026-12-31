// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::ManuallyDrop, time};

use reifydb_model::common::CommitVersion;

use super::*;
use crate::reset::ResetScope;

const PATIENCE: time::Duration = time::Duration::from_secs(10);

type Outcome = Result<EphemeralSubscriptionId, ValueError>;

fn engine_joined_only_when_green() -> ManuallyDrop<TestEngine> {
	// Dropping the engine joins its threads, so a worker that waits for itself would keep a red test from ending.
	ManuallyDrop::new(TestEngine::new())
}

fn recording(t: &TestEngine) -> (Fixture, Arc<Mutex<BTreeSet<FlowId>>>) {
	let mut fixture = fixture(t, t.inner().spawner());
	let flows = Arc::new(Mutex::new(BTreeSet::new()));
	fixture.worker = t.inner().spawner().spawn_signal(
		"recording-worker",
		RecordingWorker {
			flows: flows.clone(),
		},
	);
	let state = Arc::get_mut(&mut fixture.service.state).expect("only the fixture holds the state");
	state.workers = vec![fixture.worker.actor_ref().clone()];
	(fixture, flows)
}

fn register(t: &TestEngine, service: &EphemeralSubscriptionServiceImpl, done: impl FnOnce(Outcome) + Send + 'static) {
	let txn = t.inner().begin_query(IdentityId::system()).expect("begin query");
	let flow_dag = FlowDag::builder(FlowId(SUBSCRIPTION.0)).build();
	service.register_then(flow_dag, context(), txn, Box::new(done));
}

fn assert_nothing_is_left(state: &EphemeralSubscriptionState) {
	assert!(!state.store.contains(&SUBSCRIPTION), "no store entry may be left");
	assert!(!state.position_tracker.all().contains_key(&SUBSCRIPTION), "no position may be left");
	assert!(!state.ephemeral_subscription_flows.read().contains_key(&SUBSCRIPTION), "no flow id may be left");
	assert!(state.resets.owned_by(&[IdentityId::root()]).is_empty(), "no owner may be left");
}

fn commit(t: &TestEngine, namespace: &str) -> CommitVersion {
	t.admin(&format!("create namespace {namespace}"));
	t.inner().current_version().expect("current version")
}

fn assert_refused_after(reset: impl FnOnce(&TestEngine, &EphemeralSubscriptionState)) {
	let t = engine_joined_only_when_green();
	let (fixture, _flows) = recording(&t);
	let state = fixture.service.state.clone();
	let (tx, rx) = mpsc::channel();
	thread::scope(|scope| {
		let recording = state.ephemeral_subscription_flows.read();
		// On this thread, a registration that waits would never let go of the lock above.
		scope.spawn(|| {
			register(&t, &fixture.service, move |outcome| {
				let _ = tx.send(outcome);
			})
		});
		let started = Clock::Real.instant();
		while state.ephemeral_subscription_flows.try_read().is_some() {
			assert!(started.elapsed() < PATIENCE, "precondition: the worker waits to record the flow id");
			thread::yield_now();
		}

		reset(&t, &state);

		drop(recording);
	});
	let outcome = rx.recv_timeout(PATIENCE).expect("the registration is answered");
	let error = outcome.expect_err("a registration over an old catalog must be refused");
	assert_eq!(error.0.code, "ESUBS_011");
	assert_nothing_is_left(&state);
	drop(ManuallyDrop::into_inner(t));
}

#[test]
fn a_reset_before_the_flow_id_is_recorded_is_never_missed() {
	// The reset found no flow id to discard, so only a check that comes after the record can still see it.
	assert_refused_after(|t, state| state.resets.record(commit(t, "one"), &ResetScope::Everyone));
}

#[test]
fn a_reset_is_remembered_until_the_waiting_registration_has_checked_it() {
	// Every reset forgets the older ones that no open transaction can miss, so ours must still be open.
	assert_refused_after(|t, state| {
		state.resets.record(commit(t, "one"), &ResetScope::Everyone);
		let second = commit(t, "two");
		state.resets.forget_until(state.multi.query_done_until());
		state.resets.record(second, &ResetScope::Identities(vec![IdentityId::anonymous()]));
	});
}

#[test]
fn a_subscription_given_back_on_its_own_worker_leaves_nothing_and_frees_the_worker() {
	// A client that is gone is noticed on the worker thread, which can never wait for itself.
	let t = engine_joined_only_when_green();
	let (fixture, flows) = recording(&t);
	let service = EphemeralSubscriptionServiceImpl {
		state: fixture.service.state.clone(),
	};
	let (tx, rx) = mpsc::channel();
	register(&t, &fixture.service, move |outcome| {
		let _ = tx.send(outcome.map(|id| service.give_back(id)));
	});

	rx.recv_timeout(PATIENCE).expect("giving back must not wait").expect("the registration succeeds");
	assert_nothing_is_left(&fixture.service.state);
	flows.lock().clear();
	let (tx, rx) = mpsc::channel();
	register(&t, &fixture.service, move |outcome| {
		let _ = tx.send(outcome);
	});
	let again = rx.recv_timeout(PATIENCE).expect("the worker must still work");
	assert!(matches!(again, Ok(SUBSCRIPTION)), "{again:?}");
	assert!(flows.lock().contains(&FlowId(SUBSCRIPTION.0)));
	drop(ManuallyDrop::into_inner(t));
}

#[test]
fn a_registration_lost_to_a_shutdown_is_answered_and_leaves_nothing_behind() {
	// Nobody waits on this thread, so a lost registration that stays silent leaves its client without an answer.
	let t = TestEngine::new();
	let system = ActorSystem::testing(Clock::testing());
	let service = shut_down_service(&t, &system);
	let (tx, rx) = mpsc::channel();

	register(&t, &service, move |outcome| {
		let _ = tx.send(outcome);
	});

	let error = rx
		.recv_timeout(PATIENCE)
		.expect("a lost registration must be answered")
		.expect_err("a registration during shutdown must not succeed");
	assert!(TransactionError::is_shutting_down(&error), "{error:?}");
	assert_nothing_is_left(&service.state);
}
