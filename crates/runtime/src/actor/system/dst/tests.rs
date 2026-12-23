// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use super::*;
use crate::{
	pool::{PoolConfig, Pools},
	sync::mutex::Mutex,
};

const HOUR_NANOS: u64 = 3_600_000_000_000;

struct CounterActor;

#[derive(Debug)]
enum CounterMessage {
	Inc,
	Stop,
}

impl Actor for CounterActor {
	type State = i64;
	type Message = CounterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		0
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			CounterMessage::Inc => *state += 1,
			CounterMessage::Stop => return Directive::Stop,
		}
		Directive::Continue
	}
}

struct OrderActor;

#[derive(Debug, Clone)]
struct OrderMessage(u64);

impl Actor for OrderActor {
	type State = Vec<u64>;
	type Message = OrderMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		Vec::new()
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		state.push(msg.0);
		Directive::Continue
	}
}

struct PanicActor;

#[derive(Debug)]
enum PanicMessage {
	Ok,
	Boom,
}

impl Actor for PanicActor {
	type State = u64;
	type Message = PanicMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		0
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			PanicMessage::Ok => {
				*state += 1;
				Directive::Continue
			}
			PanicMessage::Boom => panic!("actor boom"),
		}
	}
}

struct LogActor {
	log: Arc<Mutex<Vec<String>>>,
}

impl Actor for LogActor {
	type State = ();
	type Message = String;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		self.log.lock().push(msg);
		Directive::Continue
	}
}

struct ForwardActor {
	target: ActorRef<String>,
}

impl Actor for ForwardActor {
	type State = ();
	type Message = String;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		let _ = self.target.send(format!("fwd:{msg}"));
		Directive::Continue
	}
}

fn test_system() -> ActorSystem {
	let pools = Pools::new(PoolConfig::default());
	ActorSystem::new(pools, Clock::Mock(MockClock::from_millis(0)))
}

#[test]
fn test_basic_step() {
	let system = test_system();
	let handle = system.spawn_signal("counter", CounterActor);

	handle.actor_ref.send(CounterMessage::Inc).unwrap();
	handle.actor_ref.send(CounterMessage::Inc).unwrap();
	handle.actor_ref.send(CounterMessage::Inc).unwrap();

	for _ in 0..3 {
		match system.step() {
			StepResult::Processed {
				actor_id: 0,
			} => {}
			other => panic!("unexpected: {other:?}"),
		}
	}

	assert!(matches!(system.step(), StepResult::Idle));
}

#[test]
fn test_strict_global_fifo() {
	let system = test_system();

	let log = Arc::new(Mutex::new(Vec::<String>::new()));

	let a = system.spawn_signal(
		"a",
		LogActor {
			log: log.clone(),
		},
	);
	let b = system.spawn_signal(
		"b",
		LogActor {
			log: log.clone(),
		},
	);

	a.actor_ref.send("msg1".into()).unwrap();
	a.actor_ref.send("msg2".into()).unwrap();
	b.actor_ref.send("msg3".into()).unwrap();

	system.run_until_idle();

	assert_eq!(*log.lock(), vec!["msg1", "msg2", "msg3"]);
}

#[test]
fn test_timer_advance() {
	let system = test_system();
	let handle = system.spawn_signal("order", OrderActor);

	let ctx = Context::new(handle.actor_ref.clone(), system.clone(), system.cancellation_token());
	ctx.schedule_once(Duration::from_milliseconds(100).unwrap(), || OrderMessage(42));

	assert!(matches!(system.step(), StepResult::Idle));

	system.advance_time(Duration::from_milliseconds(100).unwrap());

	match system.step() {
		StepResult::Processed {
			actor_id: 0,
		} => {}
		other => panic!("unexpected: {other:?}"),
	}
	assert!(matches!(system.step(), StepResult::Idle));
}

#[test]
fn test_timer_deadline_ordering() {
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let handle = system.spawn_signal(
		"log",
		LogActor {
			log: log.clone(),
		},
	);

	let ctx = Context::new(handle.actor_ref.clone(), system.clone(), system.cancellation_token());

	ctx.schedule_once(Duration::from_milliseconds(300).unwrap(), || "t300".into());
	ctx.schedule_once(Duration::from_milliseconds(100).unwrap(), || "t100".into());
	ctx.schedule_once(Duration::from_milliseconds(200).unwrap(), || "t200".into());

	system.advance_time(Duration::from_milliseconds(300).unwrap());
	system.run_until_idle();

	assert_eq!(*log.lock(), vec!["t100", "t200", "t300"]);
}

#[test]
fn test_timer_repeat() {
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let handle = system.spawn_signal(
		"log",
		LogActor {
			log: log.clone(),
		},
	);

	let ctx = Context::new(handle.actor_ref.clone(), system.clone(), system.cancellation_token());
	ctx.schedule_repeat(Duration::from_milliseconds(100).unwrap(), "tick".to_string());

	system.advance_time(Duration::from_milliseconds(350).unwrap());
	system.run_until_idle();

	assert_eq!(log.lock().len(), 3);
}

#[test]
fn a_clock_jump_fires_a_repeat_timer_once_not_once_per_missed_interval() {
	// Replaying every missed interval after a jump floods the mailbox without bound.
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let handle = system.spawn_signal(
		"log",
		LogActor {
			log: log.clone(),
		},
	);
	let ctx = Context::new(handle.actor_ref.clone(), system.clone(), system.cancellation_token());
	ctx.schedule_repeat(Duration::from_milliseconds(100).unwrap(), "tick".to_string());

	system.mock_clock().set_nanos(HOUR_NANOS);
	system.advance_time(Duration::from_milliseconds(1).unwrap());
	system.run_until_idle();

	assert_eq!(log.lock().len(), 1);
}

#[test]
fn advancing_time_never_moves_the_clock_backwards() {
	// A tick that sees a time before the jump means the clock was rewound to a stale deadline.
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let handle = system.spawn_signal(
		"log",
		LogActor {
			log: log.clone(),
		},
	);
	let ctx = Context::new(handle.actor_ref.clone(), system.clone(), system.cancellation_token());
	let clock = system.mock_clock().clone();
	ctx.schedule_repeat_fn(Duration::from_milliseconds(100).unwrap(), move || clock.now().to_nanos().to_string());

	system.mock_clock().set_nanos(HOUR_NANOS);
	system.advance_time(Duration::from_milliseconds(250).unwrap());
	system.run_until_idle();

	let seen: Vec<u64> = log.lock().iter().map(|nanos| nanos.parse().unwrap()).collect();
	assert!(!seen.is_empty(), "the repeat timer must fire after the jump");
	assert!(
		seen.iter().all(|&nanos| nanos >= HOUR_NANOS),
		"a tick saw a time before the jump: {:?}",
		&seen[..seen.len().min(5)]
	);
	assert_eq!(u64::try_from(system.mock_clock().now().to_nanos()).unwrap(), HOUR_NANOS + 250_000_000);
}

#[test]
fn after_a_clock_jump_the_repeat_timer_counts_from_the_new_time() {
	// Counting from the stale deadline would fire early or in bursts after the jump.
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let handle = system.spawn_signal(
		"log",
		LogActor {
			log: log.clone(),
		},
	);
	let ctx = Context::new(handle.actor_ref.clone(), system.clone(), system.cancellation_token());
	ctx.schedule_repeat(Duration::from_milliseconds(100).unwrap(), "tick".to_string());

	system.mock_clock().set_nanos(HOUR_NANOS);
	system.advance_time(Duration::from_milliseconds(1).unwrap());
	system.run_until_idle();
	assert_eq!(log.lock().len(), 1, "one tick at the jump");

	system.advance_time(Duration::from_milliseconds(98).unwrap());
	system.run_until_idle();
	assert_eq!(log.lock().len(), 1, "no tick before a full interval after the jump");

	system.advance_time(Duration::from_milliseconds(1).unwrap());
	system.run_until_idle();
	assert_eq!(log.lock().len(), 2, "the next tick lands one interval after the jump");
}

#[test]
fn test_run_until_idle_with_forwarding() {
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let log_handle = system.spawn_signal(
		"log",
		LogActor {
			log: log.clone(),
		},
	);
	let fwd_handle = system.spawn_signal(
		"fwd",
		ForwardActor {
			target: log_handle.actor_ref.clone(),
		},
	);

	fwd_handle.actor_ref.send("hello".into()).unwrap();
	system.run_until_idle();

	assert_eq!(*log.lock(), vec!["fwd:hello"]);
}

#[test]
fn test_panic_handling() {
	let system = test_system();
	let handle = system.spawn_signal("panic", PanicActor);

	handle.actor_ref.send(PanicMessage::Ok).unwrap();
	handle.actor_ref.send(PanicMessage::Boom).unwrap();

	assert!(matches!(
		system.step(),
		StepResult::Processed {
			actor_id: 0
		}
	));

	match system.step() {
		StepResult::Panicked {
			actor_id: 0,
			..
		} => {}
		other => panic!("expected Panicked, got {other:?}"),
	}

	assert!(handle.actor_ref.send(PanicMessage::Ok).is_err());
	assert_eq!(system.alive_count(), 0);
}

#[test]
fn test_actor_stop() {
	let system = test_system();
	let handle = system.spawn_signal("counter", CounterActor);

	handle.actor_ref.send(CounterMessage::Inc).unwrap();
	handle.actor_ref.send(CounterMessage::Stop).unwrap();
	handle.actor_ref.send(CounterMessage::Inc).unwrap();

	assert!(matches!(
		system.step(),
		StepResult::Processed {
			actor_id: 0
		}
	));
	assert!(matches!(
		system.step(),
		StepResult::Stopped {
			actor_id: 0
		}
	));

	assert!(matches!(system.step(), StepResult::Idle));

	assert!(handle.actor_ref.send(CounterMessage::Inc).is_err());
	assert_eq!(system.alive_count(), 0);
}

#[test]
fn an_actor_that_stops_is_freed_while_a_live_one_is_kept() {
	// Without the release on stop, what a stopped actor holds stays alive until the system shuts down.
	struct Holder(#[allow(dead_code)] Arc<()>);

	impl Actor for Holder {
		type State = ();
		type Message = ();

		fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

		fn handle(&self, _state: &mut Self::State, _msg: (), _ctx: &Context<Self::Message>) -> Directive {
			Directive::Stop
		}
	}

	let system = test_system();
	let held = Arc::new(());
	let live = system.spawn_signal("live", Holder(held.clone()));
	let short = system.spawn_ephemeral("short", Holder(held.clone()));

	short.actor_ref.send(()).unwrap();
	system.run_until_idle_or_panic();
	assert_eq!(Arc::strong_count(&held), 2, "a stopped actor must drop what it holds");

	live.actor_ref.send(()).unwrap();
	system.run_until_idle_or_panic();
	assert_eq!(Arc::strong_count(&held), 1, "the live actor must be kept until its own stop");
}

#[test]
fn test_multiple_actors_fifo() {
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));

	let a = system.spawn_signal(
		"a",
		LogActor {
			log: log.clone(),
		},
	);
	let b = system.spawn_signal(
		"b",
		LogActor {
			log: log.clone(),
		},
	);
	let c = system.spawn_signal(
		"c",
		LogActor {
			log: log.clone(),
		},
	);

	a.actor_ref.send("a1".into()).unwrap();
	b.actor_ref.send("b1".into()).unwrap();
	c.actor_ref.send("c1".into()).unwrap();
	a.actor_ref.send("a2".into()).unwrap();
	b.actor_ref.send("b2".into()).unwrap();

	system.run_until_idle();

	assert_eq!(*log.lock(), vec!["a1", "b1", "c1", "a2", "b2"]);
}

#[test]
fn test_spawner_tracks_system_liveness() {
	let system = test_system();
	let spawner = system.spawner();
	assert!(spawner.is_alive());
	assert!(spawner.cancellation_token().is_some());

	drop(system);

	assert!(!spawner.is_alive(), "spawner must observe the system drop");
	assert!(spawner.cancellation_token().is_none());
}

#[test]
fn test_spawner_spawns_onto_the_same_system() {
	let system = test_system();
	let spawner = system.spawner();

	let handle = spawner.spawn_signal("via-spawner", CounterActor);
	handle.actor_ref.send(CounterMessage::Inc).unwrap();
	handle.actor_ref.send(CounterMessage::Inc).unwrap();
	system.run_until_idle();

	assert_eq!(system.alive_count(), 1);
}

#[test]
fn a_spawned_actor_ref_reaches_the_system_that_runs_it() {
	// A blocking wait holds only an actor ref; it must find the very system that steps that actor.
	// Mutation: never calling set_system at spawn leaves system() None and this fails.
	let system = test_system();
	let handle = system.spawn_signal("counter", CounterActor);
	handle.actor_ref.send(CounterMessage::Inc).unwrap();

	let reached = handle.actor_ref().system().expect("a live system must be reachable from its actor ref");
	assert!(matches!(
		reached.step(),
		StepResult::Processed {
			actor_id: 0
		}
	));
	assert!(matches!(system.step(), StepResult::Idle), "the step must have run on the same system");
}

#[test]
fn an_actor_ref_never_keeps_its_system_alive() {
	// A strong link from ref to system would leak every system whose refs outlive it.
	// Mutation: returning the spawner's system without the liveness check panics or yields Some here.
	let system = test_system();
	let handle = system.spawn_signal("counter", CounterActor);
	system.shutdown();
	drop(system);

	assert!(handle.actor_ref().system().is_none());
}

impl fmt::Debug for StepResult {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			StepResult::Processed {
				actor_id,
			} => write!(f, "Processed {{ actor_id: {actor_id} }}"),
			StepResult::Panicked {
				actor_id,
				..
			} => write!(f, "Panicked {{ actor_id: {actor_id} }}"),
			StepResult::Stopped {
				actor_id,
			} => write!(f, "Stopped {{ actor_id: {actor_id} }}"),
			StepResult::Idle => write!(f, "Idle"),
		}
	}
}

fn seeded_log(seed: u64) -> Vec<String> {
	let system = test_system();
	system.seed_schedule(seed);
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let actors: Vec<_> = ["a", "b", "c"]
		.into_iter()
		.map(|name| {
			system.spawn_signal(
				name,
				LogActor {
					log: log.clone(),
				},
			)
		})
		.collect();
	for round in 0..5 {
		for (name, actor) in ["a", "b", "c"].into_iter().zip(&actors) {
			actor.actor_ref.send(format!("{name}{round}")).unwrap();
		}
	}
	system.run_until_idle();
	let out = log.lock().clone();
	out
}

#[test]
fn test_seeded_order_replays_for_one_seed() {
	assert_eq!(seeded_log(42), seeded_log(42));
}

#[test]
fn test_seeded_order_differs_across_seeds() {
	let orders: HashSet<Vec<String>> = (1..=16).map(seeded_log).collect();
	assert!(orders.len() >= 2, "16 schedule seeds gave {} distinct orders", orders.len());
}

#[test]
fn test_seeded_order_keeps_each_mailbox_fifo() {
	for seed in 1..=16 {
		let log = seeded_log(seed);
		for name in ["a", "b", "c"] {
			let own: Vec<&String> = log.iter().filter(|msg| msg.starts_with(name)).collect();
			let sent: Vec<String> = (0..5).map(|round| format!("{name}{round}")).collect();
			assert_eq!(own, sent.iter().collect::<Vec<_>>(), "seed {seed} reordered the mailbox of {name}");
		}
	}
}

#[test]
fn test_seeded_order_picks_among_child_scopes() {
	let mut firsts = HashSet::new();
	for seed in 1..=16 {
		let system = test_system();
		system.seed_schedule(seed);
		let log = Arc::new(Mutex::new(Vec::<String>::new()));
		let one = system.scope().spawn_signal(
			"one",
			LogActor {
				log: log.clone(),
			},
		);
		let two = system.scope().spawn_signal(
			"two",
			LogActor {
				log: log.clone(),
			},
		);
		one.actor_ref.send("one".into()).unwrap();
		two.actor_ref.send("two".into()).unwrap();
		system.run_until_idle();
		firsts.insert(log.lock()[0].clone());
	}
	assert_eq!(firsts.len(), 2, "16 schedule seeds always ran the same child scope first: {firsts:?}");
}

#[test]
fn a_cancelled_actor_handles_no_further_message() {
	// The host loop stops a cancelled actor before its next message; handling it here lets shutdown finish cut-off
	// work.
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let handle = system.spawn_signal(
		"log",
		LogActor {
			log: log.clone(),
		},
	);
	for msg in ["a", "b", "c"] {
		handle.actor_ref.send(msg.into()).unwrap();
	}
	assert!(matches!(system.step(), StepResult::Processed { .. }));
	system.cancellation_token().cancel();
	assert!(matches!(system.step(), StepResult::Stopped { .. }), "a cancelled actor must stop on its next turn");
	assert_eq!(*log.lock(), vec!["a".to_string()], "no message may run after the cancel");
}

#[test]
fn a_scope_shutdown_stops_its_actors_before_their_queued_messages() {
	// A subsystem stops through its scope; running the queue first is how a half-built backfill finished under DST.
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let scope = system.scope();
	let handle = scope.spawn_signal(
		"log",
		LogActor {
			log: log.clone(),
		},
	);
	for msg in ["a", "b", "c"] {
		handle.actor_ref.send(msg.into()).unwrap();
	}
	scope.shutdown();
	assert!(log.lock().is_empty(), "queued messages ran after the scope was shut down: {:?}", log.lock());
	assert!(!handle.actor_ref.is_alive(), "the scope shutdown must leave its actor stopped");
}

#[test]
fn a_scope_shutdown_leaves_the_parent_actors_running() {
	// Checking the wrong token stops every actor at the first subsystem shutdown, not just that subsystem's.
	let system = test_system();
	let log = Arc::new(Mutex::new(Vec::<String>::new()));
	let parent = system.spawn_signal(
		"parent",
		LogActor {
			log: log.clone(),
		},
	);
	system.scope().shutdown();
	parent.actor_ref.send("still running".into()).unwrap();
	system.run_until_idle();
	assert_eq!(*log.lock(), vec!["still running".to_string()]);
}
