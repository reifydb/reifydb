// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicUsize, Ordering},
};

use reifydb::{
	Params,
	routine::abi::{
		Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
	},
};
use reifydb_core::interface::catalog::{
	config::ConfigKey,
	ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome, HydrationConfig},
	id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_sub_subscription_ephemeral::subsystem::EphemeralSubscriptionSubsystem;
use reifydb_testing::{db::TestDb, prelude::*, seed::Seeds};
use reifydb_value::value::{Value, duration::Duration, identity::IdentityId, value_type::ValueType};

const SCHEDULES: u64 = 32;

struct CountedPass {
	info: RoutineInfo,
	calls: Arc<AtomicUsize>,
}

impl<'a> Routine<FunctionContext<'a>> for CountedPass {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types[0].clone()
	}

	fn execute(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		self.calls.fetch_add(1, Ordering::AcqRel);
		Ok(args[0].clone())
	}
}

impl Function for CountedPass {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}

struct Fixture {
	db: TestDb,
	left: Watched,
	right: Watched,
}

struct Watched {
	id: EphemeralSubscriptionId,
	calls: Arc<AtomicUsize>,
}

#[test]
fn one_commit_becomes_pollable_for_every_subscription_in_the_same_step() {
	// One commit must reach the store as one unit in every actor order, or a poll between two workers splits it.
	let mut half_done = 0;
	for schedule in 0..SCHEDULES {
		let fixture = subscribed(Seeds {
			workload: 0,
			schedule,
		});
		fixture.db.command("INSERT app::t [{id: 1, v: 10}]");

		let published = fixture.db.spawner().system().spin_until(
			|| {
				let evaluated = (fixture.left.evaluated(), fixture.right.evaluated());
				let pollable =
					(pending(&fixture.db, &fixture.left), pending(&fixture.db, &fixture.right));
				assert_eq!(
					pollable.0, pollable.1,
					"schedule {schedule}: one subscription is pollable before the other"
				);
				if evaluated.0 != evaluated.1 {
					half_done += 1;
					assert_eq!(
						pollable,
						(0, 0),
						"schedule {schedule}: a batch is pollable while a worker still owes its part"
					);
				}
				(pollable == (1, 1)).then_some(())
			},
			Duration::from_seconds_const(10),
		);
		assert!(published.is_some(), "schedule {schedule}: the commit must reach both subscriptions");
	}
	assert!(half_done > 0, "no schedule stopped between the two workers, so the check above never ran");
}

fn subscribed(seeds: Seeds) -> Fixture {
	let left = Arc::new(AtomicUsize::new(0));
	let right = Arc::new(AtomicUsize::new(0));
	let functions = [("count::left", left.clone()), ("count::right", right.clone())];
	let db = TestDb::builder()
		.seeds(seeds)
		.with_config(ConfigKey::EphemeralSubscriptionWorkerThreads, Value::Uint16(2))
		.with_routines(move |routines| {
			functions.into_iter().fold(routines, |routines, (name, calls)| {
				routines.register_function(Arc::new(CountedPass {
					info: RoutineInfo::new(name),
					calls,
				}))
			})
		})
		.memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, v: int32 }");
	let left_id = subscribe(&db, "from app::t filter { count::left(v) > 0 }");
	let right_id = subscribe(&db, "from app::t filter { count::right(v) > 0 }");
	left.store(0, Ordering::Release);
	right.store(0, Ordering::Release);
	Fixture {
		db,
		left: Watched {
			id: left_id,
			calls: left,
		},
		right: Watched {
			id: right_id,
			calls: right,
		},
	}
}

fn subscribe(db: &TestDb, rql: &str) -> EphemeralSubscriptionId {
	let options = EphemeralSubscribeOptions {
		hydration: HydrationConfig {
			enabled: false,
			rows_max: None,
		},
		..EphemeralSubscribeOptions::default()
	};
	match db.engine()
		.ephemeral_subscribe_as(IdentityId::root(), rql, Params::None, options)
		.expect("subscribe as root")
	{
		EphemeralSubscribeOutcome::Local {
			id,
		} => id,
		EphemeralSubscribeOutcome::Remote {
			address,
			..
		} => panic!("expected a local subscription, got a remote one at {address}"),
	}
}

fn pending(db: &TestDb, watched: &Watched) -> u64 {
	db.subsystem::<EphemeralSubscriptionSubsystem>()
		.expect("subscription subsystem present")
		.store()
		.ephemeral_subscription_stats()
		.into_iter()
		.find(|stats| stats.id == watched.id)
		.expect("a live subscription must have a buffer")
		.pending
}

impl Watched {
	fn evaluated(&self) -> bool {
		self.calls.load(Ordering::Acquire) > 0
	}
}
