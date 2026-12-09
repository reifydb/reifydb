// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicBool, Ordering},
	mpsc::{Receiver, Sender, channel},
};

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb::{
	Params, embedded,
	routine::abi::{
		Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
	},
	testing::db::TestDb,
};
use reifydb_core::{
	interface::catalog::{
		ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome, HydrationConfig},
		id::ephemeral_subscription::EphemeralSubscriptionId,
	},
	value::column::factory::rename,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_sub_subscription_ephemeral::{store::batches::Batches, subsystem::EphemeralSubscriptionSubsystem};
use reifydb_value::value::{
	Value, duration::Duration, identity::IdentityId, system_columns::column_view, value_type::ValueType,
};

struct Latch {
	closed: AtomicBool,
	entered: Sender<()>,
	release: Mutex<Receiver<()>>,
}

struct LatchedPass {
	info: RoutineInfo,
	latch: Arc<Latch>,
}

impl<'a> Routine<FunctionContext<'a>> for LatchedPass {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types[0].clone()
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		if self.latch.closed.load(Ordering::Acquire) {
			self.latch.entered.send(()).unwrap();
			self.latch.release.lock().recv().unwrap();
		}
		Ok(rename(args[0].clone(), ctx.fragment.text()))
	}
}

impl Function for LatchedPass {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}

fn ephemeral_subscribe(db: &TestDb, rql: &str) -> EphemeralSubscriptionId {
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
		} => panic!("expected a local subscription, got a remote one at {}", address),
	}
}

fn drained_ids(subsystem: &EphemeralSubscriptionSubsystem, sub_id: EphemeralSubscriptionId) -> Vec<i32> {
	let mut out = Vec::new();
	for (_, batch) in subsystem.store().drain(&sub_id, Batches::new(usize::MAX)) {
		let id_col = column_view(&batch, "id").unwrap().expect("id column");
		for i in 0..batch.num_rows() {
			match id_col.get_value(i) {
				Value::Int32(v) => out.push(v),
				other => panic!("expected Int32 id, got {:?}", other),
			}
		}
	}
	out
}

#[test]
fn a_dispatch_publishes_nothing_until_every_worker_has_finished() {
	// One commit must reach the store as one unit, or a batch splits one commit across several events.
	let (entered_tx, entered_rx) = channel();
	let (release_tx, release_rx) = channel();
	let latch = Arc::new(Latch {
		closed: AtomicBool::new(false),
		entered: entered_tx,
		release: Mutex::new(release_rx),
	});
	let function = Arc::new(LatchedPass {
		info: RoutineInfo::new("latch::pass"),
		latch: latch.clone(),
	});
	let db = TestDb::from(
		embedded::memory().with_routines(move |routines| routines.register_function(function)).build().unwrap(),
	);
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, v: int32 }");

	let held = ephemeral_subscribe(&db, "from app::t filter { latch::pass(v) > 0 }");
	let free = ephemeral_subscribe(&db, "from app::t");
	assert_eq!(
		db.engine().spawner().pools().coordination_thread_count(),
		1,
		"both workers must share one coordination thread so the free worker's dispatch runs to completion first"
	);
	assert!(
		held.0 % 2 == 1 && free.0.is_multiple_of(2),
		"the free subscription must shard onto worker 0 so its dispatch is queued before the held one's \
		 (held={:?} free={:?})",
		held,
		free
	);

	latch.closed.store(true, Ordering::Release);
	db.command("INSERT app::t [{id: 1, v: 10}]");
	entered_rx
		.recv_timeout(Duration::from_seconds(10).unwrap().to_std())
		.expect("the held worker must reach the latch while evaluating the insert");

	let subsystem = db.subsystem::<EphemeralSubscriptionSubsystem>().expect("subscription subsystem present");
	let pollable_while_held = subsystem.store().pending_batches();

	latch.closed.store(false, Ordering::Release);
	release_tx.send(()).unwrap();

	assert_eq!(
		pollable_while_held, 0,
		"the free worker finished while the held worker is still evaluating the same dispatch, so nothing may \
		 be pollable yet"
	);

	let target = db.progress().tx().current().expect("current version");
	assert!(
		db.progress().reader().wait_for_ephemeral_subscription(target, Duration::from_seconds(10).unwrap()),
		"the subscription consumer must finish the dispatch once the held worker is released"
	);
	assert_eq!(drained_ids(subsystem, free), vec![1], "the free subscription's row must be published");
	assert_eq!(drained_ids(subsystem, held), vec![1], "the held subscription's row must be published");
}
