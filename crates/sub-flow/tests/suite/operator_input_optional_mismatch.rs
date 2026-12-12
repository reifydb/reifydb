// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread::sleep;

use reifydb::{
	SqliteConfig, WithSubsystem, embedded,
	testing::db::{TempDbPath, TestDb},
};
use reifydb_core::{
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	operator_with::ApplyWith,
};
use reifydb_runtime::{RuntimeConfig, context::clock::Clock, fatal::FatalConfig};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		NostateOperator, OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Nostate},
		view::ChangeView,
	},
};
use reifydb_sub_api::subsystem::HealthStatus;
use reifydb_value::{
	config::ExtensionParams,
	value::{constraint::TypeConstraint, duration::Duration, value_type::ValueType},
};

const TIMEOUT: Duration = Duration::from_seconds_const(10);

const OPTIONAL_G: &[OperatorColumn] = &[OperatorColumn {
	name: "g",
	type_constraint: TypeConstraint::optional_of(ValueType::Int32),
	description: "group key, declared optional",
	dictionary_of: None,
}];

const REQUIRED_G: &[OperatorColumn] = &[OperatorColumn {
	name: "g",
	type_constraint: TypeConstraint::of(ValueType::Int32),
	description: "group key, declared required",
	dictionary_of: None,
}];

struct LenientProbe;

impl OperatorMetadata for LenientProbe {
	const NAME: &'static str = "input_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only operator declaring an optional input column";
	const INPUT_COLUMNS: &'static [OperatorColumn] = OPTIONAL_G;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = OPTIONAL_G;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl NostateOperator for LenientProbe {
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(LenientProbe)
	}

	fn apply(&mut self, _ctx: &mut impl GuestContext<Nostate>, _change: impl ChangeView) -> Result<(), SdkError> {
		Ok(())
	}
}

struct StrictProbe;

impl OperatorMetadata for StrictProbe {
	const NAME: &'static str = "input_probe";
	const VERSION: &'static str = "0.0.2";
	const DESCRIPTION: &'static str = "test-only operator declaring a required input column";
	const INPUT_COLUMNS: &'static [OperatorColumn] = REQUIRED_G;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = OPTIONAL_G;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl NostateOperator for StrictProbe {
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(StrictProbe)
	}

	fn apply(&mut self, _ctx: &mut impl GuestContext<Nostate>, _change: impl ChangeView) -> Result<(), SdkError> {
		Ok(())
	}
}

fn open<O: NostateOperator + OperatorMetadata + 'static>(path: &TempDbPath) -> TestDb {
	TestDb::from(
		embedded::sqlite(SqliteConfig::new(path))
			.with_runtime_config(RuntimeConfig::default().fatal(FatalConfig::disarmed()))
			.with_flow(|f| f.register_nostate_operator::<O>())
			.build()
			.expect("open the sqlite db"),
	)
}

fn poisoned_description(db: &TestDb) -> String {
	let deadline = Clock::Real.instant() + TIMEOUT;
	loop {
		let status =
			db.get_all_component_health().remove("flow").expect("the flow subsystem is registered").status;
		if let HealthStatus::Degraded {
			description,
		} = &status
		{
			return description.clone();
		}
		assert!(Clock::Real.instant() < deadline, "the view flow must be poisoned, last status: {status:?}");
		sleep(Duration::from_milliseconds_const(20).to_std());
	}
}

#[test]
fn an_operator_upgraded_to_require_an_optional_input_poisons_with_the_real_message() {
	// The poison must name the operator and the column, never only the code of an internal wrapper.
	let path = TempDbPath::new("operator_input_optional_mismatch");
	{
		let mut db = open::<LenientProbe>(&path);
		db.admin("CREATE NAMESPACE app");
		db.admin("CREATE TABLE app::t { g: Option(int32) }");
		db.admin("CREATE DEFERRED VIEW app::v { g: Option(int32) } AS { FROM app::t APPLY input_probe{} }");
		assert!(db.await_all_flows(TIMEOUT), "the create must settle before the stop");
		db.stop();
	}
	let mut db = open::<StrictProbe>(&path);

	let description = poisoned_description(&db);
	let refused = db.try_query("FROM app::v").expect_err("a read of a poisoned view must fail");

	assert_eq!(refused.0.code, "FLOW_094", "the poisoned view must refuse the read: {refused:?}");
	let first_line = refused.0.message.lines().next().expect("the refusal has a message");
	assert!(
		first_line.ends_with(
			"registration failed: FLOW_100: input_probe receives g with optional true but declares g with optional false"
		),
		"the refusal must carry FLOW_100 naming the operator and the column on its first line: {:?}",
		refused.0.message
	);
	assert!(
		!refused.0.message.contains("INTERNAL_ERROR") && !refused.0.message.contains("State error"),
		"a declaration mismatch is a user error, never an internal one: {:?}",
		refused.0.message
	);
	assert!(
		description.contains("input_probe receives g"),
		"the flow health must carry the same reason: {description}"
	);
	db.stop();
}

#[test]
fn creating_a_view_whose_operator_requires_an_optional_input_is_refused_with_flow_100() {
	// The create check must refuse the mismatch as a user error naming operator and column, never INTERNAL_ERROR.
	let db = TestDb::from(
		embedded::memory()
			.with_runtime_config(RuntimeConfig::default().fatal(FatalConfig::disarmed()))
			.with_flow(|f| f.register_nostate_operator::<StrictProbe>())
			.build()
			.expect("build memory db with flow"),
	);
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { g: Option(int32) }");

	let Err(err) =
		db.try_admin("CREATE DEFERRED VIEW app::v { g: Option(int32) } AS { FROM app::t APPLY input_probe{} }")
	else {
		panic!("a view feeding an optional column to a required operator input must be refused at create");
	};

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_100", "{diagnostic:?}");
	assert_eq!(
		diagnostic.message, "input_probe receives g with optional true but declares g with optional false",
		"{diagnostic:?}"
	);
}
