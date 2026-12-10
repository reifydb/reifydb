// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::LazyLock;

use reifydb_routine::function::datetime::{new::DateTimeNew, year::DateTimeYear};
use reifydb_routine_abi::{
	Function,
	context::FunctionContext,
	error::RoutineError,
	value_call::{call_value, result_type},
};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value, date::Date, datetime::DateTime, identity::IdentityId, time::Time,
		value_type::type_spec::TypeSpec,
	},
};

fn spec_of(value: &Value) -> TypeSpec {
	TypeSpec {
		value_type: value.get_type(),
		optional: value.is_none(),
	}
}

fn ctx<'a>(name: &str, input_types: &'a [TypeSpec]) -> FunctionContext<'a> {
	static RUNTIME: LazyLock<RuntimeContext> = LazyLock::new(|| RuntimeContext::testing(0, 0));
	static STATEMENT: LazyLock<StatementContext> = LazyLock::new(|| StatementContext {
		time: RUNTIME.clock.now(),
	});
	FunctionContext {
		fragment: Fragment::internal(name),
		identity: IdentityId::root(),
		runtime_context: &RUNTIME,
		statement: &STATEMENT,
		input_types,
	}
}

fn call(routine: &dyn Function, name: &str, args: Vec<Value>) -> Result<Value, RoutineError> {
	let specs: Vec<TypeSpec> = args.iter().map(spec_of).collect();
	let declared = result_type(routine, &specs);
	call_value(routine, &mut ctx(name, &specs), &args, None, &declared)
}

#[test]
fn datetime_new_with_a_1900_date_returns_that_instant_not_the_epoch() {
	// A u64 order value could not hold a pre epoch nanos count and silently clamped it to 1970.
	let dates = Value::Date(Date::new(1900, 6, 15).unwrap());
	let times = Value::Time(Time::new(12, 0, 0, 0).unwrap());

	let result = call(&DateTimeNew::new(), "datetime::new", vec![dates, times]).unwrap();

	let Value::DateTime(datetime) = &result else {
		panic!("expected a DateTime value");
	};
	let got = datetime.to_nanos();
	let expected = DateTime::new(1900, 6, 15, 12, 0, 0, 0).unwrap().to_nanos();
	assert_eq!(got, expected);
	assert_ne!(DateTime::from_nanos(got).year(), 1970);
}

#[test]
fn datetime_year_of_a_1900_datetime_is_1900() {
	let dates = Value::Date(Date::new(1900, 6, 15).unwrap());
	let times = Value::Time(Time::new(12, 0, 0, 0).unwrap());
	let datetime_value = call(&DateTimeNew::new(), "datetime::new", vec![dates, times]).unwrap();

	let result = call(&DateTimeYear::new(), "datetime::year", vec![datetime_value]).unwrap();

	assert_eq!(result.as_string(), "1900");
}
