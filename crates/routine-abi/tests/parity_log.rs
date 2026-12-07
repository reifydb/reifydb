// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{env, fs, path::PathBuf, process};

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::{
	builder::ColumnBuilder,
	view::group_by::{GroupId, GroupRows},
};
use reifydb_routine_abi::{
	Accumulator, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo, broadcast::row_of,
	context::FunctionContext, error::RoutineError, parity,
};
use reifydb_runtime::context::{RuntimeContext, statement::StatementContext};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, column_view::ColumnView, identity::IdentityId, value_type::ValueType},
};

fn int32_column(values: &[Value]) -> (FieldRef, ArrayRef) {
	let mut builder = ColumnBuilder::with_capacity(ValueType::Option(Box::new(ValueType::Int32)), values.len());
	for value in values {
		builder.push_value(value.clone());
	}
	builder.finish("arg")
}

fn echo(ctx: &FunctionContext<'_>, args: &[(FieldRef, ArrayRef)]) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let view = ColumnView::try_from(&args[0])?;
	let mut builder = ColumnBuilder::with_capacity(ValueType::Int32, ctx.row_count);
	for row in 0..ctx.row_count {
		builder.push_value(view.get_value(row_of(view.len(), row)));
	}
	Ok(builder.finish("echo"))
}

struct Agrees {
	info: RoutineInfo,
}

impl<'a> Routine<FunctionContext<'a>> for Agrees {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		echo(ctx, args)
	}
}

struct Disagrees {
	info: RoutineInfo,
}

impl<'a> Routine<FunctionContext<'a>> for Disagrees {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int32
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		echo(ctx, args)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Int32(1) => Ok(Value::Int32(100)),
			Value::Int32(2) => Ok(Value::Int64(2)),
			Value::Int32(3) => Err(RoutineError::FunctionExecutionFailed {
				function: ctx.fragment.clone(),
				reason: "three".to_string(),
			}),
			other => Ok(other.clone()),
		}
	}
}

struct Counter {
	counts: Vec<(GroupId, i64)>,
	per_row_step: i64,
}

impl Accumulator for Counter {
	fn update(&mut self, _args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		for (group, rows) in groups {
			self.add(*group, rows.len() as i64);
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(Vec<GroupId>, (FieldRef, ArrayRef)), RoutineError> {
		let mut builder = ColumnBuilder::with_capacity(ValueType::Int64, self.counts.len());
		for (_, count) in &self.counts {
			builder.push_value(Value::Int64(*count));
		}
		Ok((self.counts.iter().map(|(group, _)| *group).collect(), builder.finish("count")))
	}

	fn heap_size(&self) -> usize {
		0
	}

	fn update_value(&mut self, gid: GroupId, _args: &[Value]) -> Result<(), RoutineError> {
		self.add(gid, self.per_row_step);
		Ok(())
	}
}

impl Counter {
	fn add(&mut self, group: GroupId, count: i64) {
		match self.counts.iter_mut().find(|(seen, _)| *seen == group) {
			Some((_, total)) => *total += count,
			None => self.counts.push((group, count)),
		}
	}
}

struct Counts {
	info: RoutineInfo,
	per_row_step: i64,
}

impl<'a> Routine<FunctionContext<'a>> for Counts {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int64
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		echo(ctx, args)
	}
}

impl Function for Counts {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}

	fn accumulator(
		&self,
		_ctx: &mut FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(Some(Box::new(Counter {
			counts: Vec::new(),
			per_row_step: self.per_row_step,
		})))
	}
}

fn counted(ctx: &mut FunctionContext<'_>, name: &str, per_row_step: i64) -> Vec<i64> {
	let counts = Counts {
		info: RoutineInfo::new(name),
		per_row_step,
	};
	let mut accumulator =
		parity::accumulator(&counts, ctx, &[]).expect("the accumulator is made").expect("an aggregate");
	let args = [int32_column(&[Value::Int32(1), Value::Int32(2), Value::Int32(3)])];
	accumulator.update(&args, &vec![(GroupId(0), vec![0, 2]), (GroupId(1), vec![1])]).expect("the update succeeds");
	let (_, column) = accumulator.finalize().expect("finalize succeeds");
	let view = ColumnView::try_from(&column).expect("a readable column");
	(0..view.len())
		.map(|row| match view.get_value(row) {
			Value::Int64(count) => count,
			other => panic!("a count is an Int64, got {other:?}"),
		})
		.collect()
}

#[test]
fn every_call_is_counted_and_every_disagreeing_row_gets_one_line() {
	// A value form that answers another value, another type or an error must be seen, and a none row must not run
	// it.
	let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("parity-{}.log", process::id()));
	// SAFETY: this file holds one test, so no other thread of the process reads the environment while it is set.
	unsafe {
		env::set_var("W4_PARITY_LOG", &path);
	}
	let runtime = RuntimeContext::testing(0, 0);
	let statement = StatementContext {
		time: runtime.clock.now(),
	};
	let mut ctx = FunctionContext {
		fragment: Fragment::internal("parity"),
		identity: IdentityId::root(),
		row_count: 5,
		runtime_context: &runtime,
		statement: &statement,
		input_types: &[],
	};
	let args = [int32_column(&[
		Value::Int32(1),
		Value::Int32(2),
		Value::none_of(ValueType::Int32),
		Value::Int32(3),
		Value::Int32(4),
	])];
	let agrees = Agrees {
		info: RoutineInfo::new("test::agrees"),
	};
	let disagrees = Disagrees {
		info: RoutineInfo::new("test::disagrees"),
	};
	let agreed = agrees.call(&mut ctx, &args).expect("the column call succeeds");
	let disagreed = disagrees.call(&mut ctx, &args).expect("the column call succeeds");
	assert_eq!(agreed.1.to_data(), disagreed.1.to_data(), "the hook must not change what the call answers");
	assert_eq!(ctx.row_count, 5, "the hook must leave the caller's row count");

	assert_eq!(counted(&mut ctx, "test::counts", 1), vec![2, 1], "the batch form answers, whatever the rows say");
	assert_eq!(
		counted(&mut ctx, "test::miscounts", 5),
		vec![2, 1],
		"the batch form answers, whatever the rows say"
	);

	let log = fs::read_to_string(&path).expect("the parity log is written");
	fs::remove_file(&path).expect("the parity log is removed");
	let lines: Vec<Vec<&str>> = log.lines().map(|line| line.split('\t').collect()).collect();
	let heads: Vec<&[&str]> = lines.iter().map(|line| &line[..line.len().min(4)]).collect();
	assert_eq!(
		heads,
		vec![
			&["call", "test::agrees", "rows=5", "compared=4"][..],
			&["call", "test::disagrees", "rows=5", "compared=4"][..],
			&["diff", "test::disagrees", "value", "row=0"][..],
			&["diff", "test::disagrees", "type", "row=1"][..],
			&["diff", "test::disagrees", "error", "row=3"][..],
			&["accumulator", "test::counts", "created"][..],
			&["accumulator", "test::counts", "finalized", "rows=3"][..],
			&["accumulator", "test::miscounts", "created"][..],
			&["accumulator", "test::miscounts", "finalized", "rows=3"][..],
			&["diff", "test::miscounts", "finalize-value", "rows=3"][..],
		]
	);
	assert_eq!(lines[0][4], "none_rows=1", "the none row of a propagating routine is counted, not run");
	assert_eq!(lines[2][4], "column=Int32(1)");
	assert_eq!(lines[2][5], "value=Int32(100)");
	assert_eq!(lines[3][5], "value=Int64(2)");
	assert!(lines[4][5].contains("three"), "the error line names the error: {:?}", lines[4]);
}
