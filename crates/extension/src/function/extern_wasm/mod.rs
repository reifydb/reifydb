// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod loader;

use std::sync::Arc;

use postcard::{Error as PostcardError, from_bytes, take_from_bytes, to_allocvec};
use reifydb_codec::row::{
	shape::{RowFamily, RowShape, RowShapeField},
	wire::{encode_shape, encode_values_row},
};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Prepared, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		identity::IdentityId,
		uuid::Uuid7,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::loader::extern_wasm::{ExternWasmInstance, ExternWasmModule};

pub struct ExternWasmScalarFunction {
	info: RoutineInfo,
	module: ExternWasmModule,
}

struct BoundInstance {
	shape: RowShape,
	instance: ExternWasmInstance,
}

impl ExternWasmScalarFunction {
	pub fn new(name: impl Into<String>, module: ExternWasmModule) -> Self {
		let name = name.into();
		Self {
			info: RoutineInfo::new(&name),
			module,
		}
	}

	pub fn name(&self) -> &str {
		&self.info.name
	}

	fn err(&self, reason: impl Into<String>) -> RoutineError {
		RoutineError::FunctionExecutionFailed {
			function: Fragment::internal(&self.info.name),
			reason: reason.into(),
		}
	}

	fn bound_instance(&self, input_types: &[TypeSpec]) -> Result<BoundInstance, RoutineError> {
		let shape = args_shape(input_types).map_err(|reason| self.err(reason))?;
		let descriptor = encode_shape(&shape).map_err(|e| self.err(e.to_string()))?;
		let mut instance = self.module.instance().map_err(|e| self.err(e.to_string()))?;
		instance.call("bind", &descriptor).map_err(|e| self.err(e.to_string()))?;
		Ok(BoundInstance {
			shape,
			instance,
		})
	}

	fn call(&self, bound: &mut BoundInstance, args: &[Value]) -> Result<Value, RoutineError> {
		let row = encode_values_row(&bound.shape, args).map_err(|e| self.err(e.to_string()))?;
		let output = bound.instance.call("scalar", &row).map_err(|e| self.err(e.to_string()))?;
		let value = decode_guest_value(&output)
			.map_err(|e| self.err(format!("the guest result is not one value: {e}")))?;
		if let Some((what, version, expected)) = wrong_uuid_version(&value) {
			return Err(self.err(format!("guest {what} is a uuid v{version}, not a uuid v{expected}")));
		}
		Ok(match value {
			Value::None {
				..
			}
			| Value::Any(_) => value,
			value => Value::Any(Box::new(value)),
		})
	}
}

fn decode_guest_value(bytes: &[u8]) -> Result<Value, PostcardError> {
	let identity = to_allocvec(&Value::IdentityId(IdentityId::default()))?;
	let (identity_tag, _) = take_from_bytes::<u32>(&identity)?;
	match take_from_bytes::<u32>(bytes) {
		Ok((tag, rest)) if tag == identity_tag => Ok(Value::IdentityId(IdentityId(from_bytes::<Uuid7>(rest)?))),
		_ => from_bytes(bytes),
	}
}

pub(crate) fn wrong_uuid_version(value: &Value) -> Option<(&'static str, usize, usize)> {
	let (what, uuid, expected) = match value {
		Value::Uuid4(uuid) => ("uuid4", uuid.0, 4),
		Value::Uuid7(uuid) => ("uuid7", uuid.0, 7),
		Value::IdentityId(id) => ("identity id", id.0.0, 7),
		_ => return None,
	};
	match uuid.get_version_num() {
		version if version != expected => Some((what, version, expected)),
		_ => None,
	}
}

fn args_shape(input_types: &[TypeSpec]) -> Result<RowShape, String> {
	let fields = input_types
		.iter()
		.map(|spec| &spec.value_type)
		.enumerate()
		.map(|(index, value_type)| match value_type {
			ValueType::List(_)
			| ValueType::Record(_)
			| ValueType::Tuple(_)
			| ValueType::Enum(_)
			| ValueType::Digest {
				..
			} => Err(format!("argument {index} of type {value_type:?} cannot be passed to a WASM function")),
			_ => Ok(RowShapeField::of(format!("arg{index}"), value_type.clone())),
		})
		.collect::<Result<Vec<_>, String>>()?;
	Ok(RowShape::new(RowFamily::Pod, fields))
}

// SAFETY: holds a name and a compiled module; each instance gets its own store and is only used under a Mutex.
unsafe impl Send for ExternWasmScalarFunction {}
unsafe impl Sync for ExternWasmScalarFunction {}

impl<'a> Routine<FunctionContext<'a>> for ExternWasmScalarFunction {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Any
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let mut bound = self.bound_instance(ctx.input_types)?;
		self.call(&mut bound, args)
	}
}

impl Function for ExternWasmScalarFunction {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn answers_alike_when_repeated(&self) -> bool {
		false
	}

	fn prepare(
		&self,
		ctx: &mut FunctionContext<'_>,
		_constants: &[Option<&Value>],
	) -> Result<Option<Prepared>, RoutineError> {
		Ok(Some(Arc::new(Mutex::new(self.bound_instance(ctx.input_types)?))))
	}

	fn execute_prepared(
		&self,
		ctx: &mut FunctionContext<'_>,
		args: &[Value],
		prepared: Option<&Prepared>,
	) -> Result<Value, RoutineError> {
		match prepared.and_then(|prepared| prepared.downcast_ref::<Mutex<BoundInstance>>()) {
			Some(bound) => self.call(&mut bound.lock(), args),
			None => self.execute(ctx, args),
		}
	}

	fn arity(&self) -> Arity {
		Arity::Any
	}
}
