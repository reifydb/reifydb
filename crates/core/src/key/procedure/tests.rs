// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ProcedureKey;
use crate::interface::catalog::id::routine::ProcedureId;

#[test]
fn procedure_key_encode_decode() {
	let key = ProcedureKey {
		procedure: ProcedureId::from_raw(0xABCD),
	};
	let encoded = key.encode();
	let key = ProcedureKey::decode(&encoded).unwrap();
	assert_eq!(key.procedure, 0xABCD);
}

use super::ProcedureParamKey;

#[test]
fn procedure_param_key_encode_decode() {
	let key = ProcedureParamKey {
		procedure: ProcedureId::from_raw(0xCAFE),
		param_index: 7,
	};
	let encoded = key.encode();
	let key = ProcedureParamKey::decode(&encoded).unwrap();
	assert_eq!(key.procedure, 0xCAFE);
	assert_eq!(key.param_index, 7);
}
