// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::Diagnostic,
	fragment::Fragment,
	value::{sumtype::SumTypeId, value_type::ValueType},
};

pub(crate) fn config_storage_key_not_found(key: String) -> Diagnostic {
	Diagnostic {
		code: "CA_050".to_string(),
		rql: None,
		message: format!("unknown config key `{}`", key),
		fragment: Fragment::None,
		label: Some("unknown config key".to_string()),
		help: Some("query system.config to see all registered configuration keys".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn config_value_invalid(key: String) -> Diagnostic {
	Diagnostic {
		code: "CA_051".to_string(),
		rql: None,
		message: format!("config value for key `{}` cannot be none", key),
		fragment: Fragment::None,
		label: Some("invalid config value".to_string()),
		help: Some("provide a concrete value such as an integer or boolean".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn config_type_mismatch(key: String, expected: Vec<ValueType>, actual: ValueType) -> Diagnostic {
	let expected_str = expected.iter().map(|t| format!("`{:?}`", t)).collect::<Vec<_>>().join(", ");
	Diagnostic {
		code: "CA_052".to_string(),
		rql: None,
		message: format!("config value for key `{}` must be of type {}, got `{}`", key, expected_str, actual),
		fragment: Fragment::None,
		label: Some("type mismatch".to_string()),
		help: Some(format!("provide a value of type {}", expected_str)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn config_invalid_value(key: String, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_053".to_string(),
		rql: None,
		message: format!("config value for key `{}` is invalid: {}", key, reason),
		fragment: Fragment::None,
		label: Some("invalid config value".to_string()),
		help: None,
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn invalid_binding_config(reason: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_089".to_string(),
		rql: None,
		message: format!("invalid binding config: {}", reason),
		fragment,
		label: Some("invalid binding config".to_string()),
		help: Some("check the protocol's required WITH keys and value constraints".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn series_encoding_config_corrupt(name: String, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_105".to_string(),
		rql: None,
		message: format!("stored config of block encoding '{}' does not decode: {}", name, reason),
		fragment: Fragment::None,
		label: Some("corrupt block encoding config".to_string()),
		help: Some("the series catalog row is corrupt; restore it from a backup".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn source_config_corrupt(name: String, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_128".to_string(),
		rql: None,
		message: format!("stored config of source '{}' does not decode: {}", name, reason),
		fragment: Fragment::None,
		label: Some("invalid source config".to_string()),
		help: Some("the catalog row is corrupt; drop and re-create the source".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn sink_config_corrupt(name: String, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_129".to_string(),
		rql: None,
		message: format!("stored config of sink '{}' does not decode: {}", name, reason),
		fragment: Fragment::None,
		label: Some("invalid sink config".to_string()),
		help: Some("the catalog row is corrupt; drop and re-create the sink".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn sum_type_corrupt(id: SumTypeId, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_135".to_string(),
		rql: None,
		message: format!("stored sumtype {} does not decode: {}", id, reason),
		fragment: Fragment::None,
		label: Some("corrupt sumtype".to_string()),
		help: Some("the sumtype catalog row is corrupt; restore it from a backup".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn source_config_encode(name: String, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_130".to_string(),
		rql: None,
		message: format!("config of source '{}' does not encode: {}", name, reason),
		fragment: Fragment::None,
		label: Some("source config encoding failed".to_string()),
		help: Some("ensure the source config is valid".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn sink_config_encode(name: String, reason: String) -> Diagnostic {
	Diagnostic {
		code: "CA_131".to_string(),
		rql: None,
		message: format!("config of sink '{}' does not encode: {}", name, reason),
		fragment: Fragment::None,
		label: Some("sink config encoding failed".to_string()),
		help: Some("ensure the sink config is valid".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
