// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
};

#[derive(Debug, thiserror::Error)]
pub enum PolicyError {
	#[error("Policy '{policy_name}' denied {operation} on {target}")]
	PolicyDenied {
		policy_name: String,
		operation: String,
		target: String,
	},

	#[error("No {operation} policy defined on {target}")]
	NoPolicyined {
		operation: String,
		target: String,
		target_type: String,
	},

	#[error("{session_type} session denied for identity")]
	SessionDenied {
		session_type: String,
	},

	#[error("DISPATCH of {event}::{variant} was refused: no call policy grants call on the handler {handler}")]
	HandlerCallDenied {
		event: String,
		variant: String,
		handler: String,
	},
	#[error("only root or system may create procedure {procedure} with run_as: system")]
	RunAsSystemDenied {
		procedure: String,
		fragment: Fragment,
	},
	#[error("the {operation} body of a policy may not read a stored object")]
	BodyReadsObject {
		operation: String,
	},
	#[error(
		"a {object} over a policy that reads $identity is not implemented for a creator other than root or system"
	)]
	CreatorIdentityNotImplemented {
		object: String,
	},
}

impl IntoDiagnostic for PolicyError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			PolicyError::PolicyDenied {
				policy_name,
				operation,
				target,
			} => Diagnostic {
				code: "POLICY_001".to_string(),
				rql: None,
				message: format!("Policy '{}' denied {} on {}", policy_name, operation, target),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("The write operation violates a policy constraint".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			PolicyError::NoPolicyined {
				operation,
				target,
				target_type,
			} => Diagnostic {
				code: "POLICY_002".to_string(),
				rql: None,
				message: format!("No {} policy defined for {} on {}", operation, operation, target),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some({
					let article = |word: &str| {
						if matches!(
							word.as_bytes().first(),
							Some(b'a' | b'e' | b'i' | b'o' | b'u')
						) {
							"an"
						} else {
							"a"
						}
					};
					format!(
						"Define {} {} policy with {} {} clause to allow {} operations",
						article(&target_type),
						target_type,
						article(&operation),
						operation,
						operation
					)
				}),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			PolicyError::SessionDenied {
				session_type,
			} => Diagnostic {
				code: "SESSION_001".to_string(),
				rql: None,
				message: format!("{} session denied for identity", session_type),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Create a session policy to grant access".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			PolicyError::HandlerCallDenied {
				event,
				variant,
				handler,
			} => Diagnostic {
				code: "POLICY_003".to_string(),
				rql: None,
				message: format!(
					"DISPATCH of {}::{} was refused: no call policy grants call on the handler {}",
					event, variant, handler
				),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some(format!(
					"A handler runs with the identity that dispatched the event. Grant it with:\n  CREATE PROCEDURE POLICY ON {} {{ call: {{ filter {{ ... }} }} }}",
					handler
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			PolicyError::RunAsSystemDenied {
				procedure,
				fragment,
			} => Diagnostic {
				code: "POLICY_004".to_string(),
				rql: None,
				message: format!("only root or system may create procedure {} with run_as: system", procedure),
				column: None,
				fragment,
				label: None,
				help: Some(
					"Create it as root or system (for example in a migration), or use run_as: caller"
						.to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			PolicyError::BodyReadsObject {
				operation,
			} => Diagnostic {
				code: "POLICY_005".to_string(),
				rql: None,
				message: format!("the {} body of a policy may not read a stored object", operation),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Write the body as filters on the row and on $identity only".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
			PolicyError::CreatorIdentityNotImplemented {
				object,
			} => Diagnostic {
				code: "POLICY_006".to_string(),
				rql: None,
				message: format!(
					"a {} over a policy that reads $identity is not implemented for a creator other than root or system",
					object
				),
				column: None,
				fragment: Fragment::None,
				label: None,
				help: Some("Create it as root or system".to_string()),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
		}
	}
}

impl From<PolicyError> for ValueError {
	fn from(err: PolicyError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}
