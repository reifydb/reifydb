// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::env;

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub fn internal_with_context(
	reason: impl Into<String>,
	file: &str,
	line: u32,
	column: u32,
	function: &str,
	module_path: &str,
) -> Diagnostic {
	let reason = reason.into();

	let error_id = format!("ERR-{}:{}", file.rsplit('/').next().unwrap_or(file).replace(".rs", ""), line);

	let detailed_message = format!("Internal error [{}]: {}", error_id, reason);

	let location_info =
		format!("Location: {}:{}:{}\nFunction: {}\nModule: {}", file, line, column, function, module_path);

	let help_message = format!(
		"This is an internal error that should never occur in normal operation.\n\n\
         Please file a bug report at: https://github.com/reifydb/reifydb/issues\n\n\
         Include the following information:\n\
         ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n\
         Error ID: {}\n\
         {}\n\
         Version: {}\n\
         Build: {} ({})\n\
         Platform: {} {}\n\
         ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
		error_id,
		location_info,
		env!("CARGO_PKG_VERSION"),
		option_env!("GIT_HASH").unwrap_or("unknown"),
		option_env!("BUILD_DATE").unwrap_or("unknown"),
		env::consts::OS,
		env::consts::ARCH
	);

	Diagnostic {
		code: "INTERNAL_ERROR".to_string(),
		rql: None,
		message: detailed_message,
		column: None,
		fragment: Fragment::None,
		label: Some(format!("Internal invariant violated at {}:{}:{}", file, line, column)),
		help: Some(help_message),
		notes: vec![
			format!("Error occurred in function: {}", function),
			"This error indicates a critical internal inconsistency.".to_string(),
			"Your database may be in an inconsistent state.".to_string(),
			"Consider creating a backup before continuing operations.".to_string(),
			format!("Error tracking ID: {}", error_id),
		],
		cause: None,
		operator_chain: None,
	}
}

pub fn internal(reason: impl Into<String>) -> Diagnostic {
	internal_with_context(reason, "unknown", 0, 0, "unknown", "unknown")
}

pub fn shutdown(component: impl Into<String>) -> Diagnostic {
	let component = component.into();

	Diagnostic {
		code: "SHUTDOWN".to_string(),
		rql: None,
		message: format!("{} is shutting down", component),
		column: None,
		fragment: Fragment::None,
		label: Some(format!("{} is no longer accepting requests", component)),
		help: Some(format!(
			"This operation failed because {} is shutting down.\n\
			 This is expected during database shutdown.",
			component
		)),
		notes: vec![
			"This is not an error - the system is shutting down gracefully".to_string(),
			"Operations submitted during shutdown will be rejected".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

#[macro_export]
macro_rules! internal {
    ($reason:expr) => {
        $crate::error::diagnostic::internal::internal_with_context(
            $reason,
            file!(),
            line!(),
            column!(),
            {
                fn f() {}
                fn type_name_of<T>(_: T) -> &'static str {
                    std::any::type_name::<T>()
                }
                let name = type_name_of(f);
                &name[..name.len() - 3]
            },
            module_path!()
        )
    };
    ($fmt:expr, $($arg:tt)*) => {
        $crate::error::diagnostic::internal::internal_with_context(
            format!($fmt, $($arg)*),
            file!(),
            line!(),
            column!(),
            {
                fn f() {}
                fn type_name_of<T>(_: T) -> &'static str {
                    std::any::type_name::<T>()
                }
                let name = type_name_of(f);
                &name[..name.len() - 3]
            },
            module_path!()
        )
    };
}

#[macro_export]
macro_rules! internal_error {
    ($reason:expr) => {
        reifydb_value::error::ValueError(Box::new($crate::internal!($reason)))
    };
    ($fmt:expr, $($arg:tt)*) => {
        reifydb_value::error::ValueError(Box::new($crate::internal!($fmt, $($arg)*)))
    };
}

#[macro_export]
macro_rules! internal_err {
    ($reason:expr) => {
        Err($crate::internal_error!($reason))
    };
    ($fmt:expr, $($arg:tt)*) => {
        Err($crate::internal_error!($fmt, $($arg)*))
    };
}

#[macro_export]
macro_rules! return_internal_error {
    ($reason:expr) => {
        return $crate::internal_err!($reason)
    };
    ($fmt:expr, $($arg:tt)*) => {
        return $crate::internal_err!($fmt, $($arg)*)
    };
}

#[cfg(test)]
pub mod tests;
