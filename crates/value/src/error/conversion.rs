// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	array::TryFromSliceError,
	error, fmt,
	fmt::{Display, Formatter},
	num,
	ops::{Deref, DerefMut},
	string,
};

use serde::{de, ser};

use crate::error::{Diagnostic, IntoDiagnostic, TypeError, ValueError, render::DefaultRenderer};

impl Deref for ValueError {
	type Target = Diagnostic;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl DerefMut for ValueError {
	fn deref_mut(&mut self) -> &mut Self::Target {
		&mut self.0
	}
}

impl Display for ValueError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		let out = DefaultRenderer::render_string(&self.0);
		f.write_str(out.as_str())
	}
}

impl ValueError {
	pub fn diagnostic(self) -> Diagnostic {
		*self.0
	}
}

impl error::Error for ValueError {}

impl de::Error for ValueError {
	fn custom<T: Display>(msg: T) -> Self {
		TypeError::SerdeDeserialize {
			message: msg.to_string(),
		}
		.into()
	}
}

impl ser::Error for ValueError {
	fn custom<T: Display>(msg: T) -> Self {
		TypeError::SerdeSerialize {
			message: msg.to_string(),
		}
		.into()
	}
}

impl From<num::TryFromIntError> for ValueError {
	fn from(err: num::TryFromIntError) -> Self {
		TypeError::IntegerConversion {
			message: err.to_string(),
		}
		.into()
	}
}

impl From<TryFromSliceError> for ValueError {
	fn from(err: TryFromSliceError) -> Self {
		TypeError::ArrayConversion {
			message: err.to_string(),
		}
		.into()
	}
}

impl From<string::FromUtf8Error> for ValueError {
	fn from(err: string::FromUtf8Error) -> Self {
		TypeError::Utf8Conversion {
			message: err.to_string(),
		}
		.into()
	}
}

impl From<TypeError> for ValueError {
	fn from(err: TypeError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

impl From<Box<TypeError>> for ValueError {
	fn from(err: Box<TypeError>) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

impl From<num::TryFromIntError> for TypeError {
	fn from(err: num::TryFromIntError) -> Self {
		TypeError::IntegerConversion {
			message: err.to_string(),
		}
	}
}

impl From<TryFromSliceError> for TypeError {
	fn from(err: TryFromSliceError) -> Self {
		TypeError::ArrayConversion {
			message: err.to_string(),
		}
	}
}

impl From<string::FromUtf8Error> for TypeError {
	fn from(err: string::FromUtf8Error) -> Self {
		TypeError::Utf8Conversion {
			message: err.to_string(),
		}
	}
}

impl de::Error for TypeError {
	fn custom<T: Display>(msg: T) -> Self {
		TypeError::SerdeDeserialize {
			message: msg.to_string(),
		}
	}
}

impl ser::Error for TypeError {
	fn custom<T: Display>(msg: T) -> Self {
		TypeError::SerdeSerialize {
			message: msg.to_string(),
		}
	}
}
