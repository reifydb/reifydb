// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod load_connections;
pub mod requests;
pub mod seed_rows;

use clap::{Parser, ValueEnum};
use load_connections::LoadConnections;
use reifydb_testing::scenario::{
	profile::{Scale, StopCondition},
	scenario::Scenario,
};
use reifydb_value::value::duration::Duration;
use requests::Requests;
use seed_rows::SeedRows;

#[derive(Parser)]
#[command(name = "reifydb-load-test")]
#[command(about = "ReifyDB load testing tool - similar to redis-benchmark", long_about = None)]
#[command(version)]
pub struct Config {
	#[arg(value_enum)]
	pub protocol: Protocol,

	#[arg(short = 'H', long, env = "REIFYDB_HOST", default_value = "127.0.0.1")]
	pub host: String,

	#[arg(short = 'p', long, env = "REIFYDB_PORT")]
	pub port: Option<u16>,

	#[arg(long, env = "REIFYDB_ADMIN_PORT")]
	pub admin_port: Option<u16>,

	#[arg(short = 't', long, env = "REIFYDB_TOKEN")]
	pub token: Option<String>,

	#[arg(short = 's', long, default_value = "read")]
	pub scenario: String,

	#[arg(short = 'P', long)]
	pub profile: Option<String>,

	#[arg(short = 'Q', long)]
	pub query: Option<String>,

	#[arg(long)]
	pub list: bool,

	#[arg(short = 'c', long)]
	pub connections: Option<usize>,

	#[arg(short = 'n', long)]
	pub requests: Option<u64>,

	#[arg(long, value_parser = parse_duration)]
	pub duration: Option<Duration>,

	#[arg(long)]
	pub table_size: Option<u64>,

	#[arg(long, default_value = "1000")]
	pub warmup: u64,

	#[arg(short = 'q', long)]
	pub quiet: bool,

	#[arg(long)]
	pub seed: Option<u64>,
}

#[derive(Debug)]
pub struct Resolved {
	pub connections: usize,
	pub stop: StopCondition,
	pub scale: u64,
	pub profile: Option<String>,
}

impl Config {
	pub fn effective_port(&self) -> u16 {
		self.port.unwrap_or(match self.protocol {
			Protocol::Http => 8090,
			Protocol::Ws => 8091,
		})
	}

	pub fn effective_admin_port(&self) -> u16 {
		self.admin_port.unwrap_or(match self.protocol {
			Protocol::Http => 9090,
			Protocol::Ws => 9091,
		})
	}

	fn scheme(&self) -> &'static str {
		match self.protocol {
			Protocol::Http => "http",
			Protocol::Ws => "ws",
		}
	}

	pub fn url(&self) -> String {
		format!("{}://{}:{}", self.scheme(), self.host, self.effective_port())
	}

	pub fn admin_url(&self) -> String {
		format!("{}://{}:{}", self.scheme(), self.host, self.effective_admin_port())
	}

	pub fn resolve(&self, scenario: &Scenario) -> Result<Resolved, String> {
		let profile = match &self.profile {
			Some(name) => Some(scenario.profile(name).ok_or_else(|| {
				format!(
					"scenario '{}' has no profile '{}'; available: {}",
					scenario.name,
					name,
					scenario.profiles
						.iter()
						.map(|p| p.name.as_str())
						.collect::<Vec<_>>()
						.join(", ")
				)
			})?),
			None => None,
		};

		let connections = self
			.connections
			.or_else(|| profile.map(|p| p.threads))
			.unwrap_or(LoadConnections::DEFAULT.connections());

		if connections == 0 {
			return Err("connections must be greater than zero".to_string());
		}

		let stop = if let Some(duration) = self.duration {
			StopCondition::Duration(duration)
		} else if let Some(requests) = self.requests {
			StopCondition::Iterations(requests)
		} else if let Some(profile) = profile {
			profile.stop
		} else {
			StopCondition::Iterations(Requests::DEFAULT.requests())
		};

		let scale = if scenario.dataset.is_manual() {
			0
		} else {
			self.table_size
				.or_else(|| match profile.map(|p| p.scale) {
					Some(Scale::Rows(rows)) => Some(rows),
					_ => None,
				})
				.unwrap_or(SeedRows::DEFAULT.rows())
		};

		Ok(Resolved {
			connections,
			stop,
			scale,
			profile: profile.map(|p| p.name.clone()),
		})
	}
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Protocol {
	Http,
	Ws,
}

fn parse_duration(s: &str) -> Result<Duration, String> {
	let s = s.trim();
	if s.is_empty() {
		return Err("duration cannot be empty".to_string());
	}

	let (num_str, unit) = if let Some(n) = s.strip_suffix("ms") {
		(n, "ms")
	} else if let Some(n) = s.strip_suffix('s') {
		(n, "s")
	} else if let Some(n) = s.strip_suffix('m') {
		(n, "m")
	} else if let Some(n) = s.strip_suffix('h') {
		(n, "h")
	} else {
		(s, "s")
	};

	let num: u64 = num_str.parse().map_err(|_| format!("invalid duration number: {}", num_str))?;

	let duration = match unit {
		"ms" => Duration::from_milliseconds(num as i64).unwrap(),
		"s" => Duration::from_seconds(num as i64).unwrap(),
		"m" => Duration::from_seconds((num * 60) as i64).unwrap(),
		"h" => Duration::from_seconds((num * 3600) as i64).unwrap(),
		_ => return Err(format!("unknown duration unit: {}", unit)),
	};

	Ok(duration)
}

#[cfg(test)]
mod tests;
