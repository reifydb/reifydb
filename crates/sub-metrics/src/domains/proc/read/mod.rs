// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Default, Debug, PartialEq)]
pub(crate) struct ProcessIo {
	pub rchar: u64,
	pub wchar: u64,
	pub read_bytes: u64,
	pub write_bytes: u64,
	pub cancelled_write_bytes: u64,
	pub read_syscalls: u64,
	pub write_syscalls: u64,
}

#[derive(Default, Debug, PartialEq)]
pub struct ProcessStatus {
	pub rss_total: u64,
	pub rss_anon: u64,
	pub rss_file: u64,
	pub rss_shmem: u64,
	pub vm_size: u64,
	pub vm_data: u64,
	pub vm_swap: u64,
	pub vm_high_water_mark: u64,
	pub threads: u64,
	pub voluntary_context_switches: u64,
	pub involuntary_context_switches: u64,
}

#[derive(Default, Debug, PartialEq)]
pub(crate) struct SmapsRollup {
	pub pss: Option<u64>,
	pub private_dirty: Option<u64>,
	pub private_clean: Option<u64>,
}

#[derive(Default, Debug, PartialEq)]
pub(crate) struct ProcessStat {
	pub minor_faults: u64,
	pub major_faults: u64,
	pub user_ticks: u64,
	pub system_ticks: u64,
}

#[derive(Debug, PartialEq)]
pub(crate) struct CgroupIoDevice {
	pub device: String,
	pub read_bytes: u64,
	pub write_bytes: u64,
	pub read_ios: u64,
	pub write_ios: u64,
	pub discard_bytes: u64,
	pub discard_ios: u64,
}

#[derive(Default, Debug, PartialEq)]
pub(crate) struct CgroupMemory {
	pub current: u64,
	pub max: Option<u64>,
	pub anon: u64,
	pub file: u64,
	pub file_dirty: u64,
	pub file_writeback: u64,
	pub slab: u64,
	pub sock: u64,
	pub swap_current: u64,
	pub swap_max: Option<u64>,
	pub page_faults: u64,
	pub major_page_faults: u64,
}

#[derive(Default, Debug, PartialEq)]
pub(crate) struct CgroupCpu {
	pub usage_micros: u64,
	pub user_micros: u64,
	pub system_micros: u64,
	pub periods: Option<u64>,
	pub throttled_periods: Option<u64>,
	pub throttled_micros: Option<u64>,
}

#[derive(Default, Debug, PartialEq)]
pub(crate) struct PressureLine {
	pub stalled_micros: u64,
	pub avg10: f64,
	pub avg60: f64,
	pub avg300: f64,
}

#[derive(Default, Debug, PartialEq)]
pub(crate) struct Pressure {
	pub some: PressureLine,
	pub full: Option<PressureLine>,
}

pub(crate) fn parse_process_io(content: &str) -> ProcessIo {
	ProcessIo {
		rchar: keyed(content, "rchar:").unwrap_or(0),
		wchar: keyed(content, "wchar:").unwrap_or(0),
		read_bytes: keyed(content, "read_bytes:").unwrap_or(0),
		write_bytes: keyed(content, "write_bytes:").unwrap_or(0),
		cancelled_write_bytes: keyed(content, "cancelled_write_bytes:").unwrap_or(0),
		read_syscalls: keyed(content, "syscr:").unwrap_or(0),
		write_syscalls: keyed(content, "syscw:").unwrap_or(0),
	}
}

pub(crate) fn parse_process_status(content: &str) -> ProcessStatus {
	ProcessStatus {
		rss_total: keyed_kb(content, "VmRSS:").unwrap_or(0),
		rss_anon: keyed_kb(content, "RssAnon:").unwrap_or(0),
		rss_file: keyed_kb(content, "RssFile:").unwrap_or(0),
		rss_shmem: keyed_kb(content, "RssShmem:").unwrap_or(0),
		vm_size: keyed_kb(content, "VmSize:").unwrap_or(0),
		vm_data: keyed_kb(content, "VmData:").unwrap_or(0),
		vm_swap: keyed_kb(content, "VmSwap:").unwrap_or(0),
		vm_high_water_mark: keyed_kb(content, "VmHWM:").unwrap_or(0),
		threads: keyed(content, "Threads:").unwrap_or(0),
		voluntary_context_switches: keyed(content, "voluntary_ctxt_switches:").unwrap_or(0),
		involuntary_context_switches: keyed(content, "nonvoluntary_ctxt_switches:").unwrap_or(0),
	}
}

pub(crate) fn parse_smaps_rollup(content: &str) -> SmapsRollup {
	SmapsRollup {
		pss: keyed_kb(content, "Pss:"),
		private_dirty: keyed_kb(content, "Private_Dirty:"),
		private_clean: keyed_kb(content, "Private_Clean:"),
	}
}

pub(crate) fn parse_process_stat(content: &str) -> Option<ProcessStat> {
	let tail = content.rsplit_once(')').map(|(_, tail)| tail)?;
	let fields: Vec<&str> = tail.split_whitespace().collect();
	Some(ProcessStat {
		minor_faults: field(&fields, 7)?,
		major_faults: field(&fields, 9)?,
		user_ticks: field(&fields, 11)?,
		system_ticks: field(&fields, 12)?,
	})
}

pub(crate) fn parse_schedstat_run_queue_nanos(content: &str) -> Option<u64> {
	content.split_whitespace().nth(1)?.parse().ok()
}

pub(crate) fn parse_max_open_files(content: &str) -> Option<u64> {
	let rest = content.lines().find_map(|line| line.strip_prefix("Max open files"))?;
	rest.split_whitespace().next()?.parse().ok()
}

pub(crate) fn parse_cgroup_relative_path(content: &str) -> Option<&str> {
	content.lines().find_map(|line| line.strip_prefix("0::")).map(str::trim)
}

pub(crate) fn parse_cgroup_io(content: &str) -> Vec<CgroupIoDevice> {
	content.lines()
		.filter_map(|line| {
			let mut parts = line.split_whitespace();
			let device = parts.next()?;
			if !device.contains(':') {
				return None;
			}
			let mut entry = CgroupIoDevice {
				device: device.to_string(),
				read_bytes: 0,
				write_bytes: 0,
				read_ios: 0,
				write_ios: 0,
				discard_bytes: 0,
				discard_ios: 0,
			};
			for part in parts {
				let Some((key, value)) = part.split_once('=') else {
					continue;
				};
				let Ok(value) = value.parse::<u64>() else {
					continue;
				};
				match key {
					"rbytes" => entry.read_bytes = value,
					"wbytes" => entry.write_bytes = value,
					"rios" => entry.read_ios = value,
					"wios" => entry.write_ios = value,
					"dbytes" => entry.discard_bytes = value,
					"dios" => entry.discard_ios = value,
					_ => {}
				}
			}
			Some(entry)
		})
		.collect()
}

pub(crate) fn parse_cgroup_memory(
	stat: &str,
	current: &str,
	max: &str,
	swap_current: &str,
	swap_max: &str,
) -> CgroupMemory {
	CgroupMemory {
		current: parse_scalar(current).unwrap_or(0),
		max: parse_limit(max),
		anon: spaced(stat, "anon").unwrap_or(0),
		file: spaced(stat, "file").unwrap_or(0),
		file_dirty: spaced(stat, "file_dirty").unwrap_or(0),
		file_writeback: spaced(stat, "file_writeback").unwrap_or(0),
		slab: spaced(stat, "slab").unwrap_or(0),
		sock: spaced(stat, "sock").unwrap_or(0),
		swap_current: parse_scalar(swap_current).unwrap_or(0),
		swap_max: parse_limit(swap_max),
		page_faults: spaced(stat, "pgfault").unwrap_or(0),
		major_page_faults: spaced(stat, "pgmajfault").unwrap_or(0),
	}
}

pub(crate) fn parse_cgroup_cpu(content: &str) -> CgroupCpu {
	CgroupCpu {
		usage_micros: spaced(content, "usage_usec").unwrap_or(0),
		user_micros: spaced(content, "user_usec").unwrap_or(0),
		system_micros: spaced(content, "system_usec").unwrap_or(0),
		periods: spaced(content, "nr_periods"),
		throttled_periods: spaced(content, "nr_throttled"),
		throttled_micros: spaced(content, "throttled_usec"),
	}
}

pub(crate) fn parse_pressure(content: &str) -> Option<Pressure> {
	let some = content.lines().find_map(|line| pressure_line(line, "some"))?;
	Some(Pressure {
		some,
		full: content.lines().find_map(|line| pressure_line(line, "full")),
	})
}

fn pressure_line(line: &str, prefix: &str) -> Option<PressureLine> {
	let rest = line.strip_prefix(prefix)?;
	if !rest.starts_with(' ') {
		return None;
	}
	let mut out = PressureLine::default();
	for part in rest.split_whitespace() {
		let Some((key, value)) = part.split_once('=') else {
			continue;
		};
		match key {
			"total" => out.stalled_micros = value.parse().unwrap_or(0),
			"avg10" => out.avg10 = value.parse().unwrap_or(0.0),
			"avg60" => out.avg60 = value.parse().unwrap_or(0.0),
			"avg300" => out.avg300 = value.parse().unwrap_or(0.0),
			_ => {}
		}
	}
	Some(out)
}

fn parse_scalar(content: &str) -> Option<u64> {
	content.trim().parse().ok()
}

fn parse_limit(content: &str) -> Option<u64> {
	let trimmed = content.trim();
	if trimmed == "max" {
		return None;
	}
	trimmed.parse().ok()
}

fn field(fields: &[&str], index: usize) -> Option<u64> {
	fields.get(index)?.parse().ok()
}

fn keyed(content: &str, key: &str) -> Option<u64> {
	content.lines().find_map(|line| {
		let rest = line.strip_prefix(key)?;
		rest.split_whitespace().next()?.parse().ok()
	})
}

fn keyed_kb(content: &str, key: &str) -> Option<u64> {
	keyed(content, key).map(|kb| kb * 1024)
}

fn spaced(content: &str, key: &str) -> Option<u64> {
	content.lines().find_map(|line| {
		let mut parts = line.split_whitespace();
		if parts.next()? != key {
			return None;
		}
		parts.next()?.parse().ok()
	})
}

#[cfg(test)]
mod tests;
