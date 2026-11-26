//! Parsing `nvidia-smi` CSV output.
//!
//! The coordinator runs these queries with `--format=csv,noheader,nounits`:
//!
//! - `--query-gpu=index,uuid,name,compute_cap,memory.total,memory.used,utilization.gpu,power.draw`
//! - `--query-compute-apps=gpu_uuid,pid,used_memory,process_name`

use crate::model::{Gpu, GpuProc};

/// The `--query-gpu` field list that [`parse_gpus`] expects.
pub const GPU_FIELDS: &str =
    "index,uuid,name,compute_cap,memory.total,memory.used,utilization.gpu,power.draw";

/// The `--query-compute-apps` field list that [`parse_apps`] expects.
pub const APP_FIELDS: &str = "gpu_uuid,pid,used_memory,process_name";

/// A line of `nvidia-smi` output that does not have the expected shape.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unexpected nvidia-smi line {line:?}: {reason}")]
pub struct ParseSmiError {
    line: String,
    reason: &'static str,
}

impl ParseSmiError {
    fn new(line: &str, reason: &'static str) -> Self {
        Self {
            line: line.to_owned(),
            reason,
        }
    }
}

/// Parses `--query-gpu` output with the fields in [`GPU_FIELDS`].
///
/// # Errors
///
/// Returns an error for a line with the wrong field count or a malformed number,
/// such as the text `nvidia-smi` prints when the driver is not loaded.
pub fn parse_gpus(csv: &str) -> Result<Vec<Gpu>, ParseSmiError> {
    lines(csv)
        .map(|line| {
            let f: Vec<&str> = line.split(',').map(str::trim).collect();
            let [index, uuid, name, cap, total, used, util, power] = f[..] else {
                return Err(ParseSmiError::new(line, "expected 8 fields"));
            };
            Ok(Gpu {
                index: number(line, index)?,
                uuid: uuid.to_owned(),
                name: name.to_owned(),
                cap: cap_name(cap).ok_or_else(|| ParseSmiError::new(line, "bad compute_cap"))?,
                mem_total_mib: number(line, total)?,
                mem_used_mib: optional(line, used)?.unwrap_or(0),
                util_pct: optional(line, util)?,
                power_w: optional(line, power)?,
                procs: Vec::new(),
            })
        })
        .collect()
}

/// Parses `--query-compute-apps` output with the fields in [`APP_FIELDS`].
///
/// Returns each process with the UUID of its GPU.
///
/// # Errors
///
/// Returns an error for a line with too few fields or a malformed pid.
pub fn parse_apps(csv: &str) -> Result<Vec<(String, GpuProc)>, ParseSmiError> {
    lines(csv)
        .map(|line| {
            // The process name comes last because it may contain commas.
            let f: Vec<&str> = line.splitn(4, ',').map(str::trim).collect();
            let [uuid, pid, mem, name] = f[..] else {
                return Err(ParseSmiError::new(line, "expected 4 fields"));
            };
            Ok((
                uuid.to_owned(),
                GpuProc {
                    pid: number(line, pid)?,
                    name: name.to_owned(),
                    mem_mib: optional(line, mem)?,
                },
            ))
        })
        .collect()
}

/// Converts a `compute_cap` value such as `12.0` into a target name such as `sm_120`.
#[must_use]
pub fn cap_name(cap: &str) -> Option<String> {
    let (major, minor) = cap.split_once('.')?;
    let all_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    (all_digits(major) && all_digits(minor)).then(|| format!("sm_{major}{minor}"))
}

fn lines(csv: &str) -> impl Iterator<Item = &str> {
    csv.lines().map(str::trim).filter(|l| !l.is_empty())
}

fn number<T: std::str::FromStr>(line: &str, field: &str) -> Result<T, ParseSmiError> {
    field
        .parse()
        .map_err(|_| ParseSmiError::new(line, "malformed number"))
}

/// Parses a field that `nvidia-smi` may report as `[N/A]` or `[Not Supported]`.
fn optional<T: std::str::FromStr>(line: &str, field: &str) -> Result<Option<T>, ParseSmiError> {
    if field.starts_with('[') || field == "N/A" {
        Ok(None)
    } else {
        number(line, field).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_gpu_rows() {
        let csv = "0, GPU-aaaa, NVIDIA GeForce RTX 5090, 12.0, 32607, 31012, 98, 451.20\n\
                   1, GPU-bbbb, NVIDIA RTX PRO 6000 Blackwell Workstation Edition, 12.0, 97887, 0, 0, [N/A]\n";
        let gpus = parse_gpus(csv).expect("valid csv");
        assert_eq!(gpus.len(), 2);
        assert_eq!(gpus[0].index, 0);
        assert_eq!(gpus[0].uuid, "GPU-aaaa");
        assert_eq!(gpus[0].name, "NVIDIA GeForce RTX 5090");
        assert_eq!(gpus[0].cap, "sm_120");
        assert_eq!(gpus[0].mem_total_mib, 32607);
        assert_eq!(gpus[0].mem_used_mib, 31012);
        assert_eq!(gpus[0].util_pct, Some(98));
        assert_eq!(gpus[0].power_w, Some(451.2));
        assert_eq!(gpus[1].power_w, None);
        assert_eq!(gpus[1].mem_total_mib, 97887);
    }

    #[test]
    fn empty_output_means_no_gpus() {
        assert_eq!(parse_gpus("\n").expect("empty is valid"), Vec::new());
        assert_eq!(parse_apps("").expect("empty is valid"), Vec::new());
    }

    #[test]
    fn rejects_driver_errors() {
        let out = "NVIDIA-SMI has failed because it couldn't communicate with the NVIDIA driver.";
        assert!(parse_gpus(out).is_err());
    }

    #[test]
    fn parses_apps_with_commas_in_names() {
        let csv = "GPU-aaaa, 4242, 30120, /usr/bin/python3\n\
                   GPU-aaaa, 77, [N/A], ./serve --a=1,2\n";
        let apps = parse_apps(csv).expect("valid csv");
        assert_eq!(apps.len(), 2);
        assert_eq!(apps[0].0, "GPU-aaaa");
        assert_eq!(
            apps[0].1,
            GpuProc {
                pid: 4242,
                name: "/usr/bin/python3".into(),
                mem_mib: Some(30120)
            }
        );
        assert_eq!(apps[1].1.name, "./serve --a=1,2");
        assert_eq!(apps[1].1.mem_mib, None);
    }

    #[test]
    fn converts_compute_capabilities() {
        assert_eq!(cap_name("12.0").as_deref(), Some("sm_120"));
        assert_eq!(cap_name("8.9").as_deref(), Some("sm_89"));
        assert_eq!(cap_name("[N/A]"), None);
        assert_eq!(cap_name("12"), None);
    }
}
