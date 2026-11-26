//! Requirement matching, queue ranking and GPU assignment.
//!
//! These functions are pure: the coordinator passes in the queue and a
//! snapshot of the fleet, and gets back the order or the assignments.

use std::cmp::Ordering;
use std::collections::HashSet;

use crate::config::HostConfig;
use crate::model::{Gpu, ItemId, Requirements};

/// Waiting this long halves an item's effective width.
///
/// Larger values let narrow items keep their lead longer; smaller values move
/// the queue closer to first come, first served.
pub const AGING_SECS: f64 = 600.0;

/// Returns true if `gpu` on `host` meets `req`.
#[must_use]
pub fn fits(req: &Requirements, host: &HostConfig, gpu: &Gpu) -> bool {
    let cap_ok = req.caps.is_empty() || req.caps.iter().any(|c| c.eq_ignore_ascii_case(&gpu.cap));
    let mem_ok = req.min_mem_mib.is_none_or(|m| gpu.mem_total_mib >= m);
    let host_ok = req.hosts.is_empty() || req.hosts.iter().any(|s| host.matches(s));
    cap_ok && mem_ok && host_ok
}

/// What [`rank`] needs to know about a queued item.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rankable {
    /// Manual priority; higher runs first.
    pub priority: i64,
    /// How many GPUs in the fleet the item fits.
    pub eligible: usize,
    /// Seconds since submission.
    pub waited_secs: u64,
}

impl Rankable {
    /// Eligible GPU count shrunk by waiting time, so every item reaches the front.
    fn effective_width(self) -> f64 {
        #[expect(clippy::cast_precision_loss, reason = "counts and waits are small")]
        let (eligible, waited) = (self.eligible as f64, self.waited_secs as f64);
        eligible / (1.0 + waited / AGING_SECS)
    }
}

/// Returns the indices of `items`, best first.
///
/// Items sort by manual priority, then by effective width (eligible GPUs
/// divided by `1 + waited / AGING_SECS`, smaller first), then by waiting time.
/// A job that fits one card beats a fresh job that fits four, and a job that
/// fits four overtakes it after waiting `3 * AGING_SECS`.
#[must_use]
pub fn rank(items: &[Rankable]) -> Vec<usize> {
    let mut order: Vec<usize> = (0..items.len()).collect();
    order.sort_by(|&a, &b| {
        let (x, y) = (items[a], items[b]);
        y.priority
            .cmp(&x.priority)
            .then_with(|| {
                x.effective_width()
                    .partial_cmp(&y.effective_width())
                    .unwrap_or(Ordering::Equal)
            })
            .then_with(|| y.waited_secs.cmp(&x.waited_secs))
            .then_with(|| a.cmp(&b))
    });
    order
}

/// A GPU in the fleet, as dispatch sees it.
#[derive(Clone, Copy, Debug)]
pub struct FleetGpu<'a> {
    pub host: &'a HostConfig,
    pub gpu: &'a Gpu,
    /// The host lock is free, the coordinator has nothing on the host and no
    /// process runs on the GPU.
    pub free: bool,
}

/// A queued item, as dispatch sees it.
#[derive(Clone, Debug)]
pub struct Queued<'a> {
    pub id: ItemId,
    pub req: &'a Requirements,
    pub priority: i64,
    pub submitted_at: i64,
}

/// A decision to start an item on a GPU.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Assignment {
    pub id: ItemId,
    pub host: String,
    pub gpu_index: u32,
    pub gpu_uuid: String,
}

/// Counts the GPUs in `fleet` that meet `req`.
#[must_use]
pub fn eligible(req: &Requirements, fleet: &[FleetGpu<'_>]) -> usize {
    fleet.iter().filter(|g| fits(req, g.host, g.gpu)).count()
}

/// Orders `queue` best first, returning each item with its eligible GPU count.
#[must_use]
pub fn ordered<'q, 'a>(
    queue: &'q [Queued<'a>],
    fleet: &[FleetGpu<'_>],
    now: i64,
) -> Vec<(&'q Queued<'a>, usize)> {
    let widths: Vec<usize> = queue.iter().map(|q| eligible(q.req, fleet)).collect();
    let rankables: Vec<Rankable> = queue
        .iter()
        .zip(&widths)
        .map(|(q, &eligible)| Rankable {
            priority: q.priority,
            eligible,
            waited_secs: u64::try_from(now - q.submitted_at).unwrap_or(0),
        })
        .collect();
    rank(&rankables)
        .into_iter()
        .map(|i| (&queue[i], widths[i]))
        .collect()
}

/// Gives free GPUs to queued items, best item first.
///
/// Each item takes the first free GPU it fits. A host takes at most one item
/// per call, because the host lock admits one holder at a time.
#[must_use]
pub fn plan(queue: &[Queued<'_>], fleet: &[FleetGpu<'_>], now: i64) -> Vec<Assignment> {
    let mut taken: HashSet<&str> = HashSet::new();
    let mut out = Vec::new();
    for (item, _) in ordered(queue, fleet, now) {
        let choice = fleet.iter().find(|g| {
            g.free && !taken.contains(g.host.name.as_str()) && fits(item.req, g.host, g.gpu)
        });
        if let Some(g) = choice {
            taken.insert(&g.host.name);
            out.push(Assignment {
                id: item.id,
                host: g.host.name.clone(),
                gpu_index: g.gpu.index,
                gpu_uuid: g.gpu.uuid.clone(),
            });
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::LockConfig;

    fn host(name: &str, tags: &[&str]) -> HostConfig {
        HostConfig {
            name: name.into(),
            alias: None,
            workdir: "~/q".into(),
            tags: tags.iter().map(|t| (*t).to_owned()).collect(),
            ignore_procs: Vec::new(),
            lock: LockConfig {
                file: "/tmp/lock".into(),
                wrapper: None,
            },
        }
    }

    fn gpu(index: u32, cap: &str, mem_gib: u64) -> Gpu {
        Gpu {
            index,
            uuid: format!("GPU-{cap}-{index}-{mem_gib}"),
            name: "test".into(),
            cap: cap.into(),
            mem_total_mib: mem_gib * 1024,
            mem_used_mib: 0,
            util_pct: None,
            power_w: None,
            procs: Vec::new(),
        }
    }

    fn rq(priority: i64, eligible: usize, waited_secs: u64) -> Rankable {
        Rankable {
            priority,
            eligible,
            waited_secs,
        }
    }

    #[test]
    fn matching_checks_each_requirement() {
        let h = host("orchid", &["home"]);
        let g = gpu(0, "sm_120", 32);
        assert!(fits(&Requirements::default(), &h, &g));
        let caps = |c: &[&str]| Requirements {
            caps: c.iter().map(|s| (*s).to_owned()).collect(),
            ..Requirements::default()
        };
        assert!(fits(&caps(&["sm_90", "SM_120"]), &h, &g));
        assert!(!fits(&caps(&["sm_89"]), &h, &g));
        let mem = |gib: u64| Requirements {
            min_mem_mib: Some(gib * 1024),
            ..Requirements::default()
        };
        assert!(fits(&mem(32), &h, &g));
        assert!(!fits(&mem(33), &h, &g));
        let hosts = |s: &[&str]| Requirements {
            hosts: s.iter().map(|s| (*s).to_owned()).collect(),
            ..Requirements::default()
        };
        assert!(fits(&hosts(&["orchid"]), &h, &g));
        assert!(fits(&hosts(&["juniper", "home"]), &h, &g));
        assert!(!fits(&hosts(&["juniper"]), &h, &g));
    }

    #[test]
    fn priority_comes_first() {
        let items = [rq(0, 1, 10_000), rq(5, 4, 0)];
        assert_eq!(rank(&items), [1, 0]);
    }

    #[test]
    fn narrow_items_beat_wide_ones() {
        let items = [rq(0, 4, 60), rq(0, 1, 0), rq(0, 2, 30)];
        assert_eq!(rank(&items), [1, 2, 0]);
    }

    #[test]
    fn waiting_overtakes_narrowness() {
        // Fits 4 GPUs, waited 3 aging periods: effective width 1. It ties with
        // a fresh single-GPU item and wins the tie on age.
        let aged = rq(0, 4, 1800);
        let fresh = rq(0, 1, 0);
        assert_eq!(rank(&[fresh, aged]), [1, 0]);
        // Not yet aged enough.
        assert_eq!(rank(&[fresh, rq(0, 4, 1000)]), [0, 1]);
    }

    #[test]
    fn equal_items_keep_submission_order() {
        let items = [rq(0, 2, 5), rq(0, 2, 5), rq(0, 2, 5)];
        assert_eq!(rank(&items), [0, 1, 2]);
    }

    #[test]
    fn every_item_reaches_the_front() {
        // Fresh narrow items keep arriving; a wide item still gets ahead of
        // the newest once it has waited long enough.
        for waited in [0, 600, 6000, 60_000] {
            let wide = rq(0, 64, waited + 64 * 600);
            let fresh = rq(0, 1, 0);
            assert_eq!(rank(&[fresh, wide])[0], 1, "waited {waited}");
        }
    }

    #[test]
    fn plan_gives_each_gpu_to_the_best_fitting_item() {
        let a = host("a", &[]);
        let b = host("b", &[]);
        let ga = gpu(0, "sm_120", 32);
        let gb = gpu(0, "sm_89", 24);
        let fleet = [
            FleetGpu {
                host: &a,
                gpu: &ga,
                free: true,
            },
            FleetGpu {
                host: &b,
                gpu: &gb,
                free: true,
            },
        ];
        let any = Requirements::default();
        let only_120 = Requirements {
            caps: vec!["sm_120".into()],
            ..Requirements::default()
        };
        // The wide job was submitted first, but the narrow one only fits host a.
        let queue = [
            Queued {
                id: 1,
                req: &any,
                priority: 0,
                submitted_at: 100,
            },
            Queued {
                id: 2,
                req: &only_120,
                priority: 0,
                submitted_at: 101,
            },
            Queued {
                id: 3,
                req: &any,
                priority: 0,
                submitted_at: 102,
            },
        ];
        let got = plan(&queue, &fleet, 110);
        let ids: Vec<(ItemId, &str)> = got.iter().map(|a| (a.id, a.host.as_str())).collect();
        assert_eq!(ids, [(2, "a"), (1, "b")]);
    }

    #[test]
    fn plan_skips_busy_gpus_and_backfills() {
        let a = host("a", &[]);
        let b = host("b", &[]);
        let ga = gpu(0, "sm_120", 32);
        let gb = gpu(0, "sm_89", 24);
        let fleet = [
            FleetGpu {
                host: &a,
                gpu: &ga,
                free: false,
            },
            FleetGpu {
                host: &b,
                gpu: &gb,
                free: true,
            },
        ];
        let only_120 = Requirements {
            caps: vec!["sm_120".into()],
            ..Requirements::default()
        };
        let any = Requirements::default();
        let queue = [
            Queued {
                id: 1,
                req: &only_120,
                priority: 9,
                submitted_at: 0,
            },
            Queued {
                id: 2,
                req: &any,
                priority: 0,
                submitted_at: 0,
            },
        ];
        let got = plan(&queue, &fleet, 10);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].id, 2);
        assert_eq!(got[0].host, "b");
    }

    #[test]
    fn plan_uses_one_slot_per_host() {
        let a = host("a", &[]);
        let g0 = gpu(0, "sm_120", 32);
        let g1 = gpu(1, "sm_120", 32);
        let fleet = [
            FleetGpu {
                host: &a,
                gpu: &g0,
                free: true,
            },
            FleetGpu {
                host: &a,
                gpu: &g1,
                free: true,
            },
        ];
        let any = Requirements::default();
        let queue = [
            Queued {
                id: 1,
                req: &any,
                priority: 0,
                submitted_at: 0,
            },
            Queued {
                id: 2,
                req: &any,
                priority: 0,
                submitted_at: 0,
            },
        ];
        assert_eq!(plan(&queue, &fleet, 0).len(), 1);
    }
}
