use std::io;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Policy {
    Auto,
    Off,
    Required,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Placement {
    pub node: Option<usize>,
    pub cpu: Option<usize>,
}

pub struct Plan {
    pub workers: Vec<Placement>,
    pub localize: bool,
}

impl Plan {
    pub fn can_run_inline(&self) -> bool {
        #[cfg(target_os = "linux")]
        {
            self.workers.len() == 1 && linux::single_allowed_cpu()
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }
    pub fn discover(requested: Option<usize>, policy: Policy) -> io::Result<Self> {
        let parallel = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1);
        let portable = || Self {
            workers: vec![Placement::default(); requested.unwrap_or(parallel.min(32))],
            localize: false,
        };
        if policy == Policy::Off {
            return Ok(portable());
        }
        #[cfg(target_os = "linux")]
        match linux::discover() {
            Ok(groups) => {
                let count = groups.iter().map(|(_, cpus)| cpus.len()).sum::<usize>();
                let workers = requested.unwrap_or(parallel.min(count).min(32));
                return Self::from_groups(&groups, workers);
            }
            Err(e) if policy == Policy::Required => return Err(e),
            Err(_) => {}
        }
        if policy == Policy::Required {
            return Err(io::Error::other("NUMA topology is unavailable"));
        }
        Ok(portable())
    }

    #[cfg(any(target_os = "linux", test))]
    fn from_groups(groups: &[(usize, Vec<usize>)], workers: usize) -> io::Result<Self> {
        let mut placements = Vec::with_capacity(workers);
        let depth = groups.iter().map(|(_, cpus)| cpus.len()).max().unwrap_or(0);
        for slot in 0..depth {
            for (node, cpus) in groups {
                if let Some(&cpu) = cpus.get(slot) {
                    placements.push(Placement {
                        node: Some(*node),
                        cpu: Some(cpu),
                    });
                    if placements.len() == workers {
                        return Ok(Self {
                            workers: placements,
                            localize: groups.len() > 1,
                        });
                    }
                }
            }
        }
        Err(io::Error::other(
            "RIVET_NATIVE_WORKERS must fit the permitted CPUs; use off for unpinned workers",
        ))
    }
}

impl Placement {
    pub fn apply(self, policy: Policy) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        if let Some(cpu) = self.cpu
            && let Err(error) = linux::pin(cpu)
        {
            if policy == Policy::Required {
                return Err(error);
            }
            return Ok(Self::default());
        }
        let _ = policy;
        Ok(self)
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::{collections::BTreeSet, fs, io, path::Path};

    fn cpulist(text: &str) -> io::Result<BTreeSet<usize>> {
        let mut ids = BTreeSet::new();
        for part in text.trim().split(',').filter(|s| !s.is_empty()) {
            let (start, end) = part.split_once('-').unwrap_or((part, part));
            let start = start.parse::<usize>().map_err(io::Error::other)?;
            let end = end.parse::<usize>().map_err(io::Error::other)?;
            if start > end || end >= 1 << 20 {
                return Err(io::Error::other("invalid Linux CPU or node list"));
            }
            ids.extend(start..=end);
        }
        Ok(ids)
    }
    fn allowed(status: &str, prefix: &str) -> io::Result<BTreeSet<usize>> {
        cpulist(
            status
                .lines()
                .find_map(|line| line.strip_prefix(prefix))
                .ok_or_else(|| io::Error::other("missing Linux affinity mask"))?,
        )
    }
    pub(super) fn single_allowed_cpu() -> bool {
        fs::read_to_string("/proc/thread-self/status")
            .and_then(|status| allowed(&status, "Cpus_allowed_list:"))
            .is_ok_and(|cpus| cpus.len() == 1)
    }
    pub(super) fn discover() -> io::Result<Vec<(usize, Vec<usize>)>> {
        let status = fs::read_to_string("/proc/thread-self/status")?;
        let cpus = allowed(&status, "Cpus_allowed_list:")?;
        let memory = allowed(&status, "Mems_allowed_list:")?;
        let mut groups = Vec::new();
        for node in memory {
            let path = Path::new("/sys/devices/system/node")
                .join(format!("node{node}"))
                .join("cpulist");
            let available: Vec<_> = cpulist(&fs::read_to_string(path)?)?
                .intersection(&cpus)
                .copied()
                .collect();
            if !available.is_empty() {
                groups.push((node, available));
            }
        }
        if groups.is_empty() {
            return Err(io::Error::other(
                "no CPU and memory node are jointly permitted",
            ));
        }
        Ok(groups)
    }
    pub(super) fn pin(cpu: usize) -> io::Result<()> {
        let bits = usize::BITS as usize;
        let mut mask = vec![0usize; cpu / bits + 1];
        mask[cpu / bits] = 1usize << (cpu % bits);
        // Linux copies exactly the given number of bytes from this aligned mask.
        let result = unsafe {
            libc::sched_setaffinity(
                0,
                std::mem::size_of_val(mask.as_slice()),
                mask.as_ptr().cast(),
            )
        };
        if result != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        #[test]
        fn sparse_affinity_masks_and_overlaps() {
            assert_eq!(
                cpulist("0-2,2,7,10-11")
                    .unwrap()
                    .into_iter()
                    .collect::<Vec<_>>(),
                [0, 1, 2, 7, 10, 11]
            );
            assert!(cpulist("8-3").is_err());
            assert!(cpulist("0-999999999").is_err());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn balances_uneven_nodes_and_respects_sparse_cpu_ids() {
        let groups = [(2, vec![1, 8, 11]), (7, vec![4]), (11, vec![17, 18])];
        let plan = Plan::from_groups(&groups, 6).unwrap();
        let actual: Vec<_> = plan
            .workers
            .iter()
            .map(|p| (p.node.unwrap(), p.cpu.unwrap()))
            .collect();
        assert_eq!(
            actual,
            [(2, 1), (7, 4), (11, 17), (2, 8), (11, 18), (2, 11)]
        );
        assert!(plan.localize);
        assert!(!Plan::from_groups(&groups[..1], 2).unwrap().localize);
        assert!(Plan::from_groups(&groups, 7).is_err());
        assert!(Plan::from_groups(&groups, 0).is_err());
        assert!(Plan::from_groups(&[], 1).is_err());
    }
}
