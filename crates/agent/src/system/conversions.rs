use mesh::undergrid::ResourceSnapshot;

use crate::system::{CpuInfo, DiskInfo, MemoryInfo, SystemSnapshot};

impl From<&SystemSnapshot> for ResourceSnapshot {
    fn from(s: &SystemSnapshot) -> Self {
        ResourceSnapshot {
            cpu_cores: s.cpu.cpu_cores as u64,
            cpu_usage_pct: s.cpu.cpu_usage_pct,
            memory_total_bytes: s.memory.memory_total_bytes,
            memory_available_bytes: s.memory.memory_available_bytes,
            disk_total_bytes: s.disk.disk_total_bytes,
            disk_available_bytes: s.disk.disk_available_bytes,
            gpu: s.gpu,
        }
    }
}

impl From<ResourceSnapshot> for SystemSnapshot {
    fn from(r: ResourceSnapshot) -> Self {
        SystemSnapshot {
            cpu: CpuInfo {
                cpu_cores: r.cpu_cores as usize,
                cpu_usage_pct: r.cpu_usage_pct,
            },
            memory: MemoryInfo {
                memory_total_bytes: r.memory_total_bytes,
                memory_available_bytes: r.memory_available_bytes,
            },
            disk: DiskInfo {
                disk_total_bytes: r.disk_total_bytes,
                disk_available_bytes: r.disk_available_bytes,
            },
            gpu: r.gpu,
            hostname: String::new(),
        }
    }
}
