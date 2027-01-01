use std::time::Duration;

pub const OFFLINE_TIMEOUT_MS: u64 = 10000; // 10 seconds
pub const QUORUM_TIMEOUT_MS: u64 = 3000; // 3 seconds
pub const DISK_TIMEOUT: Duration = Duration::from_secs(30);
/// Time to find the cluster after a restart, since an app may have moved
pub const SYNC_TIMEOUT_SECS: u64 = 60;
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024; // 64 MiB
