use std::{
    collections::{HashMap, HashSet},
    fs, io,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
};

use mesh::{
    transfer::{Digest, Sha256, next_part},
    undergrid::{
        CopyInfo, CopySource, NodeCopies, VolumeData, next_copy_response::Order, volume_data::Part,
    },
};
use prost::Message;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
    sync::mpsc,
};
use tokio_stream::{Stream, wrappers::ReceiverStream};
use tonic::Status;

/// Left free on the disk for the running apps
const MIN_FREE_BYTES: u64 = 1024 * 1024 * 1024;
const CHECK_FREE_EVERY: u64 = 16 * 1024 * 1024;
const MAX_PART_BYTES: usize = 4 * 1024 * 1024;

/// An app that is removed and deployed again gets a new creation time
pub type Key = (String, u64);

pub fn key(copy: &CopyInfo) -> Key {
    (copy.app_id.clone(), copy.created_ms)
}

/// What a node should do next to have as many copies as fit.
/// `nodes` are the copies on all online nodes, `live` the apps that are not removed
pub fn next_order(
    node: &str,
    nodes: &HashMap<String, NodeCopies>,
    live: &HashSet<Key>,
    pending: Option<&CopyInfo>,
) -> Option<Order> {
    let own = nodes.get(node)?;
    let all = || nodes.values().flat_map(|n| &n.copies);
    let holders = |k: &Key| all().filter(|c| key(c) == *k).count();
    let own_copy = |k: &Key| own.copies.iter().find(|c| key(c) == *k);
    let is_removed = |k: &Key| !live.contains(k);

    let wanted = match pending {
        Some(copy) => {
            // Clocks of nodes differ, but a new copy is always the newest
            let newest = all().filter(|c| key(c) == key(copy)).map(|c| c.taken_ms);
            let taken_ms = newest.max().map_or(0, |t| t + 1).max(copy.taken_ms);
            vec![CopyInfo {
                taken_ms,
                ..copy.clone()
            }]
        }
        None => {
            let mut newest: HashMap<Key, &CopyInfo> = HashMap::new();
            for copy in all() {
                let entry = newest.entry(key(copy)).or_insert(copy);
                if copy.taken_ms > entry.taken_ms {
                    *entry = copy;
                }
            }
            let mut wanted: Vec<CopyInfo> = newest
                .into_values()
                .filter(|c| own_copy(&key(c)).is_none_or(|o| o.taken_ms < c.taken_ms))
                .cloned()
                .collect();
            wanted.sort_by_cached_key(|c| {
                let k = key(c);
                (is_removed(&k), holders(&k), own_copy(&k).is_none(), k)
            });
            wanted
        }
    };

    let used: u64 = own.copies.iter().map(|c| c.bytes).sum();
    for copy in wanted {
        let k = key(&copy);
        let old = own_copy(&k);
        let limit = own.limit_bytes + old.map_or(0, |c| c.bytes);
        // A pending copy is on the disk already, others need room next to the old one
        let fits = |extra: u64| {
            used + copy.bytes <= limit + extra
                && (pending.is_some() || copy.bytes <= own.free_bytes + extra)
        };
        if fits(0) {
            if pending.is_some() {
                return Some(Order::Keep(copy));
            }
            let source = nodes.iter().find(|(_, n)| n.copies.contains(&copy))?;
            return Some(Order::Fetch(CopySource {
                copy: Some(copy),
                hostname: source.0.clone(),
                address: String::new(),
            }));
        }

        let holders_after = holders(&k) + old.is_none() as usize;
        let mut extra: Vec<(&CopyInfo, Key)> = own
            .copies
            .iter()
            .map(|c| (c, key(c)))
            .filter(|(c, other)| {
                let is_elsewhere = nodes.iter().any(|(id, n)| {
                    id != node
                        && (n.copies.iter()).any(|o| key(o) == *other && o.taken_ms >= c.taken_ms)
                });
                let is_fair = match (is_removed(other), is_removed(&k)) {
                    (true, false) => true,
                    (false, true) => false,
                    _ => holders(other) > holders_after,
                };
                *other != k && is_elsewhere && is_fair
            })
            .collect();
        extra.sort_by_cached_key(|(c, other)| {
            std::cmp::Reverse((is_removed(other), holders(other), c.bytes))
        });
        let extra_bytes: u64 = extra.iter().map(|(c, _)| c.bytes).sum();
        if fits(extra_bytes) {
            return Some(Order::Delete(extra.first()?.0.clone()));
        }
    }
    None
}

fn file_name(copy: &CopyInfo) -> String {
    format!("{}@{}@{}.copy", copy.app_id, copy.created_ms, copy.taken_ms)
}

pub fn path(dir: &Path, copy: &CopyInfo) -> PathBuf {
    dir.join(file_name(copy))
}

/// The complete copies in a folder
pub fn list(dir: &Path) -> Vec<CopyInfo> {
    fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().into_string().ok()?;
            let mut parts = name.strip_suffix(".copy")?.split('@');
            Some(CopyInfo {
                app_id: parts.next()?.to_string(),
                created_ms: parts.next()?.parse().ok()?,
                taken_ms: parts.next()?.parse().ok()?,
                bytes: e.metadata().ok()?.len(),
            })
        })
        .collect()
}

/// Use a finished file as the copy of its app and delete the older ones, unless there is a newer one
pub fn keep(dir: &Path, part: &Path, copy: &CopyInfo) -> io::Result<()> {
    let mut others = list(dir);
    others.retain(|c| key(c) == key(copy) && c.taken_ms != copy.taken_ms);
    if others.iter().any(|c| c.taken_ms > copy.taken_ms) {
        return fs::remove_file(part);
    }
    fs::rename(part, path(dir, copy))?;
    fs::File::open(dir)?.sync_all()?;
    for old in others {
        fs::remove_file(path(dir, &old))?;
    }
    Ok(())
}

/// Space on the disk that copies can use
pub fn usable_bytes(dir: &Path) -> u64 {
    free_bytes(dir).map_or(0, |free| free.saturating_sub(MIN_FREE_BYTES))
}

fn free_bytes(dir: &Path) -> Result<u64, String> {
    let stat = nix::sys::statvfs::statvfs(dir).map_err(|e| e.to_string())?;
    Ok(stat.fragment_size() as u64 * stat.blocks_available() as u64)
}

/// Save an app and its volumes to a file. Returns its size
pub async fn write(
    part: &Path,
    stream: &mut (impl Stream<Item = Result<VolumeData, Status>> + Unpin),
    limit: u64,
) -> Result<u64, String> {
    let dir = part.parent().ok_or("No folder")?;
    fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    // Contains the data of the app
    let file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(part)
        .map_err(|e| e.to_string())?;
    let mut file = BufWriter::new(tokio::fs::File::from_std(file));
    let mut hash = Sha256::new();
    let (mut bytes, mut checked) = (0, None);
    loop {
        let message = next_part(stream).await?;
        match &message {
            Part::Data(data) => hash.update(data),
            Part::Sha256(expected) => {
                if hash.finalize_reset().to_vec() != *expected {
                    return Err("The data changed on the way".to_string());
                }
            }
            _ => {}
        }
        let is_complete = matches!(message, Part::Complete(true));
        let data = VolumeData {
            part: Some(message),
        }
        .encode_to_vec();
        bytes += 4 + data.len() as u64;
        if bytes > limit {
            return Err(format!("It is larger than the {} bytes for copies", limit));
        }
        if checked.is_none_or(|at| bytes - at >= CHECK_FREE_EVERY) {
            if free_bytes(dir)? < MIN_FREE_BYTES {
                return Err("The disk is almost full".to_string());
            }
            checked = Some(bytes);
        }
        let result = async {
            file.write_u32(data.len() as u32).await?;
            file.write_all(&data).await
        };
        result.await.map_err(|e| e.to_string())?;
        if is_complete {
            file.flush().await.map_err(|e| e.to_string())?;
            file.get_ref().sync_all().await.map_err(|e| e.to_string())?;
            return Ok(bytes);
        }
    }
}

/// Read a file from `write`. It can be deleted meanwhile
pub async fn read(path: &Path) -> io::Result<ReceiverStream<Result<VolumeData, Status>>> {
    let mut file = BufReader::new(tokio::fs::File::open(path).await?);
    let (tx, rx) = mpsc::channel(4);
    tokio::spawn(async move {
        loop {
            let next = async {
                let len = file.read_u32().await? as usize;
                if len > MAX_PART_BYTES {
                    return Err(io::Error::other("The copy is damaged"));
                }
                let mut data = vec![0; len];
                file.read_exact(&mut data).await?;
                VolumeData::decode(&data[..]).map_err(io::Error::other)
            };
            let result = next.await;
            let is_last = match &result {
                Ok(message) => matches!(message.part, Some(Part::Complete(_))),
                Err(_) => true,
            };
            let message = result.map_err(|e| Status::data_loss(e.to_string()));
            if tx.send(message).await.is_err() || is_last {
                return;
            }
        }
    });
    Ok(ReceiverStream::new(rx))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn copy(app: &str, taken_ms: u64, bytes: u64) -> CopyInfo {
        CopyInfo {
            app_id: app.to_string(),
            created_ms: 1,
            taken_ms,
            bytes,
        }
    }

    fn cluster(nodes: &[(&str, u64, Vec<CopyInfo>)]) -> HashMap<String, NodeCopies> {
        let nodes = nodes.iter().map(|(id, limit_bytes, copies)| {
            let node = NodeCopies {
                copies: copies.clone(),
                limit_bytes: *limit_bytes,
                errors: HashMap::new(),
                free_bytes: 1000,
                older_data: vec![],
            };
            (id.to_string(), node)
        });
        nodes.collect()
    }

    fn live(apps: &[&str]) -> HashSet<Key> {
        apps.iter().map(|a| (a.to_string(), 1)).collect()
    }

    /// Follow all orders until nothing changes anymore
    fn settle(nodes: &mut HashMap<String, NodeCopies>, live: &HashSet<Key>) {
        let mut ids: Vec<String> = nodes.keys().cloned().collect();
        ids.sort();
        for _ in 0..100 {
            let mut is_done = true;
            for id in &ids {
                let Some(order) = next_order(id, nodes, live, None) else {
                    continue;
                };
                is_done = false;
                let copies = &mut nodes.get_mut(id).unwrap().copies;
                match order {
                    Order::Delete(old) => copies.retain(|c| *c != old),
                    Order::Fetch(source) => {
                        let new = source.copy.unwrap();
                        copies.retain(|c| key(c) != key(&new));
                        copies.push(new);
                    }
                    Order::Keep(_) => panic!("Nothing is pending"),
                }
            }
            if is_done {
                return;
            }
        }
        panic!("Copies are moved around forever");
    }

    fn count(nodes: &HashMap<String, NodeCopies>, app: &str) -> usize {
        let all = nodes.values().flat_map(|n| &n.copies);
        all.filter(|c| c.app_id == app).count()
    }

    #[test]
    fn every_node_with_room_gets_the_newest_copy() {
        let mut nodes = cluster(&[
            ("a", 100, vec![copy("x", 2, 40)]),
            ("b", 100, vec![copy("x", 1, 90)]),
            ("c", 10, vec![]),
        ]);
        settle(&mut nodes, &live(&["x"]));
        assert_eq!(nodes["b"].copies, [copy("x", 2, 40)]);
        assert!(nodes["c"].copies.is_empty());
    }

    #[test]
    fn full_nodes_share_their_space_fairly() {
        // Each node has room for one copy
        let mut nodes = cluster(&[
            ("a", 10, vec![copy("x", 1, 10)]),
            ("b", 10, vec![copy("x", 1, 10)]),
            ("c", 10, vec![copy("x", 1, 10)]),
            ("d", 10, vec![copy("y", 1, 10)]),
        ]);
        settle(&mut nodes, &live(&["x", "y"]));
        assert_eq!((count(&nodes, "x"), count(&nodes, "y")), (2, 2));
    }

    #[test]
    fn the_only_copy_is_never_deleted() {
        let mut nodes = cluster(&[
            ("a", 10, vec![copy("x", 1, 10)]),
            ("b", 10, vec![copy("removed", 1, 10)]),
        ]);
        settle(&mut nodes, &live(&["x"]));
        assert_eq!((count(&nodes, "x"), count(&nodes, "removed")), (1, 1));

        // An older copy elsewhere does not count
        let nodes = cluster(&[
            ("a", 10, vec![copy("x", 2, 10)]),
            ("b", 10, vec![copy("x", 1, 10)]),
        ]);
        let order = next_order("a", &nodes, &live(&["x", "y"]), Some(&copy("y", 3, 10)));
        assert_eq!(order, None);
    }

    #[test]
    fn copies_of_removed_apps_make_room_first() {
        let nodes = cluster(&[
            ("a", 20, vec![copy("x", 1, 10), copy("removed", 1, 10)]),
            ("b", 20, vec![copy("x", 1, 10), copy("removed", 1, 10)]),
        ]);
        let pending = copy("y", 1, 10);
        let order = next_order("a", &nodes, &live(&["x", "y"]), Some(&pending));
        assert_eq!(order, Some(Order::Delete(copy("removed", 1, 10))));
    }

    #[test]
    fn copies_that_do_not_fit_on_the_disk_are_skipped() {
        let mut nodes = cluster(&[
            ("a", 100, vec![copy("x", 1, 50), copy("y", 1, 10)]),
            ("b", 100, vec![]),
        ]);
        nodes.get_mut("b").unwrap().free_bytes = 20;
        settle(&mut nodes, &live(&["x", "y"]));
        assert_eq!(nodes["b"].copies, [copy("y", 1, 10)]);
    }

    #[test]
    fn a_new_copy_is_the_newest_even_if_the_clock_is_behind() {
        let nodes = cluster(&[
            ("a", 10, vec![copy("x", 100, 10)]),
            ("b", 10, vec![copy("x", 100, 10)]),
        ]);
        let order = next_order("a", &nodes, &live(&["x"]), Some(&copy("x", 50, 8)));
        assert_eq!(order, Some(Order::Keep(copy("x", 101, 8))));
    }

    #[tokio::test]
    async fn damaged_and_large_copies_are_refused() {
        let dir = std::env::temp_dir().join(format!("undergrid-copies-{}", std::process::id()));
        let messages = |hash: Vec<u8>| {
            let parts = [
                Part::Data(b"data".to_vec()),
                Part::Sha256(hash),
                Part::Complete(true),
            ];
            tokio_stream::iter(parts.map(|part| Ok(VolumeData { part: Some(part) })))
        };
        let part = dir.join("x.part");
        let hash = mesh::transfer::sha256(b"data");
        assert!(
            write(&part, &mut messages(vec![0; 32]), 1000)
                .await
                .is_err()
        );
        assert!(write(&part, &mut messages(hash.clone()), 10).await.is_err());

        let bytes = write(&part, &mut messages(hash.clone()), 1000)
            .await
            .unwrap();
        let (old, new) = (copy("x", 1, bytes), copy("x", 2, bytes));
        fs::write(path(&dir, &old), "old").unwrap();
        keep(&dir, &part, &new).unwrap();
        assert_eq!(list(&dir), std::slice::from_ref(&new));

        // A slow download must not replace a newer copy
        fs::write(&part, "old").unwrap();
        keep(&dir, &part, &old).unwrap();
        assert_eq!(list(&dir), std::slice::from_ref(&new));
        assert!(!part.exists());

        let mut stream = read(&path(&dir, &new)).await.unwrap();
        assert_eq!(write(&part, &mut stream, 1000).await, Ok(bytes));

        let file = fs::OpenOptions::new()
            .write(true)
            .open(path(&dir, &new))
            .unwrap();
        file.set_len(bytes - 1).unwrap();
        let mut stream = read(&path(&dir, &new)).await.unwrap();
        assert!(write(&part, &mut stream, 1000).await.is_err());
        fs::remove_dir_all(dir).unwrap();
    }
}
