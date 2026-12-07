//! Maglev consistent hashing (`SolidCache::MaglevHash`).
//!
//! Direct port of `lib/solid_cache/maglev_hash.rb` (see
//! <https://static.googleusercontent.com/media/research.google.com/en//pubs/archive/44824.pdf>).

use md5::{Digest, Md5};
use nails::cache::CacheError;
use nails::error::{Error, Result};

/// Must be prime (`SolidCache::MaglevHash::TABLE_SIZE`).
pub const TABLE_SIZE: usize = 2053;

/// Consistent hash ring mapping cache keys to sorted unique node names.
#[derive(Clone, Debug)]
pub struct MaglevHash {
    nodes: Vec<String>,
    lookup: Vec<usize>,
}

impl MaglevHash {
    pub fn new(nodes: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        let mut unique: Vec<String> = nodes.into_iter().map(Into::into).collect();
        if unique.is_empty() {
            return Err(Error::Cache(CacheError::InvalidArgument("No nodes specified".into())));
        }
        if unique.len() > TABLE_SIZE {
            return Err(Error::Cache(CacheError::InvalidArgument(format!("Maximum node count is {TABLE_SIZE}"))));
        }
        unique.sort();
        unique.dedup();
        let lookup = build_lookup(&unique);
        Ok(Self { nodes: unique, lookup })
    }

    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }

    /// Returns the node assigned to `key`.
    pub fn node(&self, key: &[u8]) -> &str {
        let slot = (crc32(key) as usize) % TABLE_SIZE;
        &self.nodes[self.lookup[slot]]
    }

    /// Convenience wrapper for string keys.
    pub fn node_str(&self, key: &str) -> &str {
        self.node(key.as_bytes())
    }
}

fn build_lookup(nodes: &[String]) -> Vec<usize> {
    let mut lookup: Vec<Option<usize>> = vec![None; TABLE_SIZE];
    let mut node_preferences: Vec<Preferences> = nodes.iter().map(|n| build_preferences(n)).collect();
    let node_count = nodes.len();

    for i in 0..TABLE_SIZE {
        let node_index = i % node_count;
        let slot = node_preferences[node_index].preferred_free_slot(&lookup);
        lookup[slot] = Some(node_index);
    }

    lookup.into_iter().map(|slot| slot.expect("every slot filled")).collect()
}

fn build_preferences(node: &str) -> Preferences {
    let offset = (md5_u32(node, "offset") as usize) % TABLE_SIZE;
    let skip = (md5_u32(node, "skip") as usize) % (TABLE_SIZE - 1) + 1;
    Preferences::new(offset, skip)
}

/// `Digest::MD5.digest([node, suffix].join).unpack1("L>")`
fn md5_u32(node: &str, suffix: &str) -> u32 {
    let mut hasher = Md5::new();
    hasher.update(node.as_bytes());
    hasher.update(suffix.as_bytes());
    let digest = hasher.finalize();
    u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]])
}

/// Standard IEEE 802.3 CRC-32 (`Zlib.crc32`).
pub(crate) fn crc32(bytes: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = if (crc & 1) == 1 { (crc >> 1) ^ 0xEDB8_8320 } else { crc >> 1 };
        }
    }
    !crc
}

struct Preferences {
    preferred_slots: Vec<usize>,
    rank: usize,
}

impl Preferences {
    fn new(offset: usize, skip: usize) -> Self {
        let preferred_slots = (0..TABLE_SIZE).map(|i| (offset + i * skip) % TABLE_SIZE).collect();
        Self { preferred_slots, rank: 0 }
    }

    fn preferred_free_slot(&mut self, lookup: &[Option<usize>]) -> usize {
        loop {
            let slot = self.preferred_slots[self.rank];
            self.rank += 1;
            if lookup[slot].is_none() {
                return slot;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn nodes_for_1_to_30(maglev: &MaglevHash) -> BTreeMap<String, Vec<i32>> {
        let mut results: BTreeMap<String, Vec<i32>> = BTreeMap::new();
        for key in 1..=30 {
            let node = maglev.node_str(&key.to_string()).to_string();
            results.entry(node).or_default().push(key);
        }
        results
    }

    #[test]
    fn matches_solid_cache_ruby_vectors_two_to_five_nodes() {
        let r2 = nodes_for_1_to_30(&MaglevHash::new(["node1", "node2"]).unwrap());
        assert_eq!(r2["node1"], vec![3, 5, 8, 11, 12, 14, 18, 19, 20, 22, 27, 28, 29]);
        assert_eq!(r2["node2"], vec![1, 2, 4, 6, 7, 9, 10, 13, 15, 16, 17, 21, 23, 24, 25, 26, 30]);

        let r3 = nodes_for_1_to_30(&MaglevHash::new(["node1", "node2", "node3"]).unwrap());
        assert_eq!(r3["node1"], vec![5, 18, 20, 22, 27, 28, 29]);
        assert_eq!(r3["node2"], vec![1, 2, 4, 7, 9, 10, 13, 15, 21, 23, 26, 30]);
        assert_eq!(r3["node3"], vec![3, 6, 8, 11, 12, 14, 16, 17, 19, 24, 25]);

        let r4 = nodes_for_1_to_30(&MaglevHash::new(["node1", "node2", "node3", "node4"]).unwrap());
        assert_eq!(r4["node1"], vec![5, 18, 20, 27, 29]);
        assert_eq!(r4["node2"], vec![1, 2, 4, 7, 9, 10, 13, 21, 23, 26, 30]);
        assert_eq!(r4["node3"], vec![6, 14, 16, 17, 19, 24, 25]);
        assert_eq!(r4["node4"], vec![3, 8, 11, 12, 15, 22, 28]);

        let r5 = nodes_for_1_to_30(&MaglevHash::new(["node1", "node2", "node3", "node4", "node5"]).unwrap());
        assert_eq!(r5["node1"], vec![5, 18, 27, 29]);
        assert_eq!(r5["node2"], vec![1, 2, 4, 9, 10, 13, 21, 23, 26, 30]);
        assert_eq!(r5["node3"], vec![6, 14, 16, 17, 19, 25]);
        assert_eq!(r5["node4"], vec![8, 11, 12, 15, 22, 28]);
        assert_eq!(r5["node5"], vec![3, 7, 20, 24]);
    }

    #[test]
    fn enforces_node_count_limits() {
        assert!(MaglevHash::new(Vec::<String>::new()).is_err());
        let max_nodes: Vec<String> = (0..TABLE_SIZE).map(|i| i.to_string()).collect();
        assert!(MaglevHash::new(max_nodes).is_ok());
        let too_many: Vec<String> = (0..=TABLE_SIZE).map(|i| i.to_string()).collect();
        assert!(MaglevHash::new(too_many).is_err());
    }
}
