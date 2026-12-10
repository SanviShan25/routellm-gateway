//! In-process exact (brute-force) vector index, partitioned by namespace.
//!
//! Vectors of one namespace live in one contiguous `Vec<f32>` so a search is a single
//! linear scan of dot products, which stays in the low milliseconds for tens of
//! thousands of entries. Each namespace is a ring buffer: when full, the oldest entry is
//! overwritten. Redis is the source of truth; this index is rebuilt from it on start.

use std::collections::HashMap;

use parking_lot::RwLock;

struct Slot {
    key: String,
    guard: String,
    expires_at_ms: u64,
}

struct Namespace {
    dims: usize,
    data: Vec<f32>,
    slots: Vec<Slot>,
    /// Next slot to overwrite once the namespace is full.
    cursor: usize,
}

impl Namespace {
    fn new(dims: usize) -> Self {
        Self {
            dims,
            data: Vec::new(),
            slots: Vec::new(),
            cursor: 0,
        }
    }
}

pub struct VectorIndex {
    namespaces: RwLock<HashMap<String, Namespace>>,
    max_per_namespace: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Neighbor {
    pub key: String,
    pub score: f32,
}

impl VectorIndex {
    pub fn new(max_per_namespace: usize) -> Self {
        Self {
            namespaces: RwLock::new(HashMap::new()),
            max_per_namespace: max_per_namespace.max(1),
        }
    }

    pub fn insert(&self, namespace: &str, key: &str, vector: &[f32], guard: &str, expires_at_ms: u64) {
        let mut map = self.namespaces.write();
        let ns = map
            .entry(namespace.to_string())
            .or_insert_with(|| Namespace::new(vector.len()));
        if vector.len() != ns.dims {
            // Embedder changed (e.g. config edit): start the namespace over.
            *ns = Namespace::new(vector.len());
        }
        let slot = Slot {
            key: key.to_string(),
            guard: guard.to_string(),
            expires_at_ms,
        };
        if let Some(i) = ns.slots.iter().position(|s| s.key == key) {
            ns.data[i * ns.dims..(i + 1) * ns.dims].copy_from_slice(vector);
            ns.slots[i] = slot;
        } else if ns.slots.len() < self.max_per_namespace {
            ns.data.extend_from_slice(vector);
            ns.slots.push(slot);
        } else {
            let i = ns.cursor;
            ns.data[i * ns.dims..(i + 1) * ns.dims].copy_from_slice(vector);
            ns.slots[i] = slot;
            ns.cursor = (ns.cursor + 1) % self.max_per_namespace;
        }
    }

    /// Best live entry with the same guard signature and similarity >= `threshold`.
    pub fn search(&self, namespace: &str, query: &[f32], guard: &str, threshold: f32, now_ms: u64) -> Option<Neighbor> {
        let map = self.namespaces.read();
        let ns = map.get(namespace)?;
        if query.len() != ns.dims {
            return None;
        }
        let mut best: Option<Neighbor> = None;
        for (i, (slot, v)) in ns.slots.iter().zip(ns.data.chunks_exact(ns.dims)).enumerate() {
            if slot.expires_at_ms <= now_ms || slot.guard != guard {
                continue;
            }
            let score = dot(query, v);
            if score >= threshold && best.as_ref().map(|b| score > b.score).unwrap_or(true) {
                best = Some(Neighbor {
                    key: ns.slots[i].key.clone(),
                    score,
                });
            }
        }
        best
    }

    /// Marks an entry dead (its payload expired or was evicted from Redis).
    pub fn remove(&self, namespace: &str, key: &str) {
        if let Some(ns) = self.namespaces.write().get_mut(namespace) {
            if let Some(s) = ns.slots.iter_mut().find(|s| s.key == key) {
                s.expires_at_ms = 0;
            }
        }
    }

    pub fn len(&self) -> usize {
        self.namespaces.read().values().map(|n| n.slots.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[inline]
fn dot(a: &[f32], b: &[f32]) -> f32 {
    // Four accumulators let the compiler vectorise the loop.
    let mut acc = [0f32; 4];
    let chunks = a.len() / 4;
    for i in 0..chunks {
        let j = i * 4;
        acc[0] += a[j] * b[j];
        acc[1] += a[j + 1] * b[j + 1];
        acc[2] += a[j + 2] * b[j + 2];
        acc[3] += a[j + 3] * b[j + 3];
    }
    let mut s = acc.iter().sum::<f32>();
    for j in chunks * 4..a.len() {
        s += a[j] * b[j];
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unit(i: usize, d: usize) -> Vec<f32> {
        let mut v = vec![0.0; d];
        v[i] = 1.0;
        v
    }

    #[test]
    fn finds_nearest_above_threshold_with_matching_guard() {
        let idx = VectorIndex::new(10);
        idx.insert("ns", "a", &unit(0, 4), "", u64::MAX);
        idx.insert("ns", "b", &[0.6, 0.8, 0.0, 0.0], "", u64::MAX);
        let q = [0.0, 1.0, 0.0, 0.0];
        assert_eq!(idx.search("ns", &q, "", 0.7, 0).unwrap().key, "b");
        assert!(idx.search("ns", &q, "", 0.9, 0).is_none());
        assert!(idx.search("other", &q, "", 0.1, 0).is_none());
        assert!(idx.search("ns", &q, "n:5", 0.1, 0).is_none(), "guard must match");
    }

    #[test]
    fn expiry_removal_and_ring_eviction() {
        let idx = VectorIndex::new(2);
        idx.insert("ns", "a", &unit(0, 3), "", 100);
        assert!(idx.search("ns", &unit(0, 3), "", 0.9, 50).is_some());
        assert!(idx.search("ns", &unit(0, 3), "", 0.9, 100).is_none());
        idx.insert("ns", "b", &unit(1, 3), "", u64::MAX);
        idx.remove("ns", "b");
        assert!(idx.search("ns", &unit(1, 3), "", 0.9, 0).is_none());
        idx.insert("ns", "c", &unit(2, 3), "", u64::MAX); // full: overwrites "a"
        assert_eq!(idx.len(), 2);
        assert_eq!(idx.search("ns", &unit(2, 3), "", 0.9, 0).unwrap().key, "c");
    }
}
