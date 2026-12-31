//! Keeps blocks of data files in memory that reads of single keys had to get from disk, like the
//! block cache of RocksDB.
//!
//! Data files never change and branches share them, so a block serves all branches and never gets
//! out of date. Merges of files leave the cache alone, and scans only use what is there and add what
//! has room, or a single one would push out everything that is read often.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;

use bytes::Bytes;

/// Reads of different blocks mostly need different locks, unless the cache is tiny.
const MAX_SHARDS: usize = 16;
const MIN_SHARD_BYTES: usize = 1024 * 1024;
/// Larger ones would push out many others, and reading those takes long compared to the rest.
const MAX_BLOCK: usize = 64 * 1024;
/// Once the cache is about half full, this many blocks are read for each one that is kept.
const KEEP_ONE_IN: u64 = 4;
/// What a block takes up besides its bytes, roughly.
const OVERHEAD: usize = 100;

/// A block without its checksum, which was right when the block was read.
pub type Block = Bytes;

/// The table and the number of the block in it. Tables have a number of their own here, because a
/// copy of another store can get a different file with the number of an earlier one.
type BlockId = (u64, usize);

pub struct BlockCache {
    shards: Box<[Mutex<Shard>]>,
    /// How much each of the two generations of a shard can hold.
    max_generation: usize,
    tables: AtomicU64,
}

/// Once the recent blocks take up half of the memory, the old ones make room for them. So what is
/// dropped hasn't been used for a while, and finding it takes no time.
#[derive(Default)]
struct Shard {
    recent: Generation,
    old: Generation,
    hits: u64,
    misses: u64,
}

#[derive(Default)]
struct Generation {
    blocks: HashMap<BlockId, Block>,
    bytes: usize,
}

impl Generation {
    /// Only for a block that isn't there yet.
    fn insert(&mut self, id: BlockId, block: Block) {
        self.bytes += block.len() + OVERHEAD;
        self.blocks.insert(id, block);
    }

    fn remove(&mut self, id: &BlockId) -> Option<Block> {
        let block = self.blocks.remove(id)?;
        self.bytes -= block.len() + OVERHEAD;
        Some(block)
    }
}

impl Shard {
    fn has(&self, id: &BlockId) -> bool {
        self.recent.blocks.contains_key(id) || self.old.blocks.contains_key(id)
    }

    /// Whether nothing had to make room for others yet, or much was forgotten since.
    fn has_room(&self, max_generation: usize) -> bool {
        self.recent.bytes + self.old.bytes < max_generation
    }

    /// Returns what had to make room, so that it can be freed without the lock.
    #[must_use]
    fn insert(&mut self, id: BlockId, block: Block, max_generation: usize) -> Generation {
        let mut dropped = Generation::default();
        if self.recent.bytes + block.len() + OVERHEAD > max_generation {
            dropped = std::mem::replace(&mut self.old, std::mem::take(&mut self.recent));
        }
        self.recent.insert(id, block);
        dropped
    }
}

impl BlockCache {
    pub fn new(max_bytes: usize) -> BlockCache {
        let shards = (max_bytes / MIN_SHARD_BYTES).clamp(1, MAX_SHARDS);
        BlockCache {
            shards: (0..shards).map(|_| Mutex::default()).collect(),
            max_generation: max_bytes / shards / 2,
            tables: AtomicU64::new(0),
        }
    }

    /// A number that no other table has had.
    pub fn new_table(&self) -> u64 {
        self.tables.fetch_add(1, Relaxed)
    }

    fn shard(&self, (table, block): BlockId) -> &Mutex<Shard> {
        // Neighbours are in different shards, and so are the first blocks of small files.
        &self.shards[(table as usize).wrapping_add(block) % self.shards.len()]
    }

    /// The block, if it is in memory.
    pub fn find(&self, id: BlockId) -> Option<Block> {
        if self.max_generation == 0 {
            return None;
        }
        let mut shard = self.shard(id).lock().unwrap();
        if let Some(block) = shard.recent.blocks.get(&id).cloned() {
            shard.hits += 1;
            return Some(block);
        }
        let block = shard.old.remove(&id)?;
        shard.hits += 1;
        let dropped = shard.insert(id, block.clone(), self.max_generation);
        drop(shard);
        drop(dropped);
        Some(block)
    }

    /// The same for a scan. It changes nothing about what is dropped next, and isn't counted.
    pub fn peek(&self, id: BlockId) -> Option<Block> {
        if self.max_generation == 0 {
            return None;
        }
        let shard = self.shard(id).lock().unwrap();
        let block = shard.recent.blocks.get(&id);
        block.or_else(|| shard.old.blocks.get(&id)).cloned()
    }

    /// For a block that a scan had to read. It is only kept if nothing has to make room for it.
    pub fn offer_if_room(&self, id: BlockId, block: &Block) {
        if !self.takes(block.len()) {
            return;
        }
        let mut shard = self.shard(id).lock().unwrap();
        // With the block, so that the recent ones never become old ones for it.
        let bytes = shard.recent.bytes + shard.old.bytes + block.len() + OVERHEAD;
        if bytes <= self.max_generation && !shard.has(&id) {
            shard.recent.insert(id, block.clone());
        }
    }

    /// Whether a block of this size is kept at all.
    fn takes(&self, len: usize) -> bool {
        len <= MAX_BLOCK && len + OVERHEAD <= self.max_generation
    }

    /// For a block that had to be read from disk. Not all of them are kept, because blocks that are
    /// read often soon get another chance, and keeping each of the others takes time for nothing.
    pub fn offer(&self, id: BlockId, block: &Block) {
        if self.max_generation == 0 {
            return;
        }
        let mut shard = self.shard(id).lock().unwrap();
        shard.misses += 1;
        let is_chosen =
            shard.has_room(self.max_generation) || shard.misses.is_multiple_of(KEEP_ONE_IN);
        // Another read can have brought it here meanwhile.
        if is_chosen && self.takes(block.len()) && !shard.has(&id) {
            let dropped = shard.insert(id, block.clone(), self.max_generation);
            drop(shard);
            drop(dropped);
        }
    }

    /// Forgets the blocks of a table that nothing uses any more.
    pub fn forget(&self, table: u64, blocks: Range<usize>) {
        // Large tables have far more blocks than there are in memory.
        if blocks.len() > self.shards.len() * 1000 {
            for shard in &self.shards {
                let mut shard = shard.lock().unwrap();
                let Shard { recent, old, .. } = &mut *shard;
                for generation in [recent, old] {
                    let bytes = &mut generation.bytes;
                    generation.blocks.retain(|(of, _), block| {
                        let keep = *of != table;
                        if !keep {
                            *bytes -= block.len() + OVERHEAD;
                        }
                        keep
                    });
                }
            }
            return;
        }
        for block in blocks {
            let id = (table, block);
            let mut shard = self.shard(id).lock().unwrap();
            shard.recent.remove(&id);
            shard.old.remove(&id);
        }
    }

    pub fn bytes(&self) -> usize {
        let bytes = |shard: &Mutex<Shard>| {
            let shard = shard.lock().unwrap();
            shard.recent.bytes + shard.old.bytes
        };
        self.shards.iter().map(bytes).sum()
    }

    /// How many blocks reads found in memory, and how many they had to get from disk. Both stay 0 if
    /// there is no memory for any.
    pub fn hits_and_misses(&self) -> (u64, u64) {
        self.shards.iter().fold((0, 0), |(hits, misses), shard| {
            let shard = shard.lock().unwrap();
            (hits + shard.hits, misses + shard.misses)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(len: usize) -> Block {
        vec![7; len].into()
    }

    fn insert(cache: &BlockCache, id: BlockId, len: usize) {
        for _ in 0..KEEP_ONE_IN {
            cache.offer(id, &block(len));
        }
    }

    #[test]
    fn keeps_what_is_used_and_stays_within_its_limit() {
        for max in [10_000, 5 * MIN_SHARD_BYTES] {
            let cache = BlockCache::new(max);
            insert(&cache, (0, 0), 400);
            for i in 1..50_000 {
                insert(&cache, (0, i), 400);
                assert!(cache.find((0, 0)).is_some(), "{max} {i}");
                if i % 1000 == 0 {
                    assert!(cache.bytes() <= max);
                }
            }
            assert!(cache.bytes() > max / 3);
            assert!(cache.find((0, 1)).is_none());
        }
    }

    #[test]
    fn leaves_out_blocks_that_are_too_large() {
        let cache = BlockCache::new(1000);
        insert(&cache, (0, 0), 500 - OVERHEAD);
        insert(&cache, (0, 1), 501 - OVERHEAD);
        assert!(cache.find((0, 0)).is_some());
        assert!(cache.find((0, 1)).is_none());
        let cache = BlockCache::new(100 * MAX_BLOCK);
        insert(&cache, (0, 0), MAX_BLOCK + 1);
        assert_eq!(cache.bytes(), 0);
        let cache = BlockCache::new(0);
        insert(&cache, (0, 0), 0);
        assert!(cache.find((0, 0)).is_none());
    }

    #[test]
    fn forgets_only_the_blocks_of_one_table() {
        for blocks in [100, 100_000] {
            // Some are in the old generation.
            let cache = BlockCache::new(150_000);
            for i in 0..100 {
                insert(&cache, (1, i), 400);
                insert(&cache, (2, i), 400);
            }
            let before = cache.bytes();
            cache.forget(1, 0..blocks);
            assert_eq!(cache.bytes(), before / 2);
            assert!(cache.find((1, 99)).is_none());
            assert!(cache.find((2, 99)).is_some());
            cache.forget(2, 0..blocks);
            assert_eq!(cache.bytes(), 0);
        }
    }

    #[test]
    fn scans_change_nothing_for_other_reads() {
        let cache = BlockCache::new(10_000);
        for i in 0..100 {
            cache.offer_if_room((0, i), &block(400));
            assert!(cache.bytes() <= 5_500);
        }
        let kept: Vec<bool> = (0..100).map(|i| cache.peek((0, i)).is_some()).collect();
        assert!(kept[..10].iter().all(|kept| *kept) && !kept[11..].contains(&true));
        assert_eq!(cache.hits_and_misses(), (0, 0));

        // What only scans use makes room like everything else.
        for i in 0..30 {
            assert!(cache.peek((0, 0)).is_some() || i > 0);
            insert(&cache, (1, i), 400);
        }
        assert!(cache.peek((0, 0)).is_none());
        let none = BlockCache::new(0);
        none.offer_if_room((0, 0), &block(0));
        assert!(none.peek((0, 0)).is_none());
    }

    #[test]
    fn scans_push_nothing_out_after_a_table_was_forgotten() {
        let cache = BlockCache::new(100_000);
        insert(&cache, (0, 0), 4_900);
        for i in 0..9 {
            insert(&cache, (1, i), 4_900);
        }
        insert(&cache, (2, 0), 39_900);
        cache.forget(1, 0..9);
        assert_eq!(cache.bytes(), 45_000);
        cache.offer_if_room((3, 0), &block(14_900));
        assert!(cache.peek((3, 0)).is_none());
        assert!(cache.peek((0, 0)).is_some());
        cache.offer_if_room((3, 1), &block(4_900));
        assert!(cache.peek((3, 1)).is_some());
        assert!(cache.peek((0, 0)).is_some());
    }

    #[test]
    fn counts_reads_and_keeps_some_of_many_blocks() {
        let cache = BlockCache::new(10_000);
        assert!(cache.find((0, 0)).is_none());
        cache.offer((0, 0), &block(1));
        assert!(cache.find((0, 0)).is_some(), "there is room");
        assert_eq!(cache.hits_and_misses(), (1, 1));
        for i in 1..=1000 {
            cache.offer((0, i), &block(400));
        }
        let kept = (901..=1000).filter(|i| cache.find((0, *i)).is_some());
        assert!(kept.count() < 50);
        assert_eq!(cache.hits_and_misses().1, 1001);
    }
}
