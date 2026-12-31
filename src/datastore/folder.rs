use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use super::blocks::BlockCache;
use super::disk::{self as fs, File};
use super::ids::FileId;
use super::index::IndexCache;
use super::vectors::PartCache;

/// The folder of the data files, and the few of them that are open right now.
///
/// Branches with many changes have files of their own, so there can be far more files than
/// a process may have open. Each is opened again when a read needs it.
#[derive(Clone)]
pub struct Folder {
    pub path: Arc<Path>,
    pub open_files: Arc<OpenFiles>,
}

impl Folder {
    pub fn new(path: &Path, max_open_files: usize, memory: CacheSizes) -> Folder {
        Folder {
            path: path.into(),
            open_files: Arc::new(OpenFiles {
                max: max_open_files.min(allowed_open_files() / 4).max(1),
                state: Mutex::default(),
                parts: PartCache::new(memory.vectors),
                blocks: BlockCache::new(memory.blocks),
                indexes: IndexCache::default(),
                copies: Copies::default(),
            }),
        }
    }

    pub fn path_of(&self, id: FileId) -> PathBuf {
        self.path.join(format!("{}.sst", id))
    }
}

/// A file that is still being written. It is removed if that fails, because the disk may be full.
pub struct Temporary(Option<PathBuf>);

impl Temporary {
    pub fn new(path: PathBuf) -> Temporary {
        Temporary(Some(path))
    }

    pub fn rename(mut self, to: &Path) -> io::Result<()> {
        if let Some(path) = &self.0 {
            fs::rename(path, to)?;
        }
        self.0 = None;
        Ok(())
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            // If this fails too, the next start removes it.
            let _ = fs::remove_file(path);
        }
    }
}

/// How many files the system lets this process have open. Connections count too.
#[cfg(unix)]
fn allowed_open_files() -> usize {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: the call only writes to `limit`, which is valid for the whole call.
    match unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } {
        0 => usize::try_from(limit.rlim_cur).unwrap_or(usize::MAX),
        _ => usize::MAX,
    }
}

#[cfg(not(unix))]
fn allowed_open_files() -> usize {
    usize::MAX
}

/// How many bytes to keep in memory at most.
#[derive(Debug, Clone, Copy, Default)]
pub struct CacheSizes {
    pub vectors: usize,
    pub blocks: usize,
}

pub struct OpenFiles {
    max: usize,
    state: Mutex<State>,
    /// What searches for vectors keep of the files, open or not.
    pub parts: PartCache,
    /// What reads of single keys keep of them.
    pub blocks: BlockCache,
    /// What scans with a condition keep of them.
    pub indexes: IndexCache,
    pub copies: Copies,
}

/// After a block that the operating system didn't have in memory, so many are not looked for there.
const SKIPPED_AFTER_MISS: usize = 16;

/// Whether to look for a block in the memory of the operating system before a read goes to another
/// thread. If the block isn't there, Linux already starts to read it from disk, which holds up the
/// thread and the clients on it. So this is only worth it while nearly all blocks are found.
#[derive(Default)]
pub struct Copies {
    to_skip: AtomicUsize,
}

impl Copies {
    /// Reads at the same time can count one skip twice or not at all, which doesn't matter.
    pub fn should_try(&self) -> bool {
        let left = self.to_skip.load(Relaxed);
        if left > 0 {
            self.to_skip.store(left - 1, Relaxed);
        }
        left == 0
    }

    pub fn missed(&self) {
        self.to_skip.store(SKIPPED_AFTER_MISS, Relaxed);
    }
}

#[derive(Default)]
struct State {
    /// By number, with the time of the last use.
    files: HashMap<FileId, (Arc<File>, u64)>,
    /// Goes up by one with each use.
    now: u64,
}

impl OpenFiles {
    /// Opens the file, unless it still is. A read keeps the file open until it drops it, so
    /// the limit can be exceeded by the number of reads going on.
    pub fn get(&self, id: FileId, path: &Path) -> io::Result<Arc<File>> {
        if let Some(file) = self.find(id) {
            return Ok(file);
        }
        // Not under the lock, so that other reads can go on meanwhile.
        let file = Arc::new(File::open(path)?);
        let mut state = self.state.lock().unwrap();
        while state.files.len() >= self.max {
            let oldest = state.files.iter().min_by_key(|(_, (_, used))| *used);
            let Some(oldest) = oldest.map(|(id, _)| *id) else {
                break;
            };
            state.files.remove(&oldest);
        }
        state.now += 1;
        let now = state.now;
        state.files.insert(id, (file.clone(), now));
        Ok(file)
    }

    /// The file, if it is open.
    pub fn find(&self, id: FileId) -> Option<Arc<File>> {
        let mut state = self.state.lock().unwrap();
        state.now += 1;
        let now = state.now;
        let (file, used) = state.files.get_mut(&id)?;
        *used = now;
        Some(file.clone())
    }

    /// For a file that nothing uses any more.
    pub fn close(&self, id: FileId) {
        self.state.lock().unwrap().files.remove(&id);
        self.parts.forget(id);
        self.indexes.forget(id);
    }

    #[cfg(test)]
    pub fn count(&self) -> usize {
        self.state.lock().unwrap().files.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closes_the_file_that_was_used_least_recently() {
        let dir = tempfile::tempdir().unwrap();
        let folder = Folder::new(dir.path(), 2, CacheSizes::default());
        for id in (1..=3).map(FileId::new) {
            File::create(folder.path_of(id)).unwrap();
        }
        let get = |id| {
            let id = FileId::new(id);
            folder.open_files.get(id, &folder.path_of(id))
        };
        for id in [1, 2, 1, 3] {
            get(id).unwrap();
        }
        assert_eq!(folder.open_files.count(), 2);
        // Only a file that is still open can be read once it is gone.
        for id in (1..=3).map(FileId::new) {
            std::fs::remove_file(folder.path_of(id)).unwrap();
        }
        assert!(get(1).is_ok());
        assert!(get(2).is_err());
        assert!(get(3).is_ok());
        folder.open_files.close(FileId::new(3));
        assert!(get(3).is_err());
    }
    #[test]
    fn looks_for_copies_again_only_a_while_after_a_miss() {
        let copies = Copies::default();
        assert!(copies.should_try() && copies.should_try());
        copies.missed();
        for _ in 0..SKIPPED_AFTER_MISS {
            assert!(!copies.should_try());
        }
        assert!(copies.should_try());
    }
}
