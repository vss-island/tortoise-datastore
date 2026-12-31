//! A disk that fails when told to, and that knows what a power loss would leave of it.
//!
//! The operations happen on the real disk as well. A folder without a `Disk` works as usual.
//!
//! What a power loss can do is what POSIX allows, not what common file systems do:
//! - Of what was written to a file since it was last synced, any part can be there or not, in
//!   units of 512 bytes. The file can have its new length with zeros where data is missing.
//!   Bytes that nobody wrote don't turn up, because file systems take care of that.
//! - A new name, a rename or a removal is only safe once the folder is synced. Until then, each
//!   of them can be there or not. Syncing a file doesn't make its name safe.
//! - After a sync that failed, what it should have saved can be lost for good, even if the
//!   next one succeeds.

use std::collections::BTreeMap;
use std::fs::{self as real, Metadata, ReadDir, TryLockError};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use rand::{rngs::StdRng, Rng};

const SECTOR: usize = 512;

static DISKS: Mutex<Vec<(PathBuf, Arc<Disk>)>> = Mutex::new(Vec::new());

fn disk_of(path: &Path) -> Option<Arc<Disk>> {
    let disks = DISKS.lock().unwrap();
    let found = disks.iter().find(|(root, _)| path.starts_with(root));
    found.map(|(_, disk)| disk.clone())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failures {
    /// One operation fails, and the next ones work again.
    Once,
    /// From then on, every operation fails.
    FromThenOn,
    /// From then on, all that needs space fails, after writing a part. The rest works.
    Full,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Read,
    /// Needs space.
    Write,
    Other,
}

type FileNumber = usize;

/// What happened, in order. Only what matters for a power loss.
#[derive(Clone, Debug)]
enum Event {
    Write {
        file: FileNumber,
        at: usize,
        bytes: Vec<u8>,
    },
    SetLen {
        file: FileNumber,
        len: usize,
    },
    Sync(FileNumber),
    /// Nothing written before this is safe, and no later sync changes that.
    FailedSync(FileNumber),
    CreateDir(PathBuf),
    /// The name now stands for this file, new or renamed from the other name.
    Name {
        path: PathBuf,
        file: FileNumber,
        from: Option<PathBuf>,
    },
    /// A folder and all that is in it has another name now.
    MoveDir {
        from: PathBuf,
        to: PathBuf,
    },
    Remove(PathBuf),
    SyncDir(PathBuf),
}

/// What is in charge of a folder for as long as the guard from `Disk::watch` exists.
pub struct Disk {
    root: PathBuf,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// The files there were at the start, which are safe.
    before: Tree,
    names: BTreeMap<PathBuf, FileNumber>,
    files: usize,
    events: Vec<Event>,
    operations: usize,
    failing: Option<(usize, Failures)>,
    failed: usize,
    /// What the first operation was that failed, to explain a failed test.
    first_failure: Option<String>,
    /// How many bytes fit on it, if that is limited. Writing more doesn't fail.
    size: Option<u64>,
}

#[derive(Default, Clone)]
struct Tree {
    dirs: Vec<PathBuf>,
    files: BTreeMap<PathBuf, Vec<u8>>,
}

pub struct Watched(Arc<Disk>);

impl std::ops::Deref for Watched {
    type Target = Arc<Disk>;

    fn deref(&self) -> &Arc<Disk> {
        &self.0
    }
}

impl Drop for Watched {
    fn drop(&mut self) {
        let mut disks = DISKS.lock().unwrap();
        disks.retain(|(_, disk)| !Arc::ptr_eq(disk, &self.0));
    }
}

fn read_tree(dir: &Path, tree: &mut Tree) {
    for entry in real::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            tree.dirs.push(path.clone());
            read_tree(&path, tree);
        } else {
            tree.files.insert(path.clone(), real::read(&path).unwrap());
        }
    }
}

impl Disk {
    /// Takes charge of the folder. What is in it is taken to be safe.
    pub fn watch(root: &Path) -> Watched {
        let mut before = Tree::default();
        read_tree(root, &mut before);
        let names: BTreeMap<_, _> = before.files.keys().cloned().zip(0..).collect();
        let disk = Arc::new(Disk {
            root: root.to_path_buf(),
            state: Mutex::new(State {
                files: names.len(),
                names,
                before,
                ..State::default()
            }),
        });
        DISKS
            .lock()
            .unwrap()
            .push((root.to_path_buf(), disk.clone()));
        Watched(disk)
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Makes operations fail, after this many more have worked.
    pub fn fail_after(&self, operations: usize, failures: Failures) {
        let mut state = self.state();
        state.failing = Some((state.operations + operations, failures));
        state.failed = 0;
        state.first_failure = None;
    }

    /// Lets everything work again. Returns how many operations failed.
    pub fn repair(&self) -> usize {
        let mut state = self.state();
        state.failing = None;
        state.failed
    }

    /// From here on, `free_space` tells how much is left of this many bytes.
    pub fn leave_space(&self, bytes: u64) {
        self.state().size = Some(used_space(&self.root) + bytes);
    }

    /// How many operations there were, reads included.
    pub fn operations(&self) -> usize {
        self.state().operations
    }

    pub fn failed(&self) -> usize {
        self.state().failed
    }

    pub fn first_failure(&self) -> String {
        self.state().first_failure.clone().unwrap_or_default()
    }

    /// How many events there were. What a power loss leaves can only change with these.
    pub fn events(&self) -> usize {
        self.state().events.len()
    }

    /// Whether these bytes were in anything that was written.
    pub fn has_written(&self, wanted: &[u8]) -> bool {
        self.state().events.iter().any(|event| match event {
            Event::Write { bytes, .. } => bytes.windows(wanted.len()).any(|part| part == wanted),
            _ => false,
        })
    }

    /// Writes to `to` what could be left if the power had gone after the first `events`.
    /// Without `rng`, nothing is left that wasn't safe.
    pub fn lose_power(&self, events: usize, mut rng: Option<&mut StdRng>, to: &Path) {
        let (before, events) = {
            let state = self.state();
            (state.before.clone(), state.events[..events].to_vec())
        };
        let mut left = Left::new(before);
        for event in events {
            left.apply(event);
        }
        for (path, bytes) in left.lose_power(&self.root, &mut rng) {
            let path = to.join(path.strip_prefix(&self.root).unwrap());
            match bytes {
                Some(bytes) => real::write(path, bytes).unwrap(),
                None => real::create_dir(path).unwrap(),
            }
        }
    }
}

impl State {
    /// Counts the operation, and fails it if its turn has come.
    fn start(&mut self, kind: Kind, what: &str, path: &Path) -> io::Result<()> {
        let number = self.operations;
        self.operations += 1;
        let Some((at, failures)) = self.failing else {
            return Ok(());
        };
        let (fails, error) = match failures {
            Failures::Once => (number == at, io::Error::from_raw_os_error(5)),
            Failures::FromThenOn => (number >= at, io::Error::from_raw_os_error(5)),
            Failures::Full => (
                number >= at && kind == Kind::Write,
                io::Error::from_raw_os_error(28),
            ),
        };
        if !fails {
            return Ok(());
        }
        self.failed += 1;
        self.first_failure
            .get_or_insert_with(|| format!("{what} {}", path.display()));
        Err(error)
    }

    fn name(&mut self, path: &Path, from: Option<&Path>) -> FileNumber {
        let file = match from {
            Some(from) => self.names.remove(from).expect("renames a file that exists"),
            None => {
                self.files += 1;
                self.files - 1
            }
        };
        self.names.insert(path.to_path_buf(), file);
        self.events.push(Event::Name {
            path: path.to_path_buf(),
            file,
            from: from.map(Path::to_path_buf),
        });
        file
    }
}

/// What is on the disk for sure, and what may or may not be.
struct Left {
    files: Vec<LeftFile>,
    dirs: Vec<PathBuf>,
    names: BTreeMap<PathBuf, FileNumber>,
    /// Changes to names that no sync has made safe yet.
    pending: Vec<Event>,
}

#[derive(Default)]
struct LeftFile {
    safe: Vec<u8>,
    /// With whether a later sync can still make it safe.
    pending: Vec<(Event, bool)>,
}

fn parent(path: &Path) -> &Path {
    path.parent().unwrap()
}

/// The folder that has to be synced to make this change of a name safe. Renames stay in one.
fn folder_of(event: &Event) -> &Path {
    match event {
        Event::CreateDir(path)
        | Event::Remove(path)
        | Event::MoveDir { to: path, .. }
        | Event::Name { path, .. } => parent(path),
        _ => unreachable!("only changes of names are kept here"),
    }
}

fn moved(path: &Path, from: &Path, to: &Path) -> PathBuf {
    match path.strip_prefix(from) {
        Ok(rest) if rest.as_os_str().is_empty() => to.to_path_buf(),
        Ok(rest) => to.join(rest),
        Err(_) => path.to_path_buf(),
    }
}

/// Everything in `names` that is in a folder has to move along with it.
fn move_all<T>(names: &mut BTreeMap<PathBuf, T>, from: &Path, to: &Path) {
    let old = std::mem::take(names);
    names.extend(old.into_iter().map(|(name, t)| (moved(&name, from, to), t)));
}

fn write_at(content: &mut Vec<u8>, at: usize, bytes: &[u8]) {
    content.resize(content.len().max(at + bytes.len()), 0);
    content[at..at + bytes.len()].copy_from_slice(bytes);
}

/// Takes out of a `lost` change what a later one that is safe has replaced.
fn replace_by(lost: &mut Event, safe: &Event) {
    match (lost, safe) {
        (Event::Write { at, bytes, .. }, Event::SetLen { len, .. }) => {
            bytes.truncate(len.saturating_sub(*at));
        }
        (
            Event::Write { at, bytes, .. },
            Event::Write {
                at: safe_at,
                bytes: safe,
                ..
            },
        ) => {
            let start = (*at).max(*safe_at);
            let end = (*at + bytes.len()).min(safe_at + safe.len());
            if start < end {
                bytes[start - *at..end - *at]
                    .copy_from_slice(&safe[start - safe_at..end - safe_at]);
            }
        }
        // The new length has to be the last one that is safe, or later.
        (Event::SetLen { len, .. }, Event::SetLen { len: safe, .. }) => *len = *safe,
        (Event::SetLen { len, .. }, Event::Write { at, bytes, .. }) => {
            *len = (*len).max(at + bytes.len());
        }
        _ => unreachable!("only changes of contents are kept here"),
    }
}

fn change_content(content: &mut Vec<u8>, event: &Event) {
    match event {
        Event::Write { at, bytes, .. } => write_at(content, *at, bytes),
        Event::SetLen { len, .. } => content.resize(*len, 0),
        _ => unreachable!("only changes of contents are kept here"),
    }
}

impl Left {
    fn new(before: Tree) -> Left {
        let (names, files): (Vec<_>, Vec<_>) = before.files.into_iter().unzip();
        Left {
            names: names.into_iter().zip(0..).collect(),
            files: files
                .into_iter()
                .map(|safe| LeftFile {
                    safe,
                    pending: Vec::new(),
                })
                .collect(),
            dirs: before.dirs,
            pending: Vec::new(),
        }
    }

    fn apply(&mut self, event: Event) {
        match event {
            Event::Write { file, .. } | Event::SetLen { file, .. } => {
                self.files[file].pending.push((event, true))
            }
            Event::Sync(file) => {
                let file = &mut self.files[file];
                for (event, can_be_safe) in std::mem::take(&mut file.pending) {
                    if can_be_safe {
                        change_content(&mut file.safe, &event);
                        for (lost, _) in &mut file.pending {
                            replace_by(lost, &event);
                        }
                    } else {
                        file.pending.push((event, false));
                    }
                }
            }
            Event::FailedSync(file) => {
                for (_, can_be_safe) in &mut self.files[file].pending {
                    *can_be_safe = false;
                }
            }
            Event::SyncDir(dir) => {
                for event in std::mem::take(&mut self.pending) {
                    if folder_of(&event) == dir {
                        self.change_name(event);
                    } else {
                        self.pending.push(event);
                    }
                }
            }
            Event::Name { file, .. } => {
                if file >= self.files.len() {
                    self.files.resize_with(file + 1, LeftFile::default);
                }
                self.pending.push(event);
            }
            Event::CreateDir(_) | Event::Remove(_) | Event::MoveDir { .. } => {
                self.pending.push(event)
            }
        }
    }

    fn change_name(&mut self, event: Event) {
        match event {
            Event::CreateDir(path) => self.dirs.push(path),
            Event::Remove(path) => {
                self.names.remove(&path);
            }
            Event::MoveDir { from, to } => {
                move_all(&mut self.names, &from, &to);
                for dir in &mut self.dirs {
                    *dir = moved(dir, &from, &to);
                }
            }
            Event::Name { path, file, from } => {
                if let Some(from) = from {
                    self.names.remove(&from);
                }
                self.names.insert(path, file);
            }
            _ => unreachable!("only changes of names are kept here"),
        }
    }

    /// Folders, as `None`, and files with their content.
    fn lose_power(
        mut self,
        root: &Path,
        rng: &mut Option<&mut StdRng>,
    ) -> Vec<(PathBuf, Option<Vec<u8>>)> {
        // How likely it is that something unsafe is there. Mixes also have nearly all and
        // nearly nothing, else long runs would never be complete.
        let likely = rng
            .as_mut()
            .map_or(0.0, |rng| [0.1, 0.5, 0.9, 1.0][rng.gen_range(0..4)]);
        let mut is_there = |likely: f64| rng.as_mut().is_some_and(|rng| rng.gen_bool(likely));
        for event in std::mem::take(&mut self.pending) {
            if is_there(likely) {
                self.change_name(event);
            }
        }
        let mut left: Vec<(PathBuf, Option<Vec<u8>>)> = Vec::new();
        self.dirs.sort();
        // What is in a folder that isn't there is gone too.
        let is_in = |left: &[(PathBuf, _)], path: &Path| {
            let folder = parent(path);
            folder == root || left.iter().any(|(dir, _)| dir == folder)
        };
        for dir in self.dirs {
            if is_in(&left, &dir) {
                left.push((dir, None));
            }
        }
        for (path, file) in self.names {
            if !is_in(&left, &path) {
                continue;
            }
            let LeftFile { safe, pending } = &self.files[file];
            let mut content = safe.clone();
            for (event, _) in pending {
                let Event::Write { at, bytes, .. } = event else {
                    if is_there(likely) {
                        change_content(&mut content, event);
                    }
                    continue;
                };
                // The new length can be there without the data.
                if is_there(likely) {
                    content.resize(content.len().max(at + bytes.len()), 0);
                }
                let mut done = 0;
                while done < bytes.len() {
                    let next = SECTOR - (at + done) % SECTOR;
                    let end = bytes.len().min(done + next);
                    if is_there(likely) {
                        write_at(&mut content, at + done, &bytes[done..end]);
                    }
                    done = end;
                }
            }
            left.push((path, Some(content)));
        }
        left
    }
}

#[derive(Clone)]
struct Seen {
    disk: Arc<Disk>,
    path: PathBuf,
    /// `None` for a folder.
    file: Option<FileNumber>,
    append: bool,
}

pub struct File {
    real: real::File,
    seen: Option<Seen>,
}

impl File {
    pub fn open(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new().read(true).open(path)
    }

    pub fn create(path: impl AsRef<Path>) -> io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)
    }

    pub fn metadata(&self) -> io::Result<Metadata> {
        self.start(Kind::Read, "metadata")?;
        self.real.metadata()
    }

    pub fn try_lock(&self) -> Result<(), TryLockError> {
        self.start(Kind::Other, "lock")
            .map_err(TryLockError::Error)?;
        self.real.try_lock()
    }

    pub fn set_len(&self, len: u64) -> io::Result<()> {
        let Some((seen, mut state)) = self.lock() else {
            return self.real.set_len(len);
        };
        state.start(Kind::Other, "set_len", &seen.path)?;
        self.real.set_len(len)?;
        let file = seen.file.unwrap();
        let len = len as usize;
        state.events.push(Event::SetLen { file, len });
        Ok(())
    }

    pub fn sync_data(&self) -> io::Result<()> {
        self.sync_all()
    }

    /// Doesn't sync the real file. No test cuts the real power, and it takes long.
    pub fn sync_all(&self) -> io::Result<()> {
        let Some((seen, mut state)) = self.lock() else {
            return self.real.sync_all();
        };
        let result = state.start(Kind::Other, "sync", &seen.path);
        state.events.push(match (seen.file, &result) {
            (Some(file), Ok(())) => Event::Sync(file),
            (Some(file), Err(_)) => Event::FailedSync(file),
            (None, Ok(())) => Event::SyncDir(seen.path.clone()),
            (None, Err(_)) => return result,
        });
        result
    }

    fn lock(&self) -> Option<(&Seen, MutexGuard<'_, State>)> {
        let seen = self.seen.as_ref()?;
        Some((seen, seen.disk.state()))
    }

    fn start(&self, kind: Kind, what: &str) -> io::Result<()> {
        match self.lock() {
            Some((seen, mut state)) => state.start(kind, what, &seen.path),
            None => Ok(()),
        }
    }
}

impl Write for &File {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some((seen, mut state)) = self.lock() else {
            return (&self.real).write(bytes);
        };
        let failed = state.start(Kind::Write, "write", &seen.path).err();
        // A write that fails can have done a part of its work.
        let done = if failed.is_some() {
            bytes.len() / 2
        } else {
            bytes.len()
        };
        let at = match seen.append {
            true => self.real.metadata()?.len(),
            false => (&self.real).stream_position()?,
        };
        (&self.real).write_all(&bytes[..done])?;
        state.events.push(Event::Write {
            file: seen.file.unwrap(),
            at: at as usize,
            bytes: bytes[..done].to_vec(),
        });
        failed.map_or(Ok(done), Err)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Write for File {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        (&*self).write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Read for &File {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.start(Kind::Read, "read")?;
        (&self.real).read(buf)
    }
}

impl Read for File {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self).read(buf)
    }
}

impl Seek for File {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        self.real.seek(to)
    }
}

pub fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    file.start(Kind::Read, "read")?;
    std::os::unix::fs::FileExt::read_exact_at(&file.real, buf, offset)
}

/// Counts as an operation only if it reads something, because what the system has in memory differs
/// from run to run.
pub fn read_if_in_memory(file: &File, buf: &mut [u8], offset: u64) -> bool {
    super::cached::read_if_in_memory(&file.real, buf, offset)
        && file.start(Kind::Read, "read").is_ok()
}

#[derive(Default)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    append: bool,
    create: bool,
    create_new: bool,
    truncate: bool,
}

macro_rules! option {
    ($($name:ident)*) => {
        $(pub fn $name(&mut self, on: bool) -> &mut OpenOptions {
            self.$name = on;
            self
        })*
    };
}

impl OpenOptions {
    pub fn new() -> OpenOptions {
        OpenOptions::default()
    }

    option!(read write append create create_new truncate);

    pub fn open(&self, path: impl AsRef<Path>) -> io::Result<File> {
        let path = path.as_ref();
        let open = || {
            real::OpenOptions::new()
                .read(self.read)
                .write(self.write)
                .append(self.append)
                .create(self.create)
                .create_new(self.create_new)
                .truncate(self.truncate)
                .open(path)
        };
        let Some(disk) = disk_of(path) else {
            return Ok(File {
                real: open()?,
                seen: None,
            });
        };
        let mut state = disk.state();
        let is_new = !path.exists();
        let creates = is_new && (self.create || self.create_new);
        let kind = if creates { Kind::Write } else { Kind::Read };
        state.start(kind, "open", path)?;
        let real = open()?;
        let file = if creates {
            Some(state.name(path, None))
        } else {
            state.names.get(path).copied()
        };
        if self.truncate && !creates {
            let file = file.unwrap();
            state.events.push(Event::SetLen { file, len: 0 });
        }
        drop(state);
        Ok(File {
            real,
            seen: Some(Seen {
                disk,
                path: path.to_path_buf(),
                file,
                append: self.append,
            }),
        })
    }
}

/// Runs `change` as one operation, and notes the event if it worked.
fn change(
    path: &Path,
    kind: Kind,
    what: &str,
    change: impl FnOnce() -> io::Result<()>,
    note: impl FnOnce(&mut State),
) -> io::Result<()> {
    let Some(disk) = disk_of(path) else {
        return change();
    };
    let mut state = disk.state();
    state.start(kind, what, path)?;
    change()?;
    note(&mut state);
    Ok(())
}

pub fn free_space(dir: &Path) -> Option<u64> {
    let Some(disk) = disk_of(dir) else {
        return super::space::free_space(dir);
    };
    let Some(size) = disk.state().size else {
        return super::space::free_space(dir);
    };
    Some(size.saturating_sub(used_space(&disk.root)))
}

fn used_space(dir: &Path) -> u64 {
    let entries = real::read_dir(dir).unwrap().map(|entry| entry.unwrap());
    let used = entries.map(|entry| match entry.path().is_dir() {
        true => used_space(&entry.path()),
        // Copies for tests, see `Table::delete_when_unused`.
        false if entry.path().extension().is_some_and(|e| e == "deleted") => 0,
        // It can be deleted at any time.
        false => entry.metadata().map_or(0, |file| file.len()),
    });
    used.sum()
}

pub fn rename(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let (from, to) = (from.as_ref(), to.as_ref());
    change(
        from,
        Kind::Other,
        "rename",
        || real::rename(from, to),
        |state| {
            if to.is_dir() {
                move_all(&mut state.names, from, to);
                state.events.push(Event::MoveDir {
                    from: from.to_path_buf(),
                    to: to.to_path_buf(),
                });
            } else {
                state.name(to, Some(from));
            }
        },
    )
}

pub fn hard_link(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<()> {
    let (from, to) = (from.as_ref(), to.as_ref());
    change(
        to,
        Kind::Write,
        "link",
        || real::hard_link(from, to),
        |state| {
            let file = state.names[from];
            state.names.insert(to.to_path_buf(), file);
            state.events.push(Event::Name {
                path: to.to_path_buf(),
                file,
                from: None,
            });
        },
    )
}

pub fn remove_file(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    change(
        path,
        Kind::Other,
        "remove",
        || real::remove_file(path),
        |state| {
            state.names.remove(path);
            state.events.push(Event::Remove(path.to_path_buf()));
        },
    )
}

pub fn create_dir(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    change(
        path,
        Kind::Write,
        "create folder",
        || real::create_dir(path),
        |state| state.events.push(Event::CreateDir(path.to_path_buf())),
    )
}

pub fn create_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    if path.exists() || disk_of(path).is_none() {
        return real::create_dir_all(path);
    }
    create_dir_all(parent(path))?;
    create_dir(path)
}

/// As one operation. What a power loss leaves of the folder is not worked out.
pub fn remove_dir_all(path: impl AsRef<Path>) -> io::Result<()> {
    let path = path.as_ref();
    let remove = || real::remove_dir_all(path);
    change(path, Kind::Other, "remove folder", remove, |_| {})
}

fn start_read(path: &Path, what: &str) -> io::Result<()> {
    match disk_of(path) {
        Some(disk) => disk.state().start(Kind::Read, what, path),
        None => Ok(()),
    }
}

pub fn read_dir(path: impl AsRef<Path>) -> io::Result<ReadDir> {
    start_read(path.as_ref(), "list")?;
    real::read_dir(path)
}

pub fn metadata(path: impl AsRef<Path>) -> io::Result<Metadata> {
    start_read(path.as_ref(), "metadata")?;
    real::metadata(path)
}

pub fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    start_read(path.as_ref(), "read")?;
    real::read(path)
}

pub fn write(path: impl AsRef<Path>, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    File::create(path)?.write_all(bytes.as_ref())
}

pub fn copy(from: impl AsRef<Path>, to: impl AsRef<Path>) -> io::Result<u64> {
    let bytes = read(from)?;
    write(to, &bytes)?;
    Ok(bytes.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;

    #[test]
    fn a_failed_write_never_comes_back_over_a_later_one_that_was_synced() {
        let dir = tempfile::tempdir().unwrap();
        let disk = Disk::watch(dir.path());
        let path = dir.path().join("new/folder/f");
        create_dir_all(path.parent().unwrap()).unwrap();
        let mut file = File::create(&path).unwrap();
        for folder in ["", "new", "new/folder"] {
            File::open(dir.path().join(folder))
                .unwrap()
                .sync_all()
                .unwrap();
        }
        file.write_all(b"bad and long").unwrap();
        disk.fail_after(0, Failures::Once);
        file.sync_all().unwrap_err();
        disk.repair();
        file.set_len(4).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        file.write_all(b"good").unwrap();
        file.sync_all().unwrap();
        for seed in 0..100 {
            let left = tempfile::tempdir().unwrap();
            let mut rng = StdRng::seed_from_u64(seed);
            disk.lose_power(disk.events(), Some(&mut rng), left.path());
            let found = real::read(left.path().join("new/folder/f")).unwrap();
            assert_eq!(found, b"good");
        }
    }
}
