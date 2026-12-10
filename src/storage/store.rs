//! Where the buffer pool's pages live when they are not in its cache: files and a
//! write-ahead log on disk, or a map in memory.
//!
//! Changes reach the store in transactions. A transaction's pages stay in the pool's cache,
//! except those it has to evict, which a disk store appends to the log as unfinished frames.
//! A commit appends the rest and ends with a commit frame, which makes the transaction
//! permanent. The data files change only at a checkpoint, which copies the committed
//! pages from the log into them and empties the log.

use std::{
    collections::HashMap,
    fs::{File, OpenOptions, TryLockError},
    io::{Read, Seek, SeekFrom, Write},
    path::PathBuf,
};

use miette::{IntoDiagnostic, Result, miette};

use crate::{
    core::serialization::Serializable,
    storage::{
        page::{Page, PageId},
        wal::{FrameIndex, Mark, Wal, sync_dir},
    },
};

/// Frames the log may hold before a commit checkpoints: about 8 MB, SQLite's default.
const CHECKPOINT_FRAMES: u64 = 1000;

/// The file that one process at a time holds, to be the only one using the directory.
const LOCK_FILE: &str = "LOCK";

#[derive(Debug)]
pub(super) enum Store {
    Disk(DiskStore),
    Memory(MemStore),
}

impl Store {
    /// Fails if the store can't be used any more. See [`DiskStore::check`].
    pub(super) fn check(&self) -> Result<()> {
        match self {
            Self::Disk(disk) => disk.check(),
            Self::Memory(_) => Ok(()),
        }
    }

    /// The committed version of a page, or the unfinished one the transaction spilled.
    pub(super) fn read(&mut self, file: &str, page_id: PageId) -> Result<Page> {
        match self {
            Self::Disk(disk) => disk.read(file, page_id),
            Self::Memory(memory) => memory.read(file, page_id),
        }
    }

    /// Saves a changed page the pool has no room for, to be read back before the commit.
    pub(super) fn spill(&mut self, file: &str, page_id: PageId, page: &Page) -> Result<()> {
        match self {
            Self::Disk(disk) => disk.spill(file, page_id, page),
            Self::Memory(_) => unreachable!("a pool with no capacity never evicts"),
        }
    }

    /// Makes the transaction permanent: `pages` are everything it changed, in file and page
    /// order, and the spilled pages it needs no newer version of. Does nothing if both are
    /// empty.
    pub(super) fn commit(&mut self, pages: &[(&str, PageId, &Page)], sync: bool) -> Result<()> {
        match self {
            Self::Disk(disk) => disk.commit(pages, sync),
            Self::Memory(memory) => {
                memory.commit(pages);
                Ok(())
            }
        }
    }

    /// Forgets the transaction's spilled pages, and returns which they were.
    pub(super) fn rollback(&mut self) -> Result<Vec<(String, PageId)>> {
        match self {
            Self::Disk(disk) => disk.rollback(),
            Self::Memory(_) => Ok(Vec::new()),
        }
    }

    /// Moves the committed pages into the data files. Only between transactions.
    pub(super) fn checkpoint(&mut self) -> Result<()> {
        match self {
            Self::Disk(disk) => disk.checkpoint(),
            Self::Memory(_) => Ok(()),
        }
    }

    /// Forgets every page of `file` and deletes the file.
    pub(super) fn forget(&mut self, file: &str) -> Result<()> {
        match self {
            Self::Disk(disk) => disk.forget(file),
            Self::Memory(memory) => {
                memory.pages.retain(|(name, _), _| name != file);
                Ok(())
            }
        }
    }

    /// How many pages `file` starts with, before anything allocates more.
    pub(super) fn file_pages(&self, file: &str) -> PageId {
        match self {
            Self::Disk(disk) => disk.file_pages(file),
            Self::Memory(_) => 0,
        }
    }
}

/// Pages kept in files, with a write-ahead log in front of them.
#[derive(Debug)]
pub(super) struct DiskStore {
    dir: PathBuf,

    /// Held until the store is dropped, so no other process opens the directory.
    _lock: File,

    pub(super) wal: Wal,

    /// Each data file, opened once on first use and kept open.
    files: HashMap<String, File>,

    /// The latest committed frame of each page that the data files don't have yet.
    pub(super) committed: FrameIndex,

    /// The frames of the open transaction's evicted pages.
    pub(super) spilled: FrameIndex,

    /// The log as of the last commit, to cut it back to on a rollback.
    mark: Mark,

    /// A data file was created since the directory was last synced.
    created: bool,

    /// A write to the log failed, so what reached the disk is unknown. Only reopening and
    /// reading the log again can tell.
    poisoned: bool,
}

impl DiskStore {
    /// Locks `dir`, and finishes what the last run left: every transaction the log holds a
    /// commit for is moved into the data files.
    ///
    /// # Errors
    ///
    /// Fails if another process has the directory open, or the log can't be read.
    pub(super) fn open(dir: PathBuf) -> Result<Self> {
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(dir.join(LOCK_FILE))
            .into_diagnostic()?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(miette!("database is open in another process"));
            }
            Err(TryLockError::Error(error)) => return Err(error).into_diagnostic(),
        }

        let (wal, committed) = Wal::open(&dir)?;
        let mark = wal.mark();
        let mut store = Self {
            dir,
            _lock: lock,
            wal,
            files: HashMap::new(),
            committed,
            spilled: FrameIndex::new(),
            mark,
            created: false,
            poisoned: false,
        };
        store.checkpoint()?;
        Ok(store)
    }

    /// Fails once the log has failed a write or a sync.
    fn check(&self) -> Result<()> {
        if self.poisoned {
            return Err(miette!(
                "a write to the log failed, so the database must be reopened"
            ));
        }
        Ok(())
    }

    /// Poisons the store if `result` is an error.
    fn poison_on_error<T>(&mut self, result: Result<T>) -> Result<T> {
        self.poisoned |= result.is_err();
        result
    }

    /// The file holding `name`: `<name>.table` for a table. A name with an extension,
    /// such as an index's `users_pkey.index`, is the file name. Table names can't contain a
    /// dot, so the two never clash.
    fn path(&self, name: &str) -> PathBuf {
        if name.contains('.') {
            self.dir.join(name)
        } else {
            self.dir.join(format!("{name}.table"))
        }
    }

    /// The open data file `name`, opening it on first use.
    ///
    /// Reads pass `create: false`, so asking for a page of a file that doesn't exist is an
    /// error instead of leaving an empty file behind.
    fn data_file(&mut self, name: &str, create: bool) -> Result<&mut File> {
        if !self.files.contains_key(name) {
            let path = self.path(name);
            let existed = path.exists();
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(create)
                .truncate(false)
                .open(path)
                .into_diagnostic()?;
            self.created |= create && !existed;
            self.files.insert(name.to_string(), file);
        }
        Ok(self.files.get_mut(name).expect("opened above"))
    }

    fn file_pages(&self, name: &str) -> PageId {
        std::fs::metadata(self.path(name))
            .map_or(0, |meta| (meta.len() / Page::SIZE as u64) as PageId)
    }

    fn read(&mut self, file: &str, page_id: PageId) -> Result<Page> {
        self.check()?;
        let frame = [&self.spilled, &self.committed]
            .into_iter()
            .find_map(|frames| frames.get(file)?.get(&page_id))
            .copied();
        if let Some(offset) = frame {
            return Ok(Page::from_bytes(self.wal.read(offset)?));
        }

        let data_file = self.data_file(file, false)?;
        let mut buffer = [0; Page::SIZE];
        data_file
            .seek(SeekFrom::Start(page_id as u64 * Page::SIZE as u64))
            .into_diagnostic()?;
        data_file.read_exact(&mut buffer).into_diagnostic()?;
        Ok(Page::from_bytes(buffer))
    }

    fn spill(&mut self, file: &str, page_id: PageId, page: &Page) -> Result<()> {
        self.check()?;
        let offset = self.wal.append(file, page_id, page, false);
        let offset = self.poison_on_error(offset)?;
        self.spilled
            .entry(file.to_string())
            .or_default()
            .insert(page_id, offset);
        Ok(())
    }

    fn commit(&mut self, pages: &[(&str, PageId, &Page)], sync: bool) -> Result<()> {
        self.check()?;
        if pages.is_empty() && self.spilled.is_empty() {
            return Ok(());
        }
        let result = self.append_commit(pages, sync);
        let frames = self.poison_on_error(result)?;

        for (file, pages) in self.spilled.drain() {
            self.committed.entry(file).or_default().extend(pages);
        }
        for (file, page_id, offset) in frames {
            self.committed
                .entry(file)
                .or_default()
                .insert(page_id, offset);
        }
        self.mark = self.wal.mark();
        if self.wal.frames() >= CHECKPOINT_FRAMES {
            self.checkpoint()?;
        }
        Ok(())
    }

    /// Appends `pages`, the last one as the commit frame, and syncs. Returns where each
    /// page went.
    fn append_commit(
        &mut self,
        pages: &[(&str, PageId, &Page)],
        sync: bool,
    ) -> Result<Vec<(String, PageId, u64)>> {
        let mut frames = Vec::with_capacity(pages.len().max(1));
        for (n, &(file, page_id, page)) in pages.iter().enumerate() {
            let last = n + 1 == pages.len();
            let offset = self.wal.append(file, page_id, page, last)?;
            frames.push((file.to_string(), page_id, offset));
        }
        if pages.is_empty() {
            // Only evicted pages changed. Writing the last one again, as the commit frame,
            // commits it and every spill before it
            let (file, page_id, offset) = self
                .spilled
                .iter()
                .flat_map(|(file, pages)| {
                    pages
                        .iter()
                        .map(move |(&page_id, &offset)| (file, page_id, offset))
                })
                .max_by_key(|&(_, _, offset)| offset)
                .expect("something was spilled");
            let page = Page::from_bytes(self.wal.read(offset)?);
            let offset = self.wal.append(file, page_id, &page, true)?;
            frames.push((file.clone(), page_id, offset));
        }
        if sync {
            self.wal.sync()?;
        }
        Ok(frames)
    }

    fn rollback(&mut self) -> Result<Vec<(String, PageId)>> {
        self.check()?;
        let result = self.wal.rewind(self.mark);
        self.poison_on_error(result)?;
        Ok(self
            .spilled
            .drain()
            .flat_map(|(file, pages)| {
                pages
                    .into_keys()
                    .map(move |page_id| (file.clone(), page_id))
            })
            .collect())
    }

    fn checkpoint(&mut self) -> Result<()> {
        self.check()?;
        if !self.spilled.is_empty() {
            return Err(miette!("a checkpoint can't run inside a transaction"));
        }
        if self.committed.is_empty() && self.wal.frames() == 0 {
            return Ok(());
        }
        let result = self.write_back();
        self.poison_on_error(result)
    }

    /// Writes the committed pages into their files, in file and page order so each file
    /// grows from the front, then empties the log. If this stops partway, the log still has
    /// every page, and the next time writes the same ones again.
    fn write_back(&mut self) -> Result<()> {
        let mut frames: Vec<(String, PageId, u64)> = self
            .committed
            .iter()
            .flat_map(|(file, pages)| {
                pages
                    .iter()
                    .map(move |(&page_id, &offset)| (file.clone(), page_id, offset))
            })
            .collect();
        frames.sort_unstable();

        let mut written: Vec<&str> = Vec::new();
        for (file, page_id, offset) in &frames {
            let page = self.wal.read(*offset)?;
            let data_file = self.data_file(file, true)?;
            data_file
                .seek(SeekFrom::Start(*page_id as u64 * Page::SIZE as u64))
                .into_diagnostic()?;
            data_file.write_all(&page).into_diagnostic()?;
            if written.last() != Some(&file.as_str()) {
                written.push(file);
            }
        }
        for file in written {
            self.data_file(file, false)?.sync_all().into_diagnostic()?;
        }
        if self.created {
            sync_dir(&self.dir)?;
            self.created = false;
        }

        self.wal.reset()?;
        self.committed.clear();
        self.mark = self.wal.mark();
        Ok(())
    }

    /// Forgets every page of `file` and deletes its data file, if it has one.
    ///
    /// Pages still in the log would bring the file back when the log is replayed, so a
    /// file with some is checkpointed first.
    fn forget(&mut self, file: &str) -> Result<()> {
        if self.committed.contains_key(file) && self.spilled.is_empty() {
            self.checkpoint()?;
        }
        self.committed.remove(file);
        self.spilled.remove(file);
        self.files.remove(file);

        match std::fs::remove_file(self.path(file)) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                Err(error).into_diagnostic()
            }
            _ => Ok(()),
        }
    }
}

/// Committed pages kept in memory, for a database that never touches the disk.
#[derive(Debug, Default)]
pub(super) struct MemStore {
    pages: HashMap<(String, PageId), Box<Page>>,
}

impl MemStore {
    fn read(&self, file: &str, page_id: PageId) -> Result<Page> {
        self.pages
            .get(&(file.to_string(), page_id))
            .map(|page| (**page).clone())
            .ok_or_else(|| miette!("Page {page_id} of {file} is not in memory."))
    }

    fn commit(&mut self, pages: &[(&str, PageId, &Page)]) {
        for &(file, page_id, page) in pages {
            self.pages
                .insert((file.to_string(), page_id), Box::new(page.clone()));
        }
    }
}
