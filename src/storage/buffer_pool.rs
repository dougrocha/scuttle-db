use std::{collections::HashMap, path::PathBuf};

use miette::{Result, miette};

use crate::storage::{
    page::{Page, PageId, PageType},
    store::{DiskStore, MemStore, Store},
    wal::MAX_NAME_LEN,
};

/// Pages cached by default: 128 MB of 8 KB pages, the same as Postgres' `shared_buffers`.
pub const DEFAULT_CACHE_PAGES: usize = 16_384;

/// How far a page's usage count can climb. A page used this often survives this many
/// sweeps of the clock hand without being used again (Postgres uses the same cap).
const MAX_USAGE: u8 = 5;

/// Caches table pages in memory, and groups their changes into transactions.
///
/// The pool reads a page from its [`Store`] once and serves it from memory after that.
/// Changes stay in the cache until [`BufferPool::commit`] hands them to the store, which
/// makes them permanent all at once, or [`BufferPool::rollback`] throws them away. Nothing
/// writes a changed page to its file in between, so a page of an open transaction is never
/// where a crash or another transaction can see it.
///
/// On disk the cache holds at most `capacity` pages. When it is full, a "clock sweep"
/// picks the page to evict: a hand walks the slots, lowering each page's usage count,
/// and evicts the first page whose count is already zero. Pages used often keep a high
/// count and survive, while a page read once by a big scan goes on the next pass. A changed
/// page that is evicted is spilled: the store keeps it for the transaction to read back.
///
/// Nothing evicts a page while someone holds a reference to it, because evicting needs
/// `&mut self` and the borrow checker forbids that while a `&Page` from this pool is alive.
/// C databases need a pin count per page for this.
#[derive(Debug)]
pub struct BufferPool {
    /// Cached pages. A page keeps its slot until it is evicted.
    frames: Vec<Option<Frame>>,

    /// Which slot holds each cached page, per table.
    slots: HashMap<String, HashMap<PageId, usize>>,

    /// Slots emptied by an eviction, a rollback or [`BufferPool::drop_table`], used before
    /// evicting anything.
    free_slots: Vec<usize>,

    /// Slots made dirty since the last commit, so a commit doesn't have to check every slot.
    /// May hold slots that were since evicted or reused; the commit skips those.
    dirty_slots: Vec<usize>,

    /// Where the clock sweep resumes.
    hand: usize,

    /// Most pages cached at once. `None` when in memory, where an evicted page would be
    /// lost because there is no file to write it to.
    capacity: Option<usize>,

    /// Pages per table, see [`BufferPool::page_count`].
    page_counts: HashMap<String, PageId>,

    /// The page count of each table the open transaction added pages to, as it was before.
    counts_before: HashMap<String, PageId>,

    store: Store,

    stats: CacheStats,

    /// Pages made dirty or allocated so far, see [`BufferPool::changes`].
    changes: u64,
}

#[derive(Debug)]
struct Frame {
    table_name: String,
    page_id: PageId,
    page: Page,
    usage: u8,

    /// Changed since the last commit.
    dirty: bool,
}

/// How many page requests the cache answered from memory and how many it read from disk.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    pub hits: u64,
    pub reads: u64,
}

impl BufferPool {
    /// Opens the pool over the files in `data_directory`, caching at most `pages` pages
    /// (at least one).
    ///
    /// Locks the directory, then finishes whatever the last run left: every committed
    /// transaction that hadn't reached the data files does now.
    ///
    /// # Errors
    ///
    /// Fails if another process has the directory open, or its log can't be read.
    pub fn open(data_directory: impl Into<PathBuf>, pages: usize) -> Result<Self> {
        let store = Store::Disk(DiskStore::open(data_directory.into())?);
        Ok(Self::new(store, Some(pages.max(1))))
    }

    /// A pool that keeps every page in memory and never touches the disk.
    pub fn in_memory() -> Self {
        Self::new(Store::Memory(MemStore::default()), None)
    }

    fn new(store: Store, capacity: Option<usize>) -> Self {
        Self {
            frames: Vec::new(),
            slots: HashMap::new(),
            free_slots: Vec::new(),
            dirty_slots: Vec::new(),
            hand: 0,
            capacity,
            page_counts: HashMap::new(),
            counts_before: HashMap::new(),
            store,
            stats: CacheStats::default(),
            changes: 0,
        }
    }

    /// Makes every change since the last commit permanent, waiting for the disk to have it
    /// if `sync`. Does nothing if nothing changed.
    ///
    /// If this fails the pool can't be used again, because what reached the disk is
    /// unknown. Reopening it finds out.
    pub(crate) fn commit(&mut self, sync: bool) -> Result<()> {
        let dirty = self.dirty_frames();
        let pages: Vec<_> = dirty
            .iter()
            .map(|&slot| {
                let frame = self.frames[slot].as_ref().expect("dirty slots are full");
                (frame.table_name.as_str(), frame.page_id, &frame.page)
            })
            .collect();
        self.store.commit(&pages, sync)?;

        for slot in dirty {
            self.frame_mut(slot).dirty = false;
        }
        self.dirty_slots.clear();
        self.counts_before.clear();
        Ok(())
    }

    /// The slots of the changed pages, in file and page order, so each file is written
    /// front to back.
    fn dirty_frames(&self) -> Vec<usize> {
        let mut dirty: Vec<usize> = self
            .dirty_slots
            .iter()
            .copied()
            .filter(|&slot| self.frames[slot].as_ref().is_some_and(|frame| frame.dirty))
            .collect();
        dirty.sort_by(|&a, &b| {
            let (a, b) = (self.frame(a), self.frame(b));
            (&a.table_name, a.page_id).cmp(&(&b.table_name, b.page_id))
        });

        // A slot evicted and filled again with another dirty page is listed twice
        dirty.dedup();
        dirty
    }

    /// Undoes every change since the last commit: changed pages go back to what they were,
    /// and pages allocated since are gone.
    pub(crate) fn rollback(&mut self) -> Result<()> {
        let spilled = self.store.rollback()?;

        let dirty: Vec<(String, PageId)> = self
            .dirty_frames()
            .into_iter()
            .map(|slot| {
                let frame = self.frame(slot);
                (frame.table_name.clone(), frame.page_id)
            })
            .collect();
        // A page read back from a spill is clean, but it isn't committed either
        for (table_name, page_id) in dirty.into_iter().chain(spilled) {
            self.evict(&table_name, page_id);
        }
        self.dirty_slots.clear();

        for (table_name, count) in self.counts_before.drain() {
            self.page_counts.insert(table_name, count);
        }
        Ok(())
    }

    /// Moves every committed page into its data file and empties the log. Only between
    /// transactions.
    #[cfg_attr(not(test), expect(dead_code, reason = "the transaction work calls it"))]
    pub(crate) fn checkpoint(&mut self) -> Result<()> {
        self.store.checkpoint()
    }

    /// How many times a page was changed or added. A statement that leaves it as it was
    /// changed nothing.
    #[cfg_attr(not(test), expect(dead_code, reason = "the transaction work calls it"))]
    pub(crate) fn changes(&self) -> u64 {
        self.changes
    }

    /// Whether `pages` pages fit in the cache at once. They always do in memory.
    pub(crate) fn fits(&self, pages: usize) -> bool {
        self.capacity.is_none_or(|capacity| pages <= capacity)
    }

    /// Requests answered so far. Read it before and after something to see what it cost.
    pub fn stats(&self) -> CacheStats {
        self.stats
    }

    /// A page to read, loaded from its file the first time.
    pub fn get_page(&mut self, table_name: &str, page_id: PageId) -> Result<&Page> {
        let slot = self.load(table_name, page_id)?;
        Ok(&self.frame(slot).page)
    }

    /// A page to change. It is marked dirty here, so the change is part of the next
    /// [`BufferPool::commit`] and can't be lost by a caller forgetting to say so.
    pub(crate) fn get_page_mut(&mut self, table_name: &str, page_id: PageId) -> Result<&mut Page> {
        let slot = self.load(table_name, page_id)?;
        self.changes += 1;
        self.mark_dirty(slot);
        Ok(&mut self.frame_mut(slot).page)
    }

    /// The slot holding the page, reading it from its file if it isn't cached.
    fn load(&mut self, table_name: &str, page_id: PageId) -> Result<usize> {
        self.store.check()?;
        if let Some(&slot) = self
            .slots
            .get(table_name)
            .and_then(|pages| pages.get(&page_id))
        {
            self.stats.hits += 1;
            let frame = self.frame_mut(slot);
            frame.usage = (frame.usage + 1).min(MAX_USAGE);
            return Ok(slot);
        }

        let page = self.store.read(table_name, page_id)?;
        self.stats.reads += 1;
        self.insert(table_name, page_id, page, false)
    }

    /// Puts a page in a free slot, evicting another page if the cache is full.
    fn insert(
        &mut self,
        table_name: &str,
        page_id: PageId,
        page: Page,
        dirty: bool,
    ) -> Result<usize> {
        let slot = self.free_slot()?;
        let frame = Frame {
            table_name: table_name.to_string(),
            page_id,
            page,
            usage: 1,
            dirty,
        };
        if slot == self.frames.len() {
            self.frames.push(Some(frame));
        } else {
            self.frames[slot] = Some(frame);
        }
        if dirty {
            self.dirty_slots.push(slot);
        }

        self.slots
            .entry(table_name.to_string())
            .or_default()
            .insert(page_id, slot);
        Ok(slot)
    }

    /// An empty slot: one freed by a drop or a rollback, a new one while under capacity, or
    /// else the slot of the page the clock sweep evicts.
    fn free_slot(&mut self) -> Result<usize> {
        if let Some(slot) = self.free_slots.pop() {
            return Ok(slot);
        }
        if self
            .capacity
            .is_none_or(|capacity| self.frames.len() < capacity)
        {
            return Ok(self.frames.len());
        }

        loop {
            let slot = self.hand;
            self.hand = (self.hand + 1) % self.frames.len();

            let frame = self.frame_mut(slot);
            if frame.usage > 0 {
                frame.usage -= 1;
                continue;
            }

            let frame = self.frames[slot]
                .as_ref()
                .expect("only full slots are swept");
            if frame.dirty {
                self.store
                    .spill(&frame.table_name, frame.page_id, &frame.page)?;
            }
            let frame = self.frames[slot].take().expect("only full slots are swept");
            if let Some(pages) = self.slots.get_mut(&frame.table_name) {
                pages.remove(&frame.page_id);
            }
            return Ok(slot);
        }
    }

    fn mark_dirty(&mut self, slot: usize) {
        if !self.frame(slot).dirty {
            self.frame_mut(slot).dirty = true;
            self.dirty_slots.push(slot);
        }
    }

    /// Drops a page from the cache without keeping its changes.
    fn evict(&mut self, table_name: &str, page_id: PageId) {
        let slot = self
            .slots
            .get_mut(table_name)
            .and_then(|pages| pages.remove(&page_id));
        if let Some(slot) = slot {
            self.frames[slot] = None;
            self.free_slots.push(slot);
        }
    }

    fn frame(&self, slot: usize) -> &Frame {
        self.frames[slot]
            .as_ref()
            .expect("slots only point at full frames")
    }

    fn frame_mut(&mut self, slot: usize) -> &mut Frame {
        self.frames[slot]
            .as_mut()
            .expect("slots only point at full frames")
    }

    /// Number of pages the table has, counting pages created but not yet written to disk.
    ///
    /// Seeded from the size of the table file the first time it is asked for, then kept
    /// up to date by [`BufferPool::allocate_page`], which is the only place pages are created.
    pub fn page_count(&mut self, table_name: &str) -> PageId {
        if let Some(&count) = self.page_counts.get(table_name) {
            return count;
        }

        let on_disk = self.store.file_pages(table_name);
        self.page_counts.insert(table_name.to_string(), on_disk);
        on_disk
    }

    /// Returns a page with room for a tuple of `size` bytes, marked dirty because the
    /// caller is about to add the tuple.
    ///
    /// Tables are append-only: only the last page is considered, and a new page is
    /// added when it is full. Space freed by DELETE is never reused.
    pub(crate) fn get_free_page(&mut self, table_name: &str, size: usize) -> Result<&mut Page> {
        let page_count = self.page_count(table_name);

        if let Some(last_page_id) = page_count.checked_sub(1)
            && self.get_page(table_name, last_page_id)?.has_room_for(size)
        {
            return self.get_page_mut(table_name, last_page_id);
        }

        if !Page::new(page_count, PageType::Table).has_room_for(size) {
            return Err(miette!("A tuple of {size} bytes does not fit in a page."));
        }

        let page_id = self.allocate_page(table_name, PageType::Table)?;
        self.get_page_mut(table_name, page_id)
    }

    /// Adds an empty page to the end of `name`'s file and returns its id. It is written
    /// to the file by the next checkpoint after the transaction commits.
    ///
    /// # Errors
    ///
    /// Fails if `name` is over 255 bytes, which a log frame can't hold.
    pub(crate) fn allocate_page(&mut self, name: &str, page_type: PageType) -> Result<PageId> {
        self.store.check()?;
        if name.len() > MAX_NAME_LEN {
            return Err(miette!(
                "The file name {name} is over {MAX_NAME_LEN} bytes."
            ));
        }
        let page_id = self.page_count(name);
        self.counts_before
            .entry(name.to_string())
            .or_insert(page_id);
        self.changes += 1;
        self.insert(name, page_id, Page::new(page_id, page_type), true)?;
        self.page_counts.insert(name.to_string(), page_id + 1);
        Ok(page_id)
    }

    /// Forgets every page of `table_name` and deletes its file, if it has one.
    ///
    /// Call it between transactions, after the commit that dropped the table: it leaves
    /// nothing to roll back to.
    pub(crate) fn drop_table(&mut self, table_name: &str) -> Result<()> {
        self.store.check()?;
        for (_, slot) in self.slots.remove(table_name).unwrap_or_default() {
            self.frames[slot] = None;
            self.free_slots.push(slot);
        }
        self.page_counts.remove(table_name);
        self.counts_before.remove(table_name);
        self.store.forget(table_name)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{self, File},
        path::Path,
    };

    use super::*;
    use crate::{core::serialization::Serializable, storage::page::PageHeader};

    /// A fresh directory in the system temp directory, removed on drop.
    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("scuttle-pool-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }

        fn wal_len(&self) -> u64 {
            fs::metadata(self.0.join("wal")).unwrap().len()
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// The size of the log's header, and of a frame holding a page of the file `name`.
    const HEADER: u64 = 32;
    fn frame_len(name: &str) -> u64 {
        (24 + name.len() + Page::SIZE) as u64
    }

    const FILES: [&str; 2] = ["a", "b.index"];

    fn disk(pool: &mut BufferPool) -> &mut DiskStore {
        match &mut pool.store {
            Store::Disk(disk) => disk,
            Store::Memory(_) => panic!("not a disk pool"),
        }
    }

    /// Adds an item to a page of `file`, adding the page first if it is the next one.
    fn put(pool: &mut BufferPool, file: &str, page_id: PageId, byte: u8) {
        if page_id == pool.page_count(file) {
            pool.allocate_page(file, PageType::Table).unwrap();
        }
        pool.get_page_mut(file, page_id)
            .unwrap()
            .add_data(&[byte; 100])
            .unwrap();
    }

    /// A transaction's worth of changes: three pages, one of them new.
    fn round(pool: &mut BufferPool, n: u8) {
        put(pool, "a", 0, n);
        let next = pool.page_count("a");
        put(pool, "a", next, n);
        put(pool, "b.index", 0, n);
    }

    /// A checksum of every page of both files.
    fn snapshot(pool: &mut BufferPool) -> Vec<(&'static str, PageId, u32)> {
        let mut all = Vec::new();
        for file in FILES {
            for page_id in 0..pool.page_count(file) {
                let page = pool.get_page(file, page_id).unwrap();
                all.push((file, page_id, crc32fast::hash(&page.to_bytes())));
            }
        }
        all
    }

    /// Commits `rounds` rounds, one transaction each, and returns the pool and its pages.
    fn committed(
        dir: &TempDir,
        pages: usize,
        rounds: u8,
    ) -> (BufferPool, Vec<(&'static str, PageId, u32)>) {
        let mut pool = BufferPool::open(dir.path(), pages).unwrap();
        for n in 0..rounds {
            round(&mut pool, n);
            pool.commit(true).unwrap();
        }
        let pages = snapshot(&mut pool);
        (pool, pages)
    }

    /// Changes six pages and adds two, so a pool holding two spills most of them.
    fn change_a_lot(pool: &mut BufferPool) {
        for page_id in 0..4 {
            put(pool, "a", page_id, 99);
        }
        put(pool, "a", 4, 99);
        put(pool, "a", 5, 99);
        put(pool, "b.index", 0, 99);
    }

    /// Fills `pages` pages of `t`, each with one item holding its own page number.
    fn fill(pool: &mut BufferPool, pages: u8) {
        for n in 0..pages {
            // Bigger than half a page, so every item starts a new page
            let item = vec![n; Page::SIZE / 2 + 1];
            pool.get_free_page("t", item.len())
                .unwrap()
                .add_data(&item)
                .unwrap();
        }
    }

    fn first_byte(pool: &mut BufferPool, page_id: PageId) -> u8 {
        let page = pool.get_page("t", page_id).unwrap();
        let pointer = page.item_pointers().next().unwrap();
        page.data[pointer.offset as usize - PageHeader::SIZE]
    }

    fn assert_rollback_restores(pool: &mut BufferPool) {
        for n in 0..3 {
            round(pool, n);
            pool.commit(false).unwrap();
        }
        let before = snapshot(pool);
        let counts = (pool.page_count("a"), pool.page_count("b.index"));

        change_a_lot(pool);
        assert_ne!(snapshot(pool), before);
        pool.rollback().unwrap();
        assert_eq!(snapshot(pool), before);
        assert_eq!(counts, (pool.page_count("a"), pool.page_count("b.index")));

        // The pool carries on from the commit, and a new page gets the id the lost one had
        put(pool, "a", counts.0, 7);
        pool.commit(false).unwrap();
        pool.rollback().unwrap();
        assert_eq!(pool.page_count("a"), counts.0 + 1);
    }

    #[test]
    fn test_a_full_pool_evicts_and_keeps_changed_pages() {
        let dir = TempDir::new("evict");
        let mut pool = BufferPool::open(dir.path(), 2).unwrap();
        fill(&mut pool, 6);

        // Only two pages fit, so the other four were spilled when evicted
        assert!(pool.frames.len() <= 2);
        for page_id in 0..6 {
            assert_eq!(first_byte(&mut pool, page_id), page_id as u8);
        }
        assert!(pool.stats().reads >= 4, "{:?}", pool.stats());

        pool.commit(false).unwrap();
        for page_id in 0..6 {
            assert_eq!(first_byte(&mut pool, page_id), page_id as u8);
        }
    }

    #[test]
    fn test_pages_used_often_outlive_pages_read_once() {
        let dir = TempDir::new("clock");
        let mut pool = BufferPool::open(dir.path(), 3).unwrap();
        fill(&mut pool, 8);
        pool.commit(false).unwrap();

        // Page 0 is used five times, then more pages than the pool holds are read once each.
        // Without usage counts, page 0 would be the oldest page and go first.
        for _ in 0..5 {
            first_byte(&mut pool, 0);
        }
        for page_id in 1..5 {
            first_byte(&mut pool, page_id);
        }

        let before = pool.stats();
        first_byte(&mut pool, 0);
        assert_eq!(pool.stats().hits, before.hits + 1, "page 0 was evicted");
    }

    #[test]
    fn test_rollback_restores_pages_and_counts_after_spills() {
        let dir = TempDir::new("rollback");
        let mut pool = BufferPool::open(dir.path(), 2).unwrap();
        assert_rollback_restores(&mut pool);
    }

    #[test]
    fn test_rollback_cuts_the_spilled_frames_from_the_log() {
        let dir = TempDir::new("rollback-log");
        let (mut pool, before) = committed(&dir, 2, 3);
        let len = dir.wal_len();

        change_a_lot(&mut pool);
        assert!(dir.wal_len() > len);
        pool.rollback().unwrap();
        assert_eq!(dir.wal_len(), len);
        assert_eq!(snapshot(&mut pool), before);

        // The next commit chains on from the cut, so a reopen reads it
        round(&mut pool, 3);
        pool.commit(true).unwrap();
        let after = snapshot(&mut pool);
        drop(pool);
        assert_eq!(
            snapshot(&mut BufferPool::open(dir.path(), 2).unwrap()),
            after
        );
    }

    #[test]
    fn test_a_page_read_back_from_a_spill_is_rolled_back_too() {
        let dir = TempDir::new("rollback-spilled-read");
        let (mut pool, before) = committed(&dir, 2, 3);

        put(&mut pool, "a", 0, 99);
        let changed = crc32fast::hash(&pool.get_page("a", 0).unwrap().to_bytes());
        // Reading other pages pushes the changed one out
        while !disk(&mut pool).spilled.contains_key("a") {
            for page_id in 1..3 {
                pool.get_page("a", page_id).unwrap();
            }
        }
        // It comes back clean from the log, with the change, though it isn't committed
        let page = pool.get_page("a", 0).unwrap();
        assert_eq!(crc32fast::hash(&page.to_bytes()), changed);
        assert!(pool.dirty_slots.iter().all(|&slot| {
            pool.frames[slot]
                .as_ref()
                .is_none_or(|frame| frame.page_id != 0 || !frame.dirty)
        }));

        pool.rollback().unwrap();
        assert_eq!(snapshot(&mut pool), before);
    }

    #[test]
    fn test_in_memory_pools_commit_and_roll_back_the_same() {
        let mut pool = BufferPool::in_memory();
        assert_rollback_restores(&mut pool);
        assert!(pool.fits(1_000_000));

        pool.drop_table("a").unwrap();
        assert_eq!(pool.page_count("a"), 0);
        assert!(pool.get_page("a", 0).is_err());
    }

    #[test]
    fn test_committed_pages_survive_a_crash_and_a_reopen() {
        let dir = TempDir::new("reopen");
        let (pool, pages) = committed(&dir, 3, 4);
        assert!(dir.wal_len() > HEADER);
        assert!(!dir.path().join("a.table").exists());

        // A crash: nothing checkpointed, so the log is all there is
        drop(pool);
        let mut pool = BufferPool::open(dir.path(), 3).unwrap();
        assert_eq!(snapshot(&mut pool), pages);
        assert_eq!(dir.wal_len(), HEADER);

        // A clean close
        round(&mut pool, 4);
        pool.commit(true).unwrap();
        pool.checkpoint().unwrap();
        let pages = snapshot(&mut pool);
        drop(pool);
        assert_eq!(
            snapshot(&mut BufferPool::open(dir.path(), 3).unwrap()),
            pages
        );
    }

    #[test]
    fn test_a_torn_tail_leaves_the_commit_before_it() {
        let dir = TempDir::new("torn");
        let mut pool = BufferPool::open(dir.path(), 8).unwrap();
        let mut commits = Vec::new();
        for n in 0..3 {
            round(&mut pool, n);
            pool.commit(true).unwrap();
            commits.push((dir.wal_len(), snapshot(&mut pool)));
        }
        drop(pool);
        let log = fs::read(dir.path().join("wal")).unwrap();

        let (end_of_second, second) = &commits[1];
        let (end_of_third, third) = &commits[2];
        let cuts = [
            (end_of_second + 1, second),
            (end_of_second + 30, second),
            (end_of_third - frame_len("b.index") + 10, second),
            (end_of_third - 1, second),
            (*end_of_third, third),
        ];
        for (cut, expected) in cuts {
            // The files a recovery wrote last time would be ahead of this one's log
            let _ = fs::remove_file(dir.path().join("a.table"));
            let _ = fs::remove_file(dir.path().join("b.index"));
            fs::write(dir.path().join("wal"), &log[..cut as usize]).unwrap();

            let mut pool = BufferPool::open(dir.path(), 8).unwrap();
            assert_eq!(&snapshot(&mut pool), expected, "cut at {cut}");
        }
    }

    #[test]
    fn test_uncommitted_spilled_frames_are_ignored_after_a_crash() {
        let dir = TempDir::new("uncommitted");
        let (mut pool, before) = committed(&dir, 2, 3);
        let len = dir.wal_len();

        change_a_lot(&mut pool);
        assert!(dir.wal_len() > len);
        drop(pool);

        let mut pool = BufferPool::open(dir.path(), 2).unwrap();
        assert_eq!(snapshot(&mut pool), before);
    }

    #[test]
    fn test_a_checkpoint_that_stopped_partway_is_done_again() {
        let dir = TempDir::new("checkpoint-crash");
        let (pool, pages) = committed(&dir, 8, 4);
        drop(pool);

        // The checkpoint got as far as a torn page 0 of one file and the start of another
        fs::write(dir.path().join("a.table"), vec![0xAB; Page::SIZE + 100]).unwrap();
        fs::write(dir.path().join("b.index"), [7; 3]).unwrap();

        let mut pool = BufferPool::open(dir.path(), 8).unwrap();
        assert_eq!(snapshot(&mut pool), pages);
    }

    #[test]
    fn test_a_second_open_fails_while_the_first_is_alive() {
        let dir = TempDir::new("lock");
        let pool = BufferPool::open(dir.path(), 4).unwrap();
        let error = BufferPool::open(dir.path(), 4).unwrap_err();
        assert!(error.to_string().contains("another process"), "{error}");

        drop(pool);
        BufferPool::open(dir.path(), 4).unwrap();
    }

    #[test]
    fn test_a_checkpoint_leaves_an_empty_log_and_the_pages_in_their_files() {
        let dir = TempDir::new("checkpoint");
        let (mut pool, _) = committed(&dir, 8, 3);
        pool.checkpoint().unwrap();
        assert_eq!(dir.wal_len(), HEADER);

        for (file, path) in [("a", "a.table"), ("b.index", "b.index")] {
            let bytes = fs::read(dir.path().join(path)).unwrap();
            assert_eq!(bytes.len(), pool.page_count(file) as usize * Page::SIZE);
            for (page_id, chunk) in bytes.chunks(Page::SIZE).enumerate() {
                let page = pool.get_page(file, page_id as PageId).unwrap();
                assert_eq!(chunk, page.to_bytes());
            }
        }
    }

    #[test]
    fn test_a_read_only_transaction_appends_nothing() {
        let dir = TempDir::new("read-only");
        let (mut pool, pages) = committed(&dir, 2, 3);
        let (len, changes) = (dir.wal_len(), pool.changes());

        assert_eq!(snapshot(&mut pool), pages);
        pool.commit(true).unwrap();
        pool.rollback().unwrap();
        assert_eq!((dir.wal_len(), pool.changes()), (len, changes));

        put(&mut pool, "a", 0, 1);
        assert!(pool.changes() > changes);
    }

    #[test]
    fn test_a_commit_past_a_thousand_frames_checkpoints() {
        let dir = TempDir::new("auto-checkpoint");
        let mut pool = BufferPool::open(dir.path(), 4).unwrap();
        pool.allocate_page("a", PageType::Table).unwrap();
        for n in 0..999 {
            pool.get_page_mut("a", 0).unwrap().data[0] = n as u8;
            pool.commit(false).unwrap();
        }
        assert_eq!(dir.wal_len(), HEADER + 999 * frame_len("a"));
        assert!(!dir.path().join("a.table").exists());

        pool.get_page_mut("a", 0).unwrap().data[0] = 0;
        pool.commit(false).unwrap();
        assert_eq!(dir.wal_len(), HEADER);
        assert_eq!(
            fs::metadata(dir.path().join("a.table")).unwrap().len(),
            Page::SIZE as u64
        );
    }

    #[test]
    fn test_a_failed_log_write_poisons_the_pool() {
        let dir = TempDir::new("poison");
        let (mut pool, before) = committed(&dir, 4, 2);

        // A handle opened for reading only, so every write to the log fails
        disk(&mut pool).wal.file = File::open(dir.path().join("wal")).unwrap();
        round(&mut pool, 2);
        assert!(pool.commit(true).is_err());

        assert!(pool.commit(true).is_err());
        assert!(pool.rollback().is_err());
        assert!(pool.checkpoint().is_err());
        assert!(pool.get_page("a", 0).is_err());
        assert!(pool.get_page_mut("a", 0).is_err());
        assert!(pool.allocate_page("a", PageType::Table).is_err());
        assert!(pool.drop_table("a").is_err());

        // Reopening reads the log again and finds only what committed
        drop(pool);
        let mut pool = BufferPool::open(dir.path(), 4).unwrap();
        assert_eq!(snapshot(&mut pool), before);
    }

    #[test]
    fn test_a_file_name_over_255_bytes_is_refused() {
        let dir = TempDir::new("long-name");
        let mut pool = BufferPool::open(dir.path(), 4).unwrap();
        assert!(
            pool.allocate_page(&"x".repeat(256), PageType::Table)
                .is_err()
        );
    }

    #[test]
    fn test_a_dropped_file_does_not_come_back_from_the_log() {
        let dir = TempDir::new("drop");
        let (mut pool, _) = committed(&dir, 4, 2);

        pool.drop_table("a").unwrap();
        assert_eq!(pool.page_count("a"), 0);
        assert!(!dir.path().join("a.table").exists());

        // A table of the same name starts empty, now and after a crash
        put(&mut pool, "a", 0, 5);
        pool.commit(true).unwrap();
        let pages = snapshot(&mut pool);
        assert_eq!(pool.page_count("a"), 1);
        drop(pool);
        let mut pool = BufferPool::open(dir.path(), 4).unwrap();
        assert_eq!(snapshot(&mut pool), pages);
    }
}
