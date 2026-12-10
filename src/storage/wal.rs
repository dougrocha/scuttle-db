//! The write-ahead log: a file of page images, one frame per page, that commits append to.
//!
//! The file starts with a 32 byte header:
//!
//! ```text
//! magic      [u8; 8]  b"SCTLWAL1"
//! page_size  u32
//! version    u32
//! salt       u64      new at every reset, so frames of an older log can't pass for new ones
//! crc        u32      CRC-32 of the 24 bytes above
//! reserved   u32
//! ```
//!
//! Frames follow, each a 24 byte header, the file name and the page:
//!
//! ```text
//! salt       u64      must equal the header's
//! page_id    u32
//! flags      u8       bit 0: the last frame of a committed transaction
//! name_len   u8
//! reserved   u16
//! crc        u32      CRC-32 of the previous frame's crc (the header's for the first),
//!                     the 16 bytes above, the name and the page
//! reserved   u32
//! name       [u8; name_len]
//! page       [u8; 8192]
//! ```
//!
//! Each checksum builds on the one before, so a frame only passes when every frame before
//! it does. Reading stops at the first frame that is short, from another log or damaged.
//! Everything after the last commit frame is dropped. That is a transaction that never
//! finished, or one whose end was torn off by a crash.

use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    hash::{BuildHasher, RandomState},
    io::{BufReader, ErrorKind, Read, Seek, SeekFrom, Write},
    path::Path,
};

use miette::{IntoDiagnostic, Result, miette};

use crate::{
    core::serialization::Serializable,
    storage::page::{Page, PageId},
};

/// The log's file name in the data directory.
const FILE_NAME: &str = "wal";

const MAGIC: &[u8; 8] = b"SCTLWAL1";
const VERSION: u32 = 1;
pub(super) const HEADER_SIZE: u64 = 32;
const FRAME_HEADER_SIZE: usize = 24;

/// Set on the last frame of a committed transaction.
const COMMIT: u8 = 1;

/// The longest file name a frame holds.
pub(super) const MAX_NAME_LEN: usize = u8::MAX as usize;

/// Where each page's latest frame is, as the offset of its page, by file name.
pub(super) type FrameIndex = HashMap<String, HashMap<PageId, u64>>;

/// The log file, and the checksum and length to continue from.
#[derive(Debug)]
pub(super) struct Wal {
    pub(super) file: File,
    salt: u64,

    /// The checksum of the last frame, or of the header while there are none.
    crc: u32,

    /// Where the next frame goes.
    end: u64,

    /// Frames written since the last reset.
    frames: u64,
}

/// A place in the log to go back to: its length and the checksum at that point.
#[derive(Debug, Clone, Copy)]
pub(super) struct Mark {
    end: u64,
    crc: u32,
    frames: u64,
}

impl Wal {
    /// Opens the log in `dir`, creating it if it is missing or its header is damaged.
    ///
    /// Returns the latest frame of every page that a commit covers. Frames after the last
    /// commit are cut off.
    ///
    /// # Errors
    ///
    /// Fails if the log was made for another page size or format version.
    pub(super) fn open(dir: &Path) -> Result<(Self, FrameIndex)> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(FILE_NAME))
            .into_diagnostic()?;

        let mut header = [0; HEADER_SIZE as usize];
        let found = read_full(&mut &file, &mut header)?;
        if !found || &header[..8] != MAGIC || crc32fast::hash(&header[..24]) != u32_at(&header, 24)
        {
            let mut wal = Self {
                file,
                salt: RandomState::new().hash_one(0u8),
                crc: 0,
                end: HEADER_SIZE,
                frames: 0,
            };
            wal.write_header()?;
            sync_dir(dir)?;
            return Ok((wal, FrameIndex::new()));
        }

        let page_size = u32_at(&header, 8);
        if page_size != Page::SIZE as u32 || u32_at(&header, 12) != VERSION {
            return Err(miette!(
                "the log was made for pages of {page_size} bytes and format {}, \
                 not {} bytes and format {VERSION}",
                u32_at(&header, 12),
                Page::SIZE
            ));
        }
        let mut wal = Self {
            file,
            salt: u64::from_le_bytes(header[16..24].try_into().expect("8 bytes")),
            crc: u32_at(&header, 24),
            end: HEADER_SIZE,
            frames: 0,
        };
        let committed = wal.recover()?;
        Ok((wal, committed))
    }

    /// Reads the frames after the header up to the last commit, and cuts off the rest.
    fn recover(&mut self) -> Result<FrameIndex> {
        let mut reader = BufReader::new(&self.file);
        reader
            .seek(SeekFrom::Start(HEADER_SIZE))
            .into_diagnostic()?;

        let mut committed = FrameIndex::new();
        let mut pending = Vec::new();
        let mut last_commit = self.mark();
        let (mut at, mut crc, mut frames) = (HEADER_SIZE, self.crc, 0);
        let mut page = [0; Page::SIZE];
        loop {
            let mut head = [0; FRAME_HEADER_SIZE];
            if !read_full(&mut reader, &mut head)? || head[..8] != self.salt.to_le_bytes() {
                break;
            }
            let mut name = vec![0; head[13] as usize];
            if !read_full(&mut reader, &mut name)? || !read_full(&mut reader, &mut page)? {
                break;
            }
            let frame_crc = chain(crc, &head[..16], &name, &page);
            let Ok(name) = String::from_utf8(name) else {
                break;
            };
            if frame_crc != u32_at(&head, 16) {
                break;
            }

            let page_at = at + FRAME_HEADER_SIZE as u64 + name.len() as u64;
            at = page_at + Page::SIZE as u64;
            (crc, frames) = (frame_crc, frames + 1);
            pending.push((name, u32_at(&head, 8), page_at));
            if head[12] & COMMIT != 0 {
                for (name, page_id, offset) in pending.drain(..) {
                    committed.entry(name).or_default().insert(page_id, offset);
                }
                last_commit = Mark {
                    end: at,
                    crc,
                    frames,
                };
            }
        }
        drop(reader);

        self.rewind(last_commit)?;
        Ok(committed)
    }

    /// Writes a header with the current salt and cuts everything after it.
    fn write_header(&mut self) -> Result<()> {
        let mut header = [0; HEADER_SIZE as usize];
        header[..8].copy_from_slice(MAGIC);
        header[8..12].copy_from_slice(&(Page::SIZE as u32).to_le_bytes());
        header[12..16].copy_from_slice(&VERSION.to_le_bytes());
        header[16..24].copy_from_slice(&self.salt.to_le_bytes());
        let crc = crc32fast::hash(&header[..24]);
        header[24..28].copy_from_slice(&crc.to_le_bytes());

        self.file.seek(SeekFrom::Start(0)).into_diagnostic()?;
        self.file.write_all(&header).into_diagnostic()?;
        self.file.set_len(HEADER_SIZE).into_diagnostic()?;
        self.file.sync_all().into_diagnostic()?;
        (self.crc, self.end, self.frames) = (crc, HEADER_SIZE, 0);
        Ok(())
    }

    /// Empties the log under a new salt, so none of its old frames can be read again.
    pub(super) fn reset(&mut self) -> Result<()> {
        self.salt = self.salt.wrapping_add(1);
        self.write_header()
    }

    /// Appends a frame and returns the offset of its page.
    pub(super) fn append(
        &mut self,
        name: &str,
        page_id: PageId,
        page: &Page,
        commit: bool,
    ) -> Result<u64> {
        let name_len = u8::try_from(name.len())
            .map_err(|_| miette!("the file name {name} is over {MAX_NAME_LEN} bytes"))?;

        let mut frame = Vec::with_capacity(FRAME_HEADER_SIZE + name.len() + Page::SIZE);
        frame.extend_from_slice(&self.salt.to_le_bytes());
        frame.extend_from_slice(&page_id.to_le_bytes());
        frame.push(if commit { COMMIT } else { 0 });
        frame.push(name_len);
        frame.extend_from_slice(&[0; 2]);
        let page = page.to_bytes();
        let crc = chain(self.crc, &frame, name.as_bytes(), &page);
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(&[0; 4]);
        frame.extend_from_slice(name.as_bytes());
        frame.extend_from_slice(&page);

        self.file
            .seek(SeekFrom::Start(self.end))
            .into_diagnostic()?;
        self.file.write_all(&frame).into_diagnostic()?;
        let offset = self.end + FRAME_HEADER_SIZE as u64 + name.len() as u64;
        self.crc = crc;
        self.end += frame.len() as u64;
        self.frames += 1;
        Ok(offset)
    }

    /// The page stored at `offset`, as [`Wal::append`] returned it.
    pub(super) fn read(&mut self, offset: u64) -> Result<[u8; Page::SIZE]> {
        let mut page = [0; Page::SIZE];
        self.file.seek(SeekFrom::Start(offset)).into_diagnostic()?;
        self.file.read_exact(&mut page).into_diagnostic()?;
        Ok(page)
    }

    /// Waits for every frame written so far to reach the disk.
    pub(super) fn sync(&self) -> Result<()> {
        self.file.sync_data().into_diagnostic()
    }

    /// The log as it is now, to [`Wal::rewind`] to.
    pub(super) fn mark(&self) -> Mark {
        Mark {
            end: self.end,
            crc: self.crc,
            frames: self.frames,
        }
    }

    /// Cuts the log back to `mark`.
    pub(super) fn rewind(&mut self, mark: Mark) -> Result<()> {
        if self.file.metadata().into_diagnostic()?.len() != mark.end {
            self.file.set_len(mark.end).into_diagnostic()?;
        }
        (self.crc, self.end, self.frames) = (mark.crc, mark.end, mark.frames);
        Ok(())
    }

    /// Frames in the log.
    pub(super) fn frames(&self) -> u64 {
        self.frames
    }
}

/// Makes the files created in `dir` so far survive a power cut.
#[cfg(unix)]
pub(super) fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)
        .and_then(|dir| dir.sync_all())
        .into_diagnostic()
}

/// Makes the files created in `dir` so far survive a power cut. Only unix can sync a
/// directory.
#[cfg(not(unix))]
pub(super) fn sync_dir(_dir: &Path) -> Result<()> {
    Ok(())
}

/// A frame's checksum: the `previous` one, then the first 16 bytes of its header, its
/// name and its page.
fn chain(previous: u32, head: &[u8], name: &[u8], page: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&previous.to_le_bytes());
    hasher.update(head);
    hasher.update(name);
    hasher.update(page);
    hasher.finalize()
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"))
}

/// Fills `buf`, or returns `false` if the file ends first.
fn read_full(reader: &mut impl Read, buf: &mut [u8]) -> Result<bool> {
    match reader.read_exact(buf) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(error).into_diagnostic(),
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, path::PathBuf};

    use super::*;
    use crate::storage::page::PageType;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("scuttle-wal-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn log(&self) -> PathBuf {
            self.0.join(FILE_NAME)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn page(n: u8) -> Page {
        let mut page = Page::new(n as PageId, PageType::Table);
        page.add_data(&[n; 40]).unwrap();
        page
    }

    /// Appends one transaction of `(file, page id)` frames, and returns the log's length
    /// and what recovery should find once it is committed.
    fn transaction(
        wal: &mut Wal,
        index: &mut FrameIndex,
        pages: &[(&str, PageId)],
    ) -> (u64, FrameIndex) {
        let mut new = Vec::new();
        for (n, &(file, page_id)) in pages.iter().enumerate() {
            let offset = wal
                .append(file, page_id, &page(page_id as u8), n + 1 == pages.len())
                .unwrap();
            new.push((file, page_id, offset));
        }
        for (file, page_id, offset) in new {
            index
                .entry(file.to_string())
                .or_default()
                .insert(page_id, offset);
        }
        (wal.end, index.clone())
    }

    /// Three transactions, as the bytes of the log and what each one leaves committed.
    fn three_transactions(dir: &TempDir) -> (Vec<u8>, Vec<(u64, FrameIndex)>) {
        let (mut wal, _) = Wal::open(&dir.0).unwrap();
        let mut index = FrameIndex::new();
        let commits = vec![
            transaction(&mut wal, &mut index, &[("a", 0), ("b.index", 0)]),
            transaction(&mut wal, &mut index, &[("a", 0), ("a", 1), ("b.index", 1)]),
            transaction(&mut wal, &mut index, &[("a", 1), ("a", 2), ("b.index", 0)]),
        ];
        drop(wal);
        (fs::read(dir.log()).unwrap(), commits)
    }

    #[test]
    fn test_pages_come_back_as_they_were_appended() {
        let dir = TempDir::new("read");
        let (mut wal, _) = Wal::open(&dir.0).unwrap();
        let offset = wal.append("users_pkey.index", 3, &page(7), true).unwrap();
        assert_eq!(wal.read(offset).unwrap(), page(7).to_bytes());
    }

    #[test]
    fn test_a_torn_tail_leaves_the_last_commit_before_it() {
        let dir = TempDir::new("torn");
        let (log, commits) = three_transactions(&dir);
        let (end_of_second, _) = &commits[1];

        // Every byte of every frame header, a stride through the pages, and the places
        // either side of each frame's end
        let mut cuts = vec![0, 1, HEADER_SIZE - 1, HEADER_SIZE, HEADER_SIZE + 1];
        let mut at = HEADER_SIZE;
        while at < log.len() as u64 {
            let name_len = log[at as usize + 13] as u64;
            let frame = FRAME_HEADER_SIZE as u64 + name_len + Page::SIZE as u64;
            cuts.extend(at..at + FRAME_HEADER_SIZE as u64 + name_len + 1);
            cuts.extend((at..at + frame).step_by(509));
            cuts.extend([at + frame - 1, at + frame, at + frame + 1]);
            at += frame;
        }
        assert!(cuts.iter().any(|cut| cut > end_of_second));

        for cut in cuts.into_iter().filter(|&cut| cut <= log.len() as u64) {
            fs::write(dir.log(), &log[..cut as usize]).unwrap();
            let (wal, index) = Wal::open(&dir.0).unwrap();

            let (end, expected) = commits
                .iter()
                .rfind(|(end, _)| *end <= cut)
                .cloned()
                .unwrap_or((HEADER_SIZE, FrameIndex::new()));
            assert_eq!(index, expected, "cut at {cut}");
            assert_eq!(wal.end, end, "cut at {cut}");
            assert_eq!(fs::metadata(dir.log()).unwrap().len(), end, "cut at {cut}");
        }
    }

    #[test]
    fn test_a_damaged_frame_ends_the_log_at_the_commit_before_it() {
        let dir = TempDir::new("damaged");
        let (log, commits) = three_transactions(&dir);
        let (end_of_first, first) = &commits[0];

        // The second frame of the second transaction. Its flags, name and page, and the
        // checksum itself: any of them damaged, the commit after it can't be reached
        let second_frame = *end_of_first as usize + 24 + 1 + Page::SIZE;
        for byte in [0, 8, 12, 13, 16, 19, 24, 24 + 1 + 4000] {
            let mut damaged = log.clone();
            damaged[second_frame + byte] ^= 0x40;
            fs::write(dir.log(), &damaged).unwrap();

            let (wal, index) = Wal::open(&dir.0).unwrap();
            assert_eq!(&index, first, "byte {byte}");
            assert_eq!(wal.end, *end_of_first, "byte {byte}");
        }
    }

    #[test]
    fn test_frames_of_an_older_log_are_not_read_after_a_reset() {
        let dir = TempDir::new("salt");
        let (log, _) = three_transactions(&dir);

        let (mut wal, _) = Wal::open(&dir.0).unwrap();
        wal.reset().unwrap();
        drop(wal);
        // The old frames are back in the file, under the new header
        let mut bytes = fs::read(dir.log()).unwrap();
        bytes.extend_from_slice(&log[HEADER_SIZE as usize..]);
        fs::write(dir.log(), bytes).unwrap();

        let (wal, index) = Wal::open(&dir.0).unwrap();
        assert!(index.is_empty());
        assert_eq!(wal.frames(), 0);
    }

    #[test]
    fn test_a_log_for_other_pages_is_refused_and_a_damaged_header_replaced() {
        let dir = TempDir::new("header");
        drop(Wal::open(&dir.0).unwrap());
        let header = fs::read(dir.log()).unwrap();

        let mut other = header.clone();
        other[8..12].copy_from_slice(&4096u32.to_le_bytes());
        let crc = crc32fast::hash(&other[..24]);
        other[24..28].copy_from_slice(&crc.to_le_bytes());
        fs::write(dir.log(), other).unwrap();
        assert!(Wal::open(&dir.0).is_err());

        let mut damaged = header;
        damaged[3] ^= 1;
        fs::write(dir.log(), damaged).unwrap();
        let (wal, index) = Wal::open(&dir.0).unwrap();
        assert!(index.is_empty());
        assert_eq!(wal.end, HEADER_SIZE);
    }
}
