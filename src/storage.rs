use std::{
    fs::{self, File, Metadata, OpenOptions, Permissions, TryLockError},
    io::{self, BufWriter, Write},
    os::unix::fs::MetadataExt,
    path::Path,
};

use crate::logging::log;

// what journal needs from a file, tests put a broken disk here
pub trait Disk: Send {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()>;
    fn sync(&mut self) -> io::Result<()>;
    fn cut(&mut self, len: u64) -> io::Result<()>;
    // length of the file at path, None = it is not this file anymore
    fn len_at(&self, path: &str) -> io::Result<Option<u64>>;
    fn permissions(&self) -> io::Result<Permissions>;
}

impl Disk for File {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.write_all(bytes)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.sync_data()
    }

    fn cut(&mut self, len: u64) -> io::Result<()> {
        self.set_len(len)
    }

    fn len_at(&self, path: &str) -> io::Result<Option<u64>> {
        Ok(find_at(self, path)?.map(|found| found.len()))
    }

    fn permissions(&self) -> io::Result<Permissions> {
        Ok(self.metadata()?.permissions())
    }
}

// open file lives on after its name is deleted, so writes to it prove nothing.
// None = name is free or belongs to other file
fn find_at(file: &File, path: &str) -> io::Result<Option<Metadata>> {
    let ours = file.metadata()?;
    match fs::metadata(path) {
        Ok(found) if (found.dev(), found.ino()) == (ours.dev(), ours.ino()) => Ok(Some(found)),
        Ok(_) => Ok(None),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub struct LogJurnal {
    file: Box<dyn Disk>,
    len: u64, // bytes of whole lines, a failed write is cut back to here
    broken: bool,
}

impl LogJurnal {
    pub fn open(path: &str) -> io::Result<LogJurnal> {
        let is_new = !Path::new(path).exists();
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        if is_new {
            sync_dir(path)?;
        }

        let len = file.metadata()?.len();
        Ok(LogJurnal::with_disk(Box::new(file), len))
    }

    pub fn with_disk(file: Box<dyn Disk>, len: u64) -> LogJurnal {
        LogJurnal {
            file,
            len,
            broken: false,
        }
    }

    // all events go in one write and one sync, or none of them
    pub fn write(&mut self, events: &[LogJobEvent]) -> io::Result<()> {
        if self.broken {
            return Err(io::Error::other("journal is broken"));
        }

        // line + '\n' in one write, crash can cut only the last line
        let text = encode_lines(events);
        if let Err(e) = self.file.append(text.as_bytes()) {
            // half of a line can be in the file, next line must not glue to it
            if self.file.cut(self.len).is_err() {
                self.broken = true;
            }
            return Err(e);
        }

        // wait till text is really on disk, not in OS cache (power cut safe)
        if let Err(e) = self.file.sync() {
            // nobody knows now if it is on disk or not
            self.broken = true;
            return Err(e);
        }

        self.len += text.len() as u64;
        Ok(())
    }

    // bytes on disk
    pub fn size(&self) -> u64 {
        self.len
    }

    // false = somebody deleted, replaced, cut or edited the file.
    // Edit that keeps the length is not seen
    pub fn is_whole(&self, path: &str) -> io::Result<bool> {
        Ok(self.file.len_at(path)? == Some(self.len))
    }

    pub fn permissions(&self) -> io::Result<Permissions> {
        self.file.permissions()
    }

    // true = file and memory can differ, only a restart (replay) fixes it
    pub fn is_broken(&self) -> bool {
        self.broken
    }
}

// one journal = one server, lock lives as long as the returned file is open.
// Separate file, because rewrite_journal puts a new file in place of the journal
pub fn lock_journal(path: &str) -> io::Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(lock_path(path))?;

    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(io::Error::other("other server already uses it")),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

// lock on a deleted file stops nobody
pub fn is_locked_by(lock: &File, path: &str) -> io::Result<bool> {
    Ok(find_at(lock, &lock_path(path))?.is_some())
}

fn lock_path(path: &str) -> String {
    format!("{path}.lock")
}

// reads all events from journal, oldest first
pub fn load_events(path: &str) -> io::Result<Vec<LogJobEvent>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };

    let complete_len = bytes
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |last_newline| last_newline + 1);

    if complete_len < bytes.len() {
        OpenOptions::new()
            .write(true)
            .open(path)?
            .set_len(complete_len as u64)?;
    }

    let text = std::str::from_utf8(&bytes[..complete_len])
        .map_err(|e| invalid_data(format!("{path}: not valid UTF-8: {e}")))?;

    let mut events = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let event = decode_event(line)
            .map_err(|msg| invalid_data(format!("{path} line {}: {msg}", index + 1)))?;
        events.push(event);
    }

    Ok(events)
}

// swaps journal with new events in one step, after crash u have old file or new, never half.
// Err = old journal is still in place and can be used
pub fn rewrite_journal(
    path: &str,
    permissions: Permissions,
    events: impl Iterator<Item = LogJobEvent>,
) -> io::Result<LogJurnal> {
    let tmp_path = format!("{path}.tmp");

    let written = write_new_journal(&tmp_path, permissions, events).and_then(|journal| {
        // rename is atomic, name points to old or new file.
        // Nothing can return Err after it: old file has no name anymore
        fs::rename(&tmp_path, path)?;
        Ok(journal)
    });
    let mut journal = match written {
        Ok(journal) => journal,
        Err(e) => {
            // disk can be full, give the space back
            let _ = fs::remove_file(&tmp_path);
            return Err(e);
        }
    };

    // rename changes folder, so sync folder too
    if let Err(e) = sync_dir(path) {
        // after a power cut the name can point to the old file again
        log(&format!("cannot sync the folder of {path}: {e}"));
        journal.broken = true;
    }
    Ok(journal)
}

// puts a new journal in place of the one that somebody deleted or changed.
// Their file is not erased, it gets other name, and this name is returned too
pub fn restore_journal(
    path: &str,
    permissions: Permissions,
    events: impl Iterator<Item = LogJobEvent>,
) -> io::Result<(LogJurnal, Option<String>)> {
    let aside = set_aside(path)?;
    match rewrite_journal(path, permissions, events) {
        Ok(journal) => Ok((journal, aside)),
        Err(e) => {
            // file is still in its place, next attempt must not add one more name
            if let Some(name) = aside {
                let _ = fs::remove_file(name);
            }
            Err(e)
        }
    }
}

// second name for the file, so rename over the first one doesn't erase it.
// There is no moment without a file at path. None = nothing to keep
fn set_aside(path: &str) -> io::Result<Option<String>> {
    match fs::metadata(path) {
        Ok(found) if found.len() == 0 => return Ok(None),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
        Ok(_) => {}
    }

    let mut name = format!("{path}.damaged");
    let mut number = 1;
    loop {
        match fs::hard_link(path, &name) {
            Ok(()) => return Ok(Some(name)),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                number += 1;
                name = format!("{path}.damaged.{number}");
            }
            Err(e) => return Err(e),
        }
    }
}

// writes events to the tmp file and pushes it to disk
fn write_new_journal(
    tmp_path: &str,
    permissions: Permissions,
    events: impl Iterator<Item = LogJobEvent>,
) -> io::Result<LogJurnal> {
    // can stay here after a crash
    match fs::remove_file(tmp_path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let file = OpenOptions::new()
        .create_new(true)
        .append(true)
        .open(tmp_path)?;
    file.set_permissions(permissions)?;

    let mut writer = BufWriter::new(&file);
    for event in events {
        writeln!(writer, "{}", encode_event(&event))?;
    }
    writer.flush()?;
    drop(writer);

    file.sync_all()?;
    let len = file.metadata()?.len();
    Ok(LogJurnal::with_disk(Box::new(file), len))
}

// makes a new or renamed file name survive a power cut
fn sync_dir(path: &str) -> io::Result<()> {
    let dir = match Path::new(path).parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    File::open(dir)?.sync_all()
}

pub fn invalid_data(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

pub enum LogJobEvent {
    Add(u64, String),
    Take(u64),
    Confirm(u64),
    Requeue(u64),
    Dead(u64),
    Retry(u64, u64), // dead job goes back to the queue: old id, new id
    Drop(u64),       // dead job is deleted
    LastId(u64),     // last given id, so ids don't start from 1 after rewrite
}

fn encode_lines(events: &[LogJobEvent]) -> String {
    let mut text = String::new();
    for event in events {
        text.push_str(&encode_event(event));
        text.push('\n');
    }
    text
}

pub fn encode_event(event: &LogJobEvent) -> String {
    match event {
        LogJobEvent::Add(job_id, payload) => format!("ADD {} {}", job_id, payload),
        LogJobEvent::Take(job_id) => format!("TAKE {}", job_id),
        LogJobEvent::Confirm(job_id) => format!("CONFIRM {}", job_id),
        LogJobEvent::Requeue(job_id) => format!("REQUEUE {}", job_id),
        LogJobEvent::Dead(job_id) => format!("DEAD {}", job_id),
        LogJobEvent::Retry(job_id, new_id) => format!("RETRY {} {}", job_id, new_id),
        LogJobEvent::Drop(job_id) => format!("DROP {}", job_id),
        LogJobEvent::LastId(job_id) => format!("LAST_ID {}", job_id),
    }
}

pub fn decode_event(line: &str) -> Result<LogJobEvent, String> {
    let trimmed = line.trim();

    let (cmd, arg) = trimmed.split_once(" ").unwrap_or((trimmed, ""));

    match cmd.to_uppercase().as_str() {
        "ADD" => {
            let (id, payload) = arg.split_once(" ").ok_or("ADD expected '<id> <payload>'")?;
            let id = id
                .trim()
                .parse()
                .map_err(|_| format!("bad job id: {}", id))?;
            Ok(LogJobEvent::Add(id, payload.to_string()))
        }
        "TAKE" => Ok(LogJobEvent::Take(parse_id(arg)?)),
        "CONFIRM" => Ok(LogJobEvent::Confirm(parse_id(arg)?)),
        "REQUEUE" => Ok(LogJobEvent::Requeue(parse_id(arg)?)),
        "DEAD" => Ok(LogJobEvent::Dead(parse_id(arg)?)),
        "RETRY" => {
            let (id, new_id) = arg
                .split_once(" ")
                .ok_or("RETRY expected '<id> <new id>'")?;
            Ok(LogJobEvent::Retry(parse_id(id)?, parse_id(new_id)?))
        }
        "DROP" => Ok(LogJobEvent::Drop(parse_id(arg)?)),
        "LAST_ID" => Ok(LogJobEvent::LastId(parse_id(arg)?)),
        other => Err(format!("Unknown command: {}", other)),
    }
}

fn parse_id(arg: &str) -> Result<u64, String> {
    arg.trim()
        .parse()
        .map_err(|_| format!("bad job id: {}", arg))
}

// disk that fails on demand, its bytes stay visible to the test
#[cfg(test)]
pub mod fake_disk {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    pub struct State {
        pub bytes: Vec<u8>,
        pub room: Option<usize>, // free bytes left, None = endless
        pub sync_fails: bool,
        pub cut_fails: bool,
        pub syncs: usize,
    }

    #[derive(Clone, Default)]
    pub struct FakeDisk(pub Arc<Mutex<State>>);

    impl FakeDisk {
        pub fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().bytes.clone()).unwrap()
        }
    }

    impl Disk for FakeDisk {
        fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
            let mut disk = self.0.lock().unwrap();
            let fits = disk.room.unwrap_or(bytes.len()).min(bytes.len());
            disk.bytes.extend_from_slice(&bytes[..fits]);
            if let Some(room) = &mut disk.room {
                *room -= fits;
            }
            if fits < bytes.len() {
                return Err(io::ErrorKind::StorageFull.into());
            }
            Ok(())
        }

        fn sync(&mut self) -> io::Result<()> {
            let mut disk = self.0.lock().unwrap();
            disk.syncs += 1;
            if disk.sync_fails {
                return Err(io::Error::other("sync failed"));
            }
            Ok(())
        }

        fn cut(&mut self, len: u64) -> io::Result<()> {
            let mut disk = self.0.lock().unwrap();
            if disk.cut_fails {
                return Err(io::Error::other("cut failed"));
            }
            disk.bytes.truncate(len as usize);
            Ok(())
        }

        fn len_at(&self, _path: &str) -> io::Result<Option<u64>> {
            Ok(Some(self.0.lock().unwrap().bytes.len() as u64))
        }

        fn permissions(&self) -> io::Result<Permissions> {
            Err(io::ErrorKind::Unsupported.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::fake_disk::FakeDisk;
    use super::*;

    #[test]
    fn half_written_line_is_cut_back_and_the_next_one_is_clean() {
        let disk = FakeDisk::default();
        let mut journal = LogJurnal::with_disk(Box::new(disk.clone()), 0);
        journal
            .write(&[LogJobEvent::Add(1, "a".to_string())])
            .unwrap();

        disk.0.lock().unwrap().room = Some(5);
        let big = [LogJobEvent::Add(2, "bbbbbbbb".to_string())];
        assert_eq!(
            journal.write(&big).unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
        assert!(!journal.is_broken());
        assert_eq!(disk.text(), "ADD 1 a\n");

        disk.0.lock().unwrap().room = None;
        journal
            .write(&[LogJobEvent::Add(2, "c".to_string())])
            .unwrap();
        assert_eq!(disk.text(), "ADD 1 a\nADD 2 c\n");
    }

    #[test]
    fn failed_cut_breaks_the_journal() {
        let disk = FakeDisk::default();
        let mut journal = LogJurnal::with_disk(Box::new(disk.clone()), 0);
        disk.0.lock().unwrap().room = Some(3);
        disk.0.lock().unwrap().cut_fails = true;

        assert!(journal.write(&[LogJobEvent::Take(1)]).is_err());
        assert!(journal.is_broken());

        // disk is fine again, but nothing can be glued to the torn line
        disk.0.lock().unwrap().room = None;
        assert!(journal.write(&[LogJobEvent::Take(1)]).is_err());
        assert_eq!(disk.text(), "TAK");
    }

    #[test]
    fn failed_sync_breaks_the_journal() {
        let disk = FakeDisk::default();
        let mut journal = LogJurnal::with_disk(Box::new(disk.clone()), 0);
        disk.0.lock().unwrap().sync_fails = true;

        assert!(journal.write(&[LogJobEvent::Take(1)]).is_err());
        assert!(journal.is_broken());
    }

    #[test]
    fn reopened_journal_knows_its_length() {
        let path = std::env::temp_dir()
            .join(format!("spindle-{}-reopen.log", std::process::id()))
            .to_string_lossy()
            .into_owned();
        fs::write(&path, "ADD 1 a\n").unwrap();

        assert_eq!(LogJurnal::open(&path).unwrap().len, 8);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn add_is_encoded_with_id_and_payload() {
        let event = LogJobEvent::Add(1, "hello".to_string());

        assert_eq!(encode_event(&event), "ADD 1 hello");
    }

    #[test]
    fn add_keeps_spaces_inside_payload() {
        let event = LogJobEvent::Add(7, "big  hello world".to_string());

        assert_eq!(encode_event(&event), "ADD 7 big  hello world");
    }

    #[test]
    fn take_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::Take(1)), "TAKE 1");
    }

    #[test]
    fn confirm_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::Confirm(2)), "CONFIRM 2");
    }

    #[test]
    fn requeue_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::Requeue(3)), "REQUEUE 3");
    }

    #[test]
    fn dead_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::Dead(4)), "DEAD 4");
    }

    #[test]
    fn last_id_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::LastId(5)), "LAST_ID 5");
    }

    #[test]
    fn last_id_is_decoded() {
        assert!(matches!(
            decode_event("LAST_ID 5"),
            Ok(LogJobEvent::LastId(5))
        ));
        assert!(decode_event("LAST_ID").is_err());
    }

    #[test]
    fn rewrite_puts_new_lines_in_place_and_leaves_no_tmp_file() {
        let path = std::env::temp_dir()
            .join(format!("spindle-{}-rewrite.log", std::process::id()))
            .to_string_lossy()
            .into_owned();
        fs::write(&path, "ADD 1 a\nTAKE 1\nCONFIRM 1\n").unwrap();

        let permissions = fs::metadata(&path).unwrap().permissions();
        let events = [LogJobEvent::LastId(1)].into_iter();
        let mut journal = rewrite_journal(&path, permissions, events).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "LAST_ID 1\n");
        assert_eq!(journal.size(), 10);

        // returned journal writes to the new file
        journal
            .write(&[LogJobEvent::Add(2, "b".to_string())])
            .unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "LAST_ID 1\nADD 2 b\n");
        assert!(!Path::new(&format!("{path}.tmp")).exists());
        let _ = fs::remove_file(&path);
    }

    fn temp_dir(name: &str) -> String {
        let dir = std::env::temp_dir().join(format!("spindle-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir.to_string_lossy().into_owned()
    }

    #[test]
    fn journal_sees_that_its_file_is_deleted_or_changed() {
        let dir = temp_dir("whole");
        let path = format!("{dir}/queue.log");
        let damages: [fn(&str); 5] = [
            |path| fs::remove_file(path).unwrap(),
            |path| fs::rename(path, format!("{path}.1")).unwrap(),
            |path| fs::write(path, "").unwrap(),
            |path| fs::write(path, "ADD 1 a\nTAKE 1\n").unwrap(),
            // same length, but other file
            |path| {
                fs::write(format!("{path}.new"), "ADD 1 b\n").unwrap();
                fs::rename(format!("{path}.new"), path).unwrap();
            },
        ];

        for (n, damage) in damages.iter().enumerate() {
            let _ = fs::remove_file(&path);
            let mut journal = LogJurnal::open(&path).unwrap();
            journal
                .write(&[LogJobEvent::Add(1, "a".to_string())])
                .unwrap();
            assert!(journal.is_whole(&path).unwrap(), "damage {n}");

            damage(&path);
            assert!(!journal.is_whole(&path).unwrap(), "damage {n}");
        }
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn restore_keeps_the_other_file_under_a_new_name() {
        use std::os::unix::fs::PermissionsExt;

        let dir = temp_dir("restore");
        let path = format!("{dir}/queue.log");
        let restore = || {
            let events = [LogJobEvent::LastId(1)].into_iter();
            let (_, aside) = restore_journal(&path, Permissions::from_mode(0o600), events).unwrap();
            assert_eq!(fs::read_to_string(&path).unwrap(), "LAST_ID 1\n");
            aside
        };

        // nothing to keep: no file, then an empty one
        assert_eq!(restore(), None);
        fs::write(&path, "").unwrap();
        assert_eq!(restore(), None);

        fs::write(&path, "first").unwrap();
        assert_eq!(restore(), Some(format!("{path}.damaged")));
        fs::write(&path, "second").unwrap();
        assert_eq!(restore(), Some(format!("{path}.damaged.2")));

        let kept = |name: &str| fs::read_to_string(format!("{path}.{name}")).unwrap();
        assert_eq!(kept("damaged"), "first");
        assert_eq!(kept("damaged.2"), "second");

        // texts of jobs don't become readable for everyone
        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn failed_restore_leaves_everything_as_it_was() {
        let dir = temp_dir("restore-fails");
        let path = format!("{dir}/queue.log");
        fs::write(&path, "other").unwrap();
        let permissions = fs::metadata(&path).unwrap().permissions();
        // folder with this name can't be replaced by a file
        fs::create_dir(format!("{path}.tmp")).unwrap();

        let events = [LogJobEvent::LastId(1)].into_iter();
        assert!(restore_journal(&path, permissions, events).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "other");
        assert!(!Path::new(&format!("{path}.damaged")).exists());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn big_id_is_encoded_in_full() {
        assert_eq!(
            encode_event(&LogJobEvent::Take(u64::MAX)),
            "TAKE 18446744073709551615"
        );
    }

    #[test]
    fn encoded_line_has_no_newline_at_the_end() {
        let line = encode_event(&LogJobEvent::Add(1, "hello".to_string()));

        assert!(!line.ends_with('\n'));
    }

    #[test]
    fn add_is_decoded() {
        assert!(matches!(
            decode_event("ADD 1 hello"),
            Ok(LogJobEvent::Add(1, p)) if p == "hello"
        ));
    }

    #[test]
    fn decoded_add_keeps_spaces_inside_payload() {
        assert!(matches!(
            decode_event("ADD 7 big  hello world"),
            Ok(LogJobEvent::Add(7, p)) if p == "big  hello world"
        ));
    }

    #[test]
    fn take_is_decoded() {
        assert!(matches!(decode_event("TAKE 1"), Ok(LogJobEvent::Take(1))));
    }

    #[test]
    fn confirm_is_decoded() {
        assert!(matches!(
            decode_event("CONFIRM 2"),
            Ok(LogJobEvent::Confirm(2))
        ));
    }

    #[test]
    fn requeue_is_decoded() {
        assert!(matches!(
            decode_event("REQUEUE 3"),
            Ok(LogJobEvent::Requeue(3))
        ));
    }

    #[test]
    fn dead_is_decoded() {
        assert!(matches!(decode_event("DEAD 4"), Ok(LogJobEvent::Dead(4))));
    }

    #[test]
    fn every_event_survives_encode_then_decode() {
        let events = [
            LogJobEvent::Add(1, "hello big world".to_string()),
            LogJobEvent::Take(2),
            LogJobEvent::Confirm(3),
            LogJobEvent::Requeue(4),
            LogJobEvent::Dead(u64::MAX),
            LogJobEvent::LastId(6),
            LogJobEvent::Retry(7, 8),
            LogJobEvent::Drop(9),
        ];

        for event in &events {
            let line = encode_event(event);
            let back = decode_event(&line).expect("own line must decode");

            assert_eq!(encode_event(&back), line);
        }
    }

    #[test]
    fn line_ending_from_the_file_is_ignored() {
        assert!(matches!(
            decode_event("TAKE 1\r\n"),
            Ok(LogJobEvent::Take(1))
        ));
    }

    #[test]
    fn empty_line_is_error() {
        assert!(decode_event("").is_err());
    }

    #[test]
    fn unknown_word_is_error() {
        assert!(decode_event("DELETE 1").is_err());
    }

    #[test]
    fn simple_events_without_id_are_errors() {
        assert!(decode_event("TAKE").is_err());
        assert!(decode_event("CONFIRM").is_err());
        assert!(decode_event("REQUEUE").is_err());
        assert!(decode_event("DEAD").is_err());
        assert!(decode_event("DROP").is_err());
        assert!(decode_event("RETRY 1").is_err());
    }

    #[test]
    fn id_that_is_not_a_number_is_error() {
        assert!(decode_event("TAKE abc").is_err());
        assert!(decode_event("TAKE -1").is_err());
        assert!(decode_event("ADD abc hello").is_err());
    }

    #[test]
    fn id_too_big_for_u64_is_error() {
        assert!(decode_event("TAKE 18446744073709551616").is_err());
    }

    #[test]
    fn garbage_after_id_is_error() {
        assert!(decode_event("TAKE 1 extra").is_err());
    }

    #[test]
    fn add_without_payload_is_error() {
        assert!(decode_event("ADD").is_err());
        assert!(decode_event("ADD 1").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn rewrite_keeps_file_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let path = std::env::temp_dir()
            .join(format!("spindle-{}-mode.log", std::process::id()))
            .to_string_lossy()
            .into_owned();
        fs::write(&path, "ADD 1 a\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();

        let permissions = fs::metadata(&path).unwrap().permissions();
        rewrite_journal(&path, permissions, [LogJobEvent::LastId(1)].into_iter()).unwrap();

        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        let _ = fs::remove_file(&path);
    }
}
