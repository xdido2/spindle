use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::File,
    io, iter,
    ops::Bound,
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    logging::log,
    storage::{
        Disk, LogJobEvent, LogJurnal, invalid_data, is_locked_by, load_events, lock_journal,
        restore_journal, rewrite_journal,
    },
};

// smaller journal is never rewritten while server works
const MIN_COMPACT_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone)]
pub struct Rules {
    pub timeout: Duration, // for one try
    pub max_tries: u32,
    pub max_jobs: usize, // all jobs in memory, set aside ones too
}

impl Default for Rules {
    fn default() -> Rules {
        Rules {
            timeout: Duration::from_secs(30),
            max_tries: 3,
            max_jobs: 1_000_000,
        }
    }
}

struct Job {
    payload: String,
    tries: u32, // also the number of the current try
    state: State,
}

#[derive(Clone, Copy)]
enum State {
    Waiting(u64), // place in the queue
    Taken(Instant),
    Dead, // set aside, no tries left
}

pub struct Queue {
    jobs: HashMap<u64, Job>, // every job by id
    // indexes over jobs, so nothing is searched one by one
    waiting: BTreeMap<u64, u64>,     // place -> id, first is the oldest
    taken: BTreeSet<(Instant, u64)>, // (taken at, id), first expires first
    dead: BTreeSet<u64>,
    next_place: u64,
    next_id: u64, // broker gives id
    rules: Rules,
    log_jurnal: Option<LogJurnal>, // None in tests, only memory
    path: String,
    compact_at: u64,    // size of the journal in bytes
    lock: Option<File>, // held till the queue is dropped
    last_change: u64,   // number of the last change in the journal, from 0 on every start
}

#[derive(Debug, PartialEq)]
pub enum ConfirmResult {
    Confirmed,
    Expired,  // this try is over: time is gone or other worker has the job
    NotFound, // unknown id or there was no such try
}

pub struct Stats {
    pub waiting: usize,
    pub taken: usize,
    pub dead: usize,
    pub journal_bytes: u64,
}

// Need to implement 3 queue commands: add, take, confirm!
impl Queue {
    pub fn new(rules: Rules) -> Queue {
        Queue {
            jobs: HashMap::new(),
            waiting: BTreeMap::new(),
            taken: BTreeSet::new(),
            dead: BTreeSet::new(),
            next_place: 0,
            next_id: 0,
            rules,
            log_jurnal: None,
            path: String::new(),
            compact_at: u64::MAX,
            lock: None,
            last_change: 0,
        }
    }

    #[cfg(test)]
    pub fn with_timeout(timeout: Duration) -> Queue {
        Queue::new(Rules {
            timeout,
            ..Rules::default()
        })
    }

    #[cfg(test)]
    pub fn on_disk(disk: &crate::storage::fake_disk::FakeDisk) -> Queue {
        let mut queue = Queue::new(Rules::default());
        queue.log_jurnal = Some(LogJurnal::with_disk(Arc::new(disk.clone()), 0));
        queue
    }

    pub fn open(path: &str, rules: Rules) -> io::Result<Queue> {
        // before reading: load_events can cut the file that other server writes now
        let lock = lock_journal(path)?;

        let events = load_events(path)?;
        let journal_len = events.len();

        let mut queue = Queue::new(rules);
        for (index, event) in events.into_iter().enumerate() {
            queue
                .apply(event)
                .map_err(|msg| invalid_data(format!("{path} line {}: {msg}", index + 1)))?;
        }

        queue.path = path.to_string();
        queue.lock = Some(lock);
        queue.use_journal(LogJurnal::open(path)?);

        // old history not needed, if state is shorter than journal, rewrite it
        if queue.snapshot().count() < journal_len {
            queue.compact();
        }
        if queue.is_broken() {
            return Err(io::Error::other("cannot save the new journal"));
        }
        Ok(queue)
    }

    // shortest events list that gives same state
    fn snapshot(&self) -> impl Iterator<Item = LogJobEvent> {
        // waiting jobs in queue order, then taken ones, first taken is first again
        let waiting = self.waiting.values();
        let taken = self.taken.iter().map(|(_, id)| id);
        let ids = waiting.chain(taken).chain(&self.dead);

        // ids keep growing even if last jobs are confirmed
        iter::once(LogJobEvent::LastId(self.next_id))
            .chain(ids.flat_map(|id| history(*id, &self.jobs[id])))
    }

    // if it fails, old journal goes on
    fn compact(&mut self) {
        let Some(old) = &self.log_jurnal else {
            return;
        };
        let written = old
            .permissions()
            .and_then(|permissions| rewrite_journal(&self.path, permissions, self.snapshot()));

        match written {
            Ok(journal) => self.use_journal(journal),
            Err(e) => {
                log(&format!("journal {} is not compacted: {e}", self.path));
                self.compact_at = self.compact_at.saturating_add(MIN_COMPACT_BYTES);
            }
        }
    }

    fn use_journal(&mut self, journal: LogJurnal) {
        // twice bigger = at least half of it is new, so rewrites stay rare
        self.compact_at = (journal.size() * 2).max(MIN_COMPACT_BYTES);
        self.log_jurnal = Some(journal);
    }

    // file on disk can be deleted or edited while server works, but memory has every job:
    // puts a full journal back. Err = it can't, so nothing can be saved now
    pub fn check_journal(&mut self) -> io::Result<()> {
        let Some(journal) = &self.log_jurnal else {
            return Ok(());
        };

        // first the lock: without it the file can belong to other server already
        if let Some(lock) = &self.lock
            && !is_locked_by(lock, &self.path)?
        {
            self.lock = Some(lock_journal(&self.path)?);
        }
        if journal.is_whole(&self.path)? {
            return Ok(());
        }

        let permissions = journal.permissions()?;
        let (journal, aside) = restore_journal(&self.path, permissions, self.snapshot())?;
        self.use_journal(journal);

        let kept = aside.map_or(String::new(), |name| format!(", that file is now {name}"));
        log(&format!(
            "journal {} was deleted or changed by someone{kept}. Jobs saved again from memory: {}",
            self.path,
            self.jobs.len()
        ));
        Ok(())
    }

    // Writes events first, then changes memory. Nobody can hear about the change
    // till the journal is synced, see last_change() and journal_disk()
    fn change(&mut self, events: Vec<LogJobEvent>) -> io::Result<()> {
        self.check_journal()
            .map_err(|e| io::Error::new(e.kind(), format!("journal {}: {e}", self.path)))?;
        if let Some(lj) = &mut self.log_jurnal {
            lj.append(&events)?;
            self.last_change += 1;
        }
        for event in events {
            self.apply(event).map_err(invalid_data)?;
        }

        let size = self.log_jurnal.as_ref().map_or(0, LogJurnal::size);
        if size >= self.compact_at {
            self.compact();
        }
        Ok(())
    }

    // the only place where jobs change, for live commands and for replay,
    // so a restart always gives the same state
    fn apply(&mut self, event: LogJobEvent) -> Result<(), String> {
        match event {
            LogJobEvent::Add(id, payload) => {
                if self.jobs.contains_key(&id) {
                    return Err(format!("ADD {id}: job already exists"));
                }
                let state = self.last_place(id);
                self.jobs.insert(
                    id,
                    Job {
                        payload,
                        tries: 0,
                        state,
                    },
                );
                self.next_id = self.next_id.max(id);
            }
            LogJobEvent::Take(id) => {
                let job = match self.jobs.get_mut(&id) {
                    Some(job) => job,
                    None => return Err(format!("TAKE {id}: no such job")),
                };
                let State::Waiting(place) = job.state else {
                    return Err(format!("TAKE {id}: job is not waiting"));
                };

                // can't save Instant, so timeout starts again after restart
                let now = Instant::now();
                job.tries += 1;
                job.state = State::Taken(now);
                self.waiting.remove(&place);
                self.taken.insert((now, id));
            }
            LogJobEvent::Confirm(id) => {
                self.end_try("CONFIRM", id)?;
                self.jobs.remove(&id);
            }
            LogJobEvent::Requeue(id) => {
                self.end_try("REQUEUE", id)?;
                let state = self.last_place(id);
                self.set_state(id, state);
            }
            LogJobEvent::Dead(id) => {
                self.end_try("DEAD", id)?;
                self.dead.insert(id);
                self.set_state(id, State::Dead);
            }
            LogJobEvent::Retry(id, new_id) => {
                let payload = self.remove_dead("RETRY", id)?;
                self.apply(LogJobEvent::Add(new_id, payload))?;
            }
            LogJobEvent::Drop(id) => {
                self.remove_dead("DROP", id)?;
            }
            LogJobEvent::LastId(id) => {
                self.next_id = self.next_id.max(id);
            }
        }

        Ok(())
    }

    // puts id at the end of the queue
    fn last_place(&mut self, id: u64) -> State {
        let place = self.next_place;
        self.next_place += 1;
        self.waiting.insert(place, id);
        State::Waiting(place)
    }

    fn end_try(&mut self, event: &str, id: u64) -> Result<(), String> {
        match self.jobs.get(&id).map(|job| job.state) {
            Some(State::Taken(taken_at)) => {
                self.taken.remove(&(taken_at, id));
                Ok(())
            }
            _ => Err(format!("{event} {id}: no such job in progress")),
        }
    }

    // gives payload of the removed job
    fn remove_dead(&mut self, event: &str, id: u64) -> Result<String, String> {
        if !self.dead.remove(&id) {
            return Err(format!("{event} {id}: job is not set aside"));
        }
        let job = self.jobs.remove(&id);
        Ok(job.map(|job| job.payload).unwrap_or_default())
    }

    fn set_state(&mut self, id: u64, state: State) {
        if let Some(job) = self.jobs.get_mut(&id) {
            job.state = state;
        }
    }

    pub fn add(&mut self, payload: String) -> io::Result<u64> {
        if self.jobs.len() >= self.rules.max_jobs {
            return Err(io::Error::other("queue is full"));
        }

        let job_id = self.next_id + 1;
        self.change(vec![LogJobEvent::Add(job_id, payload)])?;
        Ok(job_id)
    }

    // reply about anything in the queue can go out only when this change is on disk
    pub fn last_change(&self) -> u64 {
        self.last_change
    }

    // sync of this disk saves all changes up to last_change. None = only memory
    pub fn journal_disk(&self) -> Option<Arc<dyn Disk>> {
        self.log_jurnal.as_ref().map(LogJurnal::disk)
    }

    pub fn trim_journal(&mut self) {
        if let Some(journal) = &mut self.log_jurnal {
            journal.trim();
        }
    }

    // journal can't be trusted anymore, server must stop and replay it
    pub fn is_broken(&self) -> bool {
        self.log_jurnal.as_ref().is_some_and(LogJurnal::is_broken)
    }

    // gives job id, number of the try and payload
    pub fn take(&mut self) -> io::Result<Option<(u64, u32, String)>> {
        self.requeue_expired()?;

        let Some((_, &job_id)) = self.waiting.first_key_value() else {
            return Ok(None);
        };
        self.change(vec![LogJobEvent::Take(job_id)])?;

        let job = &self.jobs[&job_id];
        Ok(Some((job_id, job.tries, job.payload.clone())))
    }

    fn requeue_expired(&mut self) -> io::Result<()> {
        let expired: Vec<LogJobEvent> = self
            .taken
            .iter()
            .take_while(|(taken_at, _)| taken_at.elapsed() >= self.rules.timeout)
            .map(|&(_, id)| {
                if self.jobs[&id].tries >= self.rules.max_tries {
                    LogJobEvent::Dead(id)
                } else {
                    LogJobEvent::Requeue(id)
                }
            })
            .collect();

        if expired.is_empty() {
            return Ok(());
        }

        let dead_before = self.dead.len();
        self.change(expired)?;
        let dead = self.dead.len() - dead_before;
        if dead > 0 {
            log(&format!("{dead} jobs set aside, no tries left"));
        }
        Ok(())
    }

    // id alone is not enough: slow worker must not confirm a job that other worker has now
    pub fn confirm(&mut self, job_id: u64, try_no: u32) -> io::Result<ConfirmResult> {
        self.requeue_expired()?;

        let Some(job) = self.jobs.get(&job_id) else {
            return Ok(ConfirmResult::NotFound);
        };
        if !(1..=job.tries).contains(&try_no) {
            return Ok(ConfirmResult::NotFound);
        }
        if try_no < job.tries || !matches!(job.state, State::Taken(_)) {
            return Ok(ConfirmResult::Expired);
        }

        self.change(vec![LogJobEvent::Confirm(job_id)])?;
        Ok(ConfirmResult::Confirmed)
    }

    // first job set aside with id bigger than after_id: id, tries, payload
    pub fn next_dead(&mut self, after_id: u64) -> io::Result<Option<(u64, u32, String)>> {
        self.requeue_expired()?;

        let next = (Bound::Excluded(after_id), Bound::Unbounded);
        Ok(self.dead.range(next).next().map(|&id| {
            let job = &self.jobs[&id];
            (id, job.tries, job.payload.clone())
        }))
    }

    // job starts from try 1 again, so it needs a new id: old workers know the old one
    pub fn retry_dead(&mut self, job_id: u64) -> io::Result<Option<u64>> {
        self.requeue_expired()?;
        if !self.dead.contains(&job_id) {
            return Ok(None);
        }

        let new_id = self.next_id + 1;
        self.change(vec![LogJobEvent::Retry(job_id, new_id)])?;
        Ok(Some(new_id))
    }

    // false = no such job set aside
    pub fn drop_dead(&mut self, job_id: u64) -> io::Result<bool> {
        self.requeue_expired()?;
        if !self.dead.contains(&job_id) {
            return Ok(false);
        }

        self.change(vec![LogJobEvent::Drop(job_id)])?;
        Ok(true)
    }

    pub fn stats(&mut self) -> io::Result<Stats> {
        self.requeue_expired()?;

        Ok(Stats {
            waiting: self.waiting.len(),
            taken: self.taken.len(),
            dead: self.dead.len(),
            journal_bytes: self.log_jurnal.as_ref().map_or(0, LogJurnal::size),
        })
    }
}

// ADD + TAKE for each try, REQUEUE between, so replay gives same tries
fn history(id: u64, job: &Job) -> Vec<LogJobEvent> {
    let mut events = vec![LogJobEvent::Add(id, job.payload.clone())];
    for i in 0..job.tries {
        if i > 0 {
            events.push(LogJobEvent::Requeue(id));
        }
        events.push(LogJobEvent::Take(id));
    }

    match job.state {
        State::Waiting(_) if job.tries > 0 => events.push(LogJobEvent::Requeue(id)),
        State::Dead => events.push(LogJobEvent::Dead(id)),
        // last TAKE keeps a taken job in progress
        State::Waiting(_) | State::Taken(_) => {}
    }
    events
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{
        encode_event,
        fake_disk::{FakeDisk, read_lines},
    };

    #[test]
    fn full_disk_changes_nothing_and_queue_works_when_there_is_room() {
        let disk = FakeDisk::default();
        let mut q = Queue::on_disk(&disk);
        q.add("a".to_string()).unwrap();

        disk.0.lock().unwrap().line_room = Some(4);
        assert!(q.add("lost".to_string()).is_err());
        assert!(q.take().is_err());
        assert!(!q.is_broken());

        disk.0.lock().unwrap().line_room = None;
        assert_eq!(q.add("b".to_string()).unwrap(), 2);
        assert_eq!(q.take().unwrap(), Some((1, 1, "a".to_string())));
        assert_eq!(disk.text(), "ADD 1 a\nADD 2 b\nTAKE 1\n");
    }

    #[test]
    fn take_returns_jobs_in_fifo_order() {
        let mut q: Queue = Queue::new(Rules::default());
        let first_id: u64 = q.add("a".to_string()).unwrap();
        let second_id: u64 = q.add("b".to_string()).unwrap();

        assert_eq!(q.take().unwrap(), Some((first_id, 1, "a".to_string())));
        assert_eq!(q.take().unwrap(), Some((second_id, 1, "b".to_string())));
    }

    #[test]
    fn take_on_empty_queue_returns_none() {
        let mut q: Queue = Queue::new(Rules::default());

        assert_eq!(q.take().unwrap(), None);
    }

    #[test]
    fn add_return_unique_id_when_created() {
        let mut q: Queue = Queue::new(Rules::default());
        let id1: u64 = q.add("a".to_string()).unwrap();
        let id2: u64 = q.add("b".to_string()).unwrap();
        let id3: u64 = q.add("c".to_string()).unwrap();

        assert_eq!(id1, 1);
        assert_eq!(id2, 2);
        assert_eq!(id3, 3);
    }

    #[test]
    fn confirm_taken_job_returns_true() {
        let mut q: Queue = Queue::new(Rules::default());
        let id1: u64 = q.add("a".to_string()).unwrap();
        let id2: u64 = q.add("b".to_string()).unwrap();

        q.take().unwrap();
        q.take().unwrap();

        assert_eq!(q.confirm(id1, 1).unwrap(), ConfirmResult::Confirmed);
        assert_eq!(q.confirm(id2, 1).unwrap(), ConfirmResult::Confirmed);
    }

    #[test]
    fn confirm_unknown_id_returns_false() {
        let mut q: Queue = Queue::new(Rules::default());

        assert_eq!(q.confirm(1, 1).unwrap(), ConfirmResult::NotFound);
        assert_eq!(q.confirm(2, 1).unwrap(), ConfirmResult::NotFound);
    }

    #[test]
    fn confirm_same_job_twice_returns_false_second_time() {
        let mut q: Queue = Queue::new(Rules::default());
        let id: u64 = q.add('a'.to_string()).unwrap();
        q.take().unwrap();

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Confirmed);
        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::NotFound);
    }

    #[test]
    fn confirm_not_taken_job_returns_false() {
        let mut q: Queue = Queue::new(Rules::default());
        let id: u64 = q.add("a".to_string()).unwrap();

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::NotFound);
    }

    const SHORT: Duration = Duration::from_millis(10);

    fn wait_past_timeout() {
        std::thread::sleep(Duration::from_millis(30));
    }

    #[test]
    fn expired_job_returns_to_queue_with_same_id() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string()).unwrap();
        assert_eq!(q.take().unwrap(), Some((1, 1, "a".to_string())));

        wait_past_timeout();

        assert_eq!(q.take().unwrap(), Some((1, 2, "a".to_string())));
    }

    #[test]
    fn job_within_timeout_is_not_returned() {
        let mut q = Queue::with_timeout(Duration::from_secs(3600));
        q.add("a".to_string()).unwrap();
        q.take().unwrap();

        assert_eq!(q.take().unwrap(), None);
    }

    #[test]
    fn confirmed_job_is_not_returned_after_timeout() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();
        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Confirmed);

        wait_past_timeout();

        assert_eq!(q.take().unwrap(), None);
    }

    #[test]
    fn expired_jobs_return_in_original_order() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.take().unwrap();
        q.take().unwrap();

        wait_past_timeout();

        assert_eq!(q.take().unwrap(), Some((1, 2, "a".to_string())));
        assert_eq!(q.take().unwrap(), Some((2, 2, "b".to_string())));
    }

    #[test]
    fn job_is_given_out_three_times_then_set_aside() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string()).unwrap();

        for try_no in 1..=Rules::default().max_tries {
            assert_eq!(q.take().unwrap(), Some((1, try_no, "a".to_string())));
            wait_past_timeout();
        }

        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.dead.len(), 1);
        assert_eq!(q.dead.first(), Some(&1));
    }

    #[test]
    fn job_taken_again_after_expiry_can_be_confirmed() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();

        wait_past_timeout();
        q.take().unwrap();

        assert_eq!(q.confirm(id, 2).unwrap(), ConfirmResult::Confirmed);
    }

    #[test]
    fn slow_worker_cannot_confirm_a_job_of_other_worker() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string()).unwrap();
        assert_eq!(q.take().unwrap(), Some((id, 1, "a".to_string())));

        wait_past_timeout();
        assert_eq!(q.take().unwrap(), Some((id, 2, "a".to_string())));
        q.rules = Rules::default();

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Expired);
        assert_eq!(q.confirm(id, 2).unwrap(), ConfirmResult::Confirmed);
    }

    #[test]
    fn confirm_of_a_try_that_never_was_returns_not_found() {
        let mut q = Queue::new(Rules::default());
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();

        assert_eq!(q.confirm(id, 0).unwrap(), ConfirmResult::NotFound);
        assert_eq!(q.confirm(id, 2).unwrap(), ConfirmResult::NotFound);
        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Confirmed);
    }

    #[test]
    fn late_confirm_is_rejected_even_if_nobody_called_take() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();

        wait_past_timeout();

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Expired);
    }

    #[test]
    fn job_rejected_on_late_confirm_can_be_taken_again() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();

        wait_past_timeout();
        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Expired);

        assert_eq!(q.take().unwrap(), Some((id, 2, "a".to_string())));
    }

    #[test]
    fn late_confirm_of_a_job_set_aside_says_expired() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string()).unwrap();

        for _ in 0..Rules::default().max_tries {
            q.take().unwrap();
            wait_past_timeout();
        }

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Expired);
        assert_eq!(q.dead.len(), 1);
    }

    #[test]
    fn late_confirm_changes_nothing_in_the_journal() {
        let path = temp_log("late-confirm");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.rules.timeout = Duration::ZERO;
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Expired);

        let log = read_lines(&path);
        assert_eq!(log, "ADD 1 a\nTAKE 1\nREQUEUE 1\n");
        clean(&path);
    }

    #[test]
    fn confirm_of_other_job_does_not_return_fresh_ones() {
        let mut q = Queue::with_timeout(Duration::from_secs(3600));
        let first = q.add("a".to_string()).unwrap();
        let second = q.add("b".to_string()).unwrap();
        q.take().unwrap();
        q.take().unwrap();

        assert_eq!(q.confirm(first, 1).unwrap(), ConfirmResult::Confirmed);
        assert_eq!(q.confirm(second, 1).unwrap(), ConfirmResult::Confirmed);
    }

    // journal in its own folder, lock file lives there too
    fn temp_log(name: &str) -> String {
        let dir = std::env::temp_dir().join(format!("spindle-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("queue.log").to_string_lossy().into_owned()
    }

    fn clean(path: &str) {
        let _ = std::fs::remove_dir_all(std::path::Path::new(path).parent().unwrap());
    }

    #[test]
    fn expired_job_is_logged_as_requeue() {
        let path = temp_log("requeue");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.rules.timeout = Duration::ZERO;

        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        q.take().unwrap();

        let log = read_lines(&path);
        assert_eq!(log, "ADD 1 a\nTAKE 1\nREQUEUE 1\nTAKE 1\n");
        clean(&path);
    }

    #[test]
    fn job_out_of_tries_is_logged_as_dead() {
        let path = temp_log("dead");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.rules.timeout = Duration::ZERO;

        q.add("a".to_string()).unwrap();
        for _ in 0..4 {
            q.take().unwrap();
        }

        let log = read_lines(&path);
        assert!(log.ends_with("TAKE 1\nDEAD 1\n"), "log was: {log}");
        assert!(!log.contains("REQUEUE 1\nDEAD"));
        clean(&path);
    }

    // fake restart: drop queue, open same journal
    fn restart(q: Queue, path: &str) -> Queue {
        drop(q);
        Queue::open(path, Rules::default()).unwrap()
    }

    #[test]
    fn missing_journal_means_empty_queue() {
        let path = temp_log("missing");
        let mut q = Queue::open(&path, Rules::default()).unwrap();

        assert_eq!(q.take().unwrap(), None);
        clean(&path);
    }

    #[test]
    fn waiting_jobs_survive_a_restart_and_ids_keep_growing() {
        let path = temp_log("waiting");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();

        let mut q = restart(q, &path);
        assert_eq!(q.add("c".to_string()).unwrap(), 3);
        assert_eq!(q.take().unwrap(), Some((1, 1, "a".to_string())));
        assert_eq!(q.take().unwrap(), Some((2, 1, "b".to_string())));
        assert_eq!(q.take().unwrap(), Some((3, 1, "c".to_string())));
        clean(&path);
    }

    #[test]
    fn confirmed_job_is_not_restored() {
        let path = temp_log("confirmed");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.take().unwrap();
        assert_eq!(q.confirm(1, 1).unwrap(), ConfirmResult::Confirmed);

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), Some((2, 1, "b".to_string())));
        assert_eq!(q.take().unwrap(), None);
        clean(&path);
    }

    #[test]
    fn taken_but_unconfirmed_job_is_still_in_progress_after_restart() {
        let path = temp_log("in-progress");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.add("a".to_string()).unwrap();
        q.take().unwrap();

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.confirm(1, 1).unwrap(), ConfirmResult::Confirmed);
        clean(&path);
    }

    #[test]
    fn requeued_job_is_waiting_again_after_restart() {
        let path = temp_log("requeued");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.rules.timeout = Duration::ZERO;
        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        // expired job goes back to queue and taken again
        q.take().unwrap();
        q.rules = Rules::default();

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.confirm(1, 2).unwrap(), ConfirmResult::Confirmed);
        clean(&path);
    }

    #[test]
    fn dead_job_stays_dead_after_restart() {
        let path = temp_log("dead-restart");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.rules.timeout = Duration::ZERO;
        q.add("a".to_string()).unwrap();
        for _ in 0..4 {
            q.take().unwrap();
        }

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.dead.len(), 1);
        clean(&path);
    }

    #[test]
    fn tries_are_counted_across_a_restart() {
        let path = temp_log("tries");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.rules.timeout = Duration::ZERO;
        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        q.take().unwrap();
        q.take().unwrap();

        // 3 tries used, next expiry = dead
        let mut q = restart(q, &path);
        q.rules.timeout = Duration::ZERO;
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.dead.len(), 1);
        clean(&path);
    }

    #[test]
    fn torn_last_line_is_dropped_and_cut_off() {
        let path = temp_log("torn");
        std::fs::write(&path, "ADD 1 a\nADD 2 hal").unwrap();

        let mut q = Queue::open(&path, Rules::default()).unwrap();
        assert_eq!(read_lines(&path), "ADD 1 a\n");

        // half written job doesn't take the id
        assert_eq!(q.add("b".to_string()).unwrap(), 2);
        assert_eq!(read_lines(&path), "ADD 1 a\nADD 2 b\n");
        clean(&path);
    }

    #[test]
    fn broken_line_in_the_middle_stops_the_start() {
        let path = temp_log("broken");
        std::fs::write(&path, "ADD 1 a\nNONSENSE\nADD 2 b\n").unwrap();

        let err = Queue::open(&path, Rules::default())
            .err()
            .expect("must not start");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("line 2"), "got: {err}");
        clean(&path);
    }

    #[test]
    fn journal_is_compacted_on_start() {
        let path = temp_log("compact");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.add("c".to_string()).unwrap();
        q.take().unwrap();
        q.confirm(1, 1).unwrap();
        q.take().unwrap();

        let mut q = restart(q, &path);
        assert_eq!(read_lines(&path), "LAST_ID 3\nADD 3 c\nADD 2 b\nTAKE 2\n");
        assert_eq!(q.take().unwrap(), Some((3, 1, "c".to_string())));
        assert_eq!(q.confirm(2, 1).unwrap(), ConfirmResult::Confirmed);
        assert_eq!(q.add("d".to_string()).unwrap(), 4);
        clean(&path);
    }

    #[test]
    fn ids_keep_growing_when_every_job_is_confirmed() {
        let path = temp_log("compact-empty");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        q.confirm(1, 1).unwrap();

        let mut q = restart(q, &path);
        assert_eq!(read_lines(&path), "LAST_ID 1\n");
        assert_eq!(q.add("b".to_string()).unwrap(), 2);
        clean(&path);
    }

    #[test]
    fn compacted_journal_keeps_order_and_tries() {
        let path = temp_log("compact-tries");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        // done jobs, compaction drops them
        for _ in 0..3 {
            let id = q.add("done".to_string()).unwrap();
            q.take().unwrap();
            q.confirm(id, 1).unwrap();
        }
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.rules.timeout = Duration::ZERO;
        q.take().unwrap(); // takes 4
        q.take().unwrap(); // 4 expired, goes behind 5, takes 5

        let q = restart(q, &path);
        let compacted = "LAST_ID 5\nADD 4 a\nTAKE 4\nREQUEUE 4\nADD 5 b\nTAKE 5\n";
        assert_eq!(read_lines(&path), compacted);
        assert_eq!(q.jobs[&4].tries, 1);

        // second start, same state from short journal
        let mut q = restart(q, &path);
        assert_eq!(read_lines(&path), compacted);
        assert_eq!(q.take().unwrap(), Some((4, 2, "a".to_string())));
        assert_eq!(q.jobs[&4].tries, 2);
        assert_eq!(q.confirm(5, 1).unwrap(), ConfirmResult::Confirmed);
        clean(&path);
    }

    #[test]
    fn dead_job_survives_compaction() {
        let path = temp_log("compact-dead");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        let id = q.add("done".to_string()).unwrap();
        q.take().unwrap();
        q.confirm(id, 1).unwrap();
        q.add("a".to_string()).unwrap();
        q.rules.timeout = Duration::ZERO;
        for _ in 0..4 {
            q.take().unwrap();
        }

        let mut q = restart(q, &path);
        assert_eq!(
            read_lines(&path),
            "LAST_ID 2\nADD 2 a\nTAKE 2\nREQUEUE 2\nTAKE 2\nREQUEUE 2\nTAKE 2\nDEAD 2\n"
        );
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.dead.len(), 1);
        assert_eq!(q.jobs[&2].tries, 3);
        assert_eq!(q.confirm(2, 1).unwrap(), ConfirmResult::Expired);
        clean(&path);
    }

    #[test]
    fn short_journal_is_left_as_it_is() {
        let path = temp_log("compact-short");
        std::fs::write(&path, "ADD 1 a\nADD 2 b\n").unwrap();

        let q = Queue::open(&path, Rules::default()).unwrap();
        drop(q);

        assert_eq!(read_lines(&path), "ADD 1 a\nADD 2 b\n");
        clean(&path);
    }

    #[test]
    fn event_for_an_unknown_job_stops_the_start() {
        let path = temp_log("unknown-job");
        std::fs::write(&path, "ADD 1 a\nCONFIRM 1\n").unwrap();

        let err = Queue::open(&path, Rules::default())
            .err()
            .expect("must not start");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        clean(&path);
    }

    #[test]
    fn same_id_twice_in_the_journal_stops_the_start() {
        let path = temp_log("same-id");
        std::fs::write(&path, "ADD 1 a\nADD 1 b\n").unwrap();

        let err = Queue::open(&path, Rules::default())
            .err()
            .expect("must not start");
        assert!(err.to_string().contains("line 2"), "got: {err}");
        clean(&path);
    }

    #[test]
    fn indexes_hold_only_live_jobs() {
        let mut q = Queue::new(Rules::default());
        for _ in 0..3 {
            q.add("a".to_string()).unwrap();
        }
        q.take().unwrap();
        q.take().unwrap();
        q.confirm(1, 1).unwrap();
        assert_eq!((q.jobs.len(), q.waiting.len(), q.taken.len()), (2, 1, 1));

        q.confirm(2, 1).unwrap();
        q.take().unwrap();
        q.confirm(3, 1).unwrap();
        assert_eq!((q.jobs.len(), q.waiting.len(), q.taken.len()), (0, 0, 0));
    }

    #[test]
    fn taken_jobs_expire_in_the_order_they_were_taken() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.take().unwrap();
        wait_past_timeout();
        q.take().unwrap(); // b, and a goes back behind it
        q.take().unwrap(); // a again, now b is older
        wait_past_timeout();

        assert_eq!(q.take().unwrap(), Some((2, 2, "b".to_string())));
        assert_eq!(q.take().unwrap(), Some((1, 3, "a".to_string())));
    }

    #[test]
    fn many_expired_jobs_are_saved_with_one_write() {
        let disk = FakeDisk::default();
        let mut q = Queue::on_disk(&disk);
        for _ in 0..100 {
            q.add("a".to_string()).unwrap();
            q.take().unwrap();
        }
        disk.0.lock().unwrap().writes = 0;
        q.rules.timeout = Duration::ZERO;

        assert_eq!(q.confirm(1, 1).unwrap(), ConfirmResult::Expired);
        assert_eq!(q.waiting.len(), 100);
        assert_eq!(disk.0.lock().unwrap().writes, 1);
    }

    #[test]
    fn second_server_cannot_open_the_same_journal() {
        let path = temp_log("lock");
        let q = Queue::open(&path, Rules::default()).unwrap();

        let err = Queue::open(&path, Rules::default()).err().expect("locked");
        assert!(err.to_string().contains("other server"), "got: {err}");

        drop(q);
        assert!(Queue::open(&path, Rules::default()).is_ok());
        clean(&path);
    }

    #[test]
    fn full_queue_refuses_new_jobs_until_one_is_done() {
        let mut q = Queue::new(Rules {
            max_jobs: 2,
            ..Rules::default()
        });
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        assert!(q.add("c".to_string()).is_err());

        q.take().unwrap();
        assert!(q.add("c".to_string()).is_err());
        q.confirm(1, 1).unwrap();
        assert_eq!(q.add("c".to_string()).unwrap(), 3);
    }

    fn state(q: &Queue) -> Vec<String> {
        q.snapshot().map(|event| encode_event(&event)).collect()
    }

    #[test]
    fn journal_is_compacted_while_the_queue_works() {
        let path = temp_log("compact-live");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.add("stays".to_string()).unwrap();
        q.compact_at = 500;
        for _ in 0..50 {
            let id = q.add("done".to_string()).unwrap();
            // 1 is taken first, so take gives other jobs after it
            while let Some((taken, try_no, _)) = q.take().unwrap() {
                if taken == id {
                    q.confirm(id, try_no).unwrap();
                }
            }
        }

        let journal = read_lines(&path);
        assert!(journal.starts_with("LAST_ID"), "got: {journal}");
        assert_eq!(q.compact_at, MIN_COMPACT_BYTES);

        // events after the rewrite go to the new file
        let last = q.add("last".to_string()).unwrap();
        let before = state(&q);
        let mut q = restart(q, &path);
        assert_eq!(state(&q), before);
        assert_eq!(q.take().unwrap(), Some((last, 1, "last".to_string())));
        clean(&path);
    }

    #[test]
    fn failed_compaction_leaves_the_old_journal_working() {
        let path = temp_log("compact-fails");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        // folder with this name can't be replaced by a file
        std::fs::create_dir(format!("{path}.tmp")).unwrap();
        q.compact_at = 1;

        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        assert!(!q.is_broken());
        assert!(q.compact_at > MIN_COMPACT_BYTES);

        let before = state(&q);
        let q = restart(q, &path);
        assert_eq!(state(&q), before);
        clean(&path);
    }

    #[test]
    fn journal_deleted_or_changed_while_the_queue_works_loses_nothing() {
        let damages: [fn(&str); 4] = [
            |path| std::fs::remove_file(path).unwrap(),
            |path| std::fs::write(path, "").unwrap(),
            |path| std::fs::write(path, "NONSENSE\n").unwrap(),
            // lock is gone too
            |path| {
                std::fs::remove_file(path).unwrap();
                std::fs::remove_file(format!("{path}.lock")).unwrap();
            },
        ];

        for (n, damage) in damages.iter().enumerate() {
            let path = temp_log("damaged");
            let mut q = Queue::open(&path, Rules::default()).unwrap();
            // 1 is set aside, 2 is on its second try, 3 is waiting, 4 is done
            for payload in ["a", "b", "c", "d"] {
                q.add(payload.to_string()).unwrap();
            }
            for event in [
                LogJobEvent::Take(1),
                LogJobEvent::Dead(1),
                LogJobEvent::Take(2),
                LogJobEvent::Requeue(2),
                LogJobEvent::Take(2),
                LogJobEvent::Take(4),
                LogJobEvent::Confirm(4),
            ] {
                q.change(vec![event]).unwrap();
            }

            damage(&path);
            assert_eq!(q.add("e".to_string()).unwrap(), 5);

            let before = state(&q);
            // LAST_ID, 3 lines of job 1, 4 of job 2, ADD of 3 and 5
            assert_eq!(before.len(), 10);
            let mut q = restart(q, &path);
            assert_eq!(state(&q), before, "damage {n}");
            assert_eq!(q.confirm(2, 2).unwrap(), ConfirmResult::Confirmed);
            clean(&path);
        }
    }

    #[test]
    fn deleted_journal_comes_back_without_any_command() {
        let path = temp_log("comes-back");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.add("a".to_string()).unwrap();

        std::fs::remove_file(&path).unwrap();
        q.check_journal().unwrap();
        assert_eq!(read_lines(&path), "LAST_ID 1\nADD 1 a\n");
        clean(&path);
    }

    #[test]
    fn nothing_is_accepted_while_the_journal_cannot_be_saved() {
        let path = temp_log("no-folder");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        q.add("a".to_string()).unwrap();

        clean(&path);
        assert!(q.add("lost".to_string()).is_err());
        assert!(q.take().is_err());
        assert!(q.check_journal().is_err());
        assert!(!q.is_broken());

        // folder is back, and nothing is forgotten
        std::fs::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
        assert_eq!(q.add("b".to_string()).unwrap(), 2);
        let before = state(&q);
        let mut q = restart(q, &path);
        assert_eq!(state(&q), before);
        assert_eq!(q.take().unwrap(), Some((1, 1, "a".to_string())));
        clean(&path);
    }

    #[test]
    fn two_servers_never_write_the_same_journal_even_if_the_lock_is_deleted() {
        let path = temp_log("lock-deleted");
        let mut first = Queue::open(&path, Rules::default()).unwrap();
        first.add("a".to_string()).unwrap();

        std::fs::remove_file(format!("{path}.lock")).unwrap();
        let mut second = Queue::open(&path, Rules::default()).unwrap();
        second.add("b".to_string()).unwrap();

        let err = first.add("c".to_string()).unwrap_err();
        assert!(err.to_string().contains("other server"), "got: {err}");
        assert_eq!(state(&restart(second, &path)).len(), 3);
        clean(&path);
    }

    #[test]
    fn restart_gives_the_same_state_after_any_commands() {
        let path = temp_log("random");
        let mut q = Queue::open(&path, Rules::default()).unwrap();
        let mut seed: u64 = 42;
        let mut random = |max: u64| {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) % max
        };

        for step in 0..800 {
            // sometimes everything taken expires
            q.rules.timeout = Duration::from_secs(if random(10) == 0 { 0 } else { 3600 });
            match random(5) {
                0 => drop(q.add(format!("job {step}")).unwrap()),
                1 | 2 => drop(q.take().unwrap()),
                3 => {
                    // half of the time first dead job is not there
                    let dead = q.next_dead(0).unwrap().map_or(1, |(id, _, _)| id);
                    if random(2) == 0 {
                        q.retry_dead(dead).unwrap();
                    } else {
                        q.drop_dead(dead).unwrap();
                    }
                }
                _ => {
                    let id = random(q.next_id + 1);
                    let tries = q.jobs.get(&id).map_or(1, |job| job.tries);
                    q.confirm(id, tries).unwrap();
                }
            }
            if random(50) == 0 {
                q.compact_at = 0;
            }
            match random(100) {
                0 => std::fs::remove_file(&path).unwrap(),
                1 => std::fs::write(&path, "").unwrap(),
                _ => {}
            }
            q.check_journal().unwrap();
            if random(100) == 0 {
                let before = state(&q);
                q = restart(q, &path);
                assert_eq!(state(&q), before, "step {step}");
            }
        }
        assert!(!q.waiting.is_empty());
        clean(&path);
    }

    // jobs 1..=count, all set aside
    fn all_dead(count: u64) -> Queue {
        let mut q = Queue::with_timeout(Duration::ZERO);
        q.rules.max_tries = 1;
        for n in 1..=count {
            q.add(format!("job {n}")).unwrap();
            q.take().unwrap();
        }
        q.requeue_expired().unwrap();
        q
    }

    #[test]
    fn dead_jobs_are_listed_one_by_one() {
        let mut q = all_dead(2);

        assert_eq!(q.next_dead(0).unwrap(), Some((1, 1, "job 1".to_string())));
        assert_eq!(q.next_dead(1).unwrap(), Some((2, 1, "job 2".to_string())));
        assert_eq!(q.next_dead(2).unwrap(), None);
        assert_eq!(q.next_dead(u64::MAX).unwrap(), None);
    }

    #[test]
    fn retried_job_gets_a_new_id_and_all_tries() {
        let mut q = all_dead(1);
        q.rules = Rules::default();

        assert_eq!(q.retry_dead(1).unwrap(), Some(2));
        assert_eq!(q.retry_dead(1).unwrap(), None);
        assert_eq!(q.take().unwrap(), Some((2, 1, "job 1".to_string())));

        // worker that had it before can't confirm it
        assert_eq!(q.confirm(1, 1).unwrap(), ConfirmResult::NotFound);
        assert_eq!(q.confirm(2, 1).unwrap(), ConfirmResult::Confirmed);
    }

    #[test]
    fn dropped_job_is_gone() {
        let mut q = all_dead(1);

        assert!(q.drop_dead(1).unwrap());
        assert!(!q.drop_dead(1).unwrap());
        assert_eq!(q.next_dead(0).unwrap(), None);
        assert!(q.jobs.is_empty());
    }

    #[test]
    fn only_dead_jobs_can_be_retried_or_dropped() {
        let mut q = Queue::new(Rules::default());
        q.add("waiting".to_string()).unwrap();
        q.add("taken".to_string()).unwrap();
        q.take().unwrap();

        for id in [1, 2, 3] {
            assert_eq!(q.retry_dead(id).unwrap(), None);
            assert!(!q.drop_dead(id).unwrap());
        }
        assert_eq!(q.jobs.len(), 2);
    }

    #[test]
    fn stats_count_expired_jobs_right_away() {
        let mut q = Queue::new(Rules::default());
        for _ in 0..3 {
            q.add("a".to_string()).unwrap();
        }
        q.take().unwrap();
        let stats = q.stats().unwrap();
        assert_eq!((stats.waiting, stats.taken, stats.dead), (2, 1, 0));

        q.rules.timeout = Duration::ZERO;
        q.rules.max_tries = 1;
        let stats = q.stats().unwrap();
        assert_eq!((stats.waiting, stats.taken, stats.dead), (2, 0, 1));
    }
}
