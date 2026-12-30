use std::{
    collections::{HashMap, VecDeque},
    io,
    time::{Duration, Instant},
};

use crate::storage::{LogJobEvent, LogJurnal, invalid_data, load_events, rewrite_journal};

const MAX_RETRY_ATTEMPTS: u32 = 3;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

struct Job {
    job_id: u64,
    payload: String,
    tries: u32, // also the number of the current try
    taken_at: Option<Instant>,
}

pub struct Queue {
    jobs: VecDeque<Job>, // I choose it because no shifting of elements when u get 0 indexed one.
    in_progress: HashMap<u64, Job>, // Needed for searching data when confirm command is asked
    dead_jobs: Vec<Job>, // storing dead jobs(after 3 tries)
    next_id: u64,        // broker gives id
    timeout: Duration,
    log_jurnal: Option<LogJurnal>, // None in tests, only memory
}

#[derive(Debug, PartialEq)]
pub enum ConfirmResult {
    Confirmed,
    Expired,  // this try is over: time is gone or other worker has the job
    NotFound, // unknown id or there was no such try
}

// Need to implement 3 queue commands: add, take, confirm!
impl Queue {
    pub fn new() -> Queue {
        Queue::with_timeout(DEFAULT_TIMEOUT)
    }

    pub fn with_timeout(timeout: Duration) -> Queue {
        Queue {
            jobs: VecDeque::new(),
            in_progress: HashMap::new(),
            dead_jobs: Vec::new(),
            next_id: 0,
            timeout,
            log_jurnal: None,
        }
    }

    pub fn open(path: &str) -> io::Result<Queue> {
        let events = load_events(path)?;
        let journal_len = events.len();

        // journal is None here, so replay writes nothing
        let mut queue = Queue::new();
        for (index, event) in events.into_iter().enumerate() {
            queue
                .replay(event)
                .map_err(|msg| invalid_data(format!("{path} line {}: {msg}", index + 1)))?;
        }

        // old history not needed, if state is shorter than journal, rewrite it
        let snapshot = queue.snapshot();
        if snapshot.len() < journal_len {
            rewrite_journal(path, &snapshot)?;
        }

        queue.log_jurnal = Some(LogJurnal::open(path)?);
        Ok(queue)
    }

    // shortest events list that gives same state
    fn snapshot(&self) -> Vec<LogJobEvent> {
        // ids keep growing even if last jobs are confirmed
        let mut events = vec![LogJobEvent::LastId(self.next_id)];

        // waiting jobs in queue order, used try ends with REQUEUE
        for job in &self.jobs {
            push_tries(&mut events, job);
            if job.tries > 0 {
                events.push(LogJobEvent::Requeue(job.job_id));
            }
        }

        // taken jobs, last TAKE keeps them in progress
        let mut taken: Vec<&Job> = self.in_progress.values().collect();
        taken.sort_by_key(|job| job.job_id);
        for job in taken {
            push_tries(&mut events, job);
        }

        // dead jobs
        for job in &self.dead_jobs {
            push_tries(&mut events, job);
            events.push(LogJobEvent::Dead(job.job_id));
        }

        events
    }

    // repeats event in memory only, no clock, no logging
    fn replay(&mut self, event: LogJobEvent) -> Result<(), String> {
        match event {
            LogJobEvent::Add(id, payload) => {
                self.jobs.push_back(Job {
                    job_id: id,
                    payload,
                    tries: 0,
                    taken_at: None,
                });
                self.next_id = self.next_id.max(id);
            }
            LogJobEvent::Take(id) => {
                let job = self
                    .jobs
                    .iter()
                    .position(|job| job.job_id == id)
                    .and_then(|pos| self.jobs.remove(pos));
                let mut job = job.ok_or(format!("TAKE {id}: no such waiting job"))?;

                job.tries += 1;
                // can't save Instant, so timeout starts again after restart
                job.taken_at = Some(Instant::now());
                self.in_progress.insert(id, job);
            }
            LogJobEvent::Confirm(id) => {
                self.in_progress
                    .remove(&id)
                    .ok_or(format!("CONFIRM {id}: no such job in progress"))?;
            }
            LogJobEvent::Requeue(id) => {
                let mut job = self
                    .in_progress
                    .remove(&id)
                    .ok_or(format!("REQUEUE {id}: no such job in progress"))?;
                job.taken_at = None;
                self.jobs.push_back(job);
            }
            LogJobEvent::Dead(id) => {
                let job = self
                    .in_progress
                    .remove(&id)
                    .ok_or(format!("DEAD {id}: no such job in progress"))?;
                self.dead_jobs.push(job);
            }
            LogJobEvent::LastId(id) => {
                self.next_id = self.next_id.max(id);
            }
        }

        Ok(())
    }

    pub fn add(&mut self, payload: String) -> io::Result<u64> {
        let job_id = self.next_id + 1;

        if let Some(lj) = &mut self.log_jurnal {
            lj.write(&LogJobEvent::Add(job_id, payload.clone()))?;
        }

        self.next_id = job_id;
        self.jobs.push_back(Job {
            job_id,
            payload,
            tries: 0,
            taken_at: None,
        });

        Ok(job_id)
    }

    // journal can't be trusted anymore, server must stop and replay it
    pub fn is_broken(&self) -> bool {
        self.log_jurnal.as_ref().is_some_and(LogJurnal::is_broken)
    }

    // gives job id, number of the try and payload
    pub fn take(&mut self) -> io::Result<Option<(u64, u32, String)>> {
        self.requeue_expired()?;

        let job_id = match self.jobs.front() {
            Some(job) => job.job_id,
            None => return Ok(None),
        };

        if let Some(lj) = &mut self.log_jurnal {
            lj.write(&LogJobEvent::Take(job_id))?;
        }

        match self.jobs.pop_front() {
            Some(mut job) => {
                let job_payload = job.payload.clone();
                job.tries += 1;
                let try_no = job.tries;
                job.taken_at = Some(Instant::now());
                self.in_progress.insert(job_id, job);

                Ok(Some((job_id, try_no, job_payload)))
            }
            None => Ok(None),
        }
    }

    fn requeue_expired(&mut self) -> io::Result<()> {
        let mut expired = Vec::new();

        for (&id, job) in &self.in_progress {
            if let Some(t) = job.taken_at
                && t.elapsed() >= self.timeout
            {
                expired.push(id);
            }
        }
        expired.sort();
        for id in expired {
            let tries = match self.in_progress.get(&id) {
                Some(job) => job.tries,
                None => continue,
            };

            let event = if tries >= MAX_RETRY_ATTEMPTS {
                LogJobEvent::Dead(id)
            } else {
                LogJobEvent::Requeue(id)
            };

            if let Some(lj) = &mut self.log_jurnal {
                lj.write(&event)?;
            }

            if let Some(job) = self.in_progress.remove(&id) {
                if job.tries >= MAX_RETRY_ATTEMPTS {
                    self.dead_jobs.push(job);
                } else {
                    self.jobs.push_back(job);
                }
            }
        }

        Ok(())
    }

    // id alone is not enough: slow worker must not confirm a job that other worker has now
    pub fn confirm(&mut self, job_id: u64, try_no: u32) -> io::Result<ConfirmResult> {
        self.requeue_expired()?;

        // not this try in progress, nothing changed, nothing to log
        let taken = self.in_progress.get(&job_id);
        if taken.is_none_or(|job| job.tries != try_no) {
            let tries = taken
                .or_else(|| self.jobs.iter().find(|job| job.job_id == job_id))
                .or_else(|| self.dead_jobs.iter().find(|job| job.job_id == job_id))
                .map_or(0, |job| job.tries);

            return Ok(if (1..=tries).contains(&try_no) {
                ConfirmResult::Expired
            } else {
                ConfirmResult::NotFound
            });
        }

        if let Some(lj) = &mut self.log_jurnal {
            lj.write(&LogJobEvent::Confirm(job_id))?;
        }

        self.in_progress.remove(&job_id);
        Ok(ConfirmResult::Confirmed)
    }
}

// ADD + TAKE for each try, REQUEUE between, so replay gives same tries
fn push_tries(events: &mut Vec<LogJobEvent>, job: &Job) {
    events.push(LogJobEvent::Add(job.job_id, job.payload.clone()));
    for i in 0..job.tries {
        if i > 0 {
            events.push(LogJobEvent::Requeue(job.job_id));
        }
        events.push(LogJobEvent::Take(job.job_id));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::fake_disk::FakeDisk;

    fn queue_on(disk: &FakeDisk) -> Queue {
        let mut q = Queue::new();
        q.log_jurnal = Some(LogJurnal::with_disk(Box::new(disk.clone()), 0));
        q
    }

    #[test]
    fn full_disk_changes_nothing_and_queue_works_when_there_is_room() {
        let disk = FakeDisk::default();
        let mut q = queue_on(&disk);
        q.add("a".to_string()).unwrap();

        disk.0.lock().unwrap().room = Some(4);
        assert!(q.add("lost".to_string()).is_err());
        assert!(q.take().is_err());
        assert!(!q.is_broken());

        disk.0.lock().unwrap().room = None;
        assert_eq!(q.add("b".to_string()).unwrap(), 2);
        assert_eq!(q.take().unwrap(), Some((1, 1, "a".to_string())));
        assert_eq!(disk.text(), "ADD 1 a\nADD 2 b\nTAKE 1\n");
    }

    #[test]
    fn failed_sync_marks_the_queue_broken() {
        let disk = FakeDisk::default();
        let mut q = queue_on(&disk);
        assert!(!q.is_broken());

        disk.0.lock().unwrap().sync_fails = true;
        assert!(q.add("a".to_string()).is_err());
        assert!(q.is_broken());
    }

    #[test]
    fn take_returns_jobs_in_fifo_order() {
        let mut q: Queue = Queue::new();
        let first_id: u64 = q.add("a".to_string()).unwrap();
        let second_id: u64 = q.add("b".to_string()).unwrap();

        assert_eq!(q.take().unwrap(), Some((first_id, 1, "a".to_string())));
        assert_eq!(q.take().unwrap(), Some((second_id, 1, "b".to_string())));
    }

    #[test]
    fn take_on_empty_queue_returns_none() {
        let mut q: Queue = Queue::new();

        assert_eq!(q.take().unwrap(), None);
    }

    #[test]
    fn add_return_unique_id_when_created() {
        let mut q: Queue = Queue::new();
        let id1: u64 = q.add("a".to_string()).unwrap();
        let id2: u64 = q.add("b".to_string()).unwrap();
        let id3: u64 = q.add("c".to_string()).unwrap();

        assert_eq!(id1, 1);
        assert_eq!(id2, 2);
        assert_eq!(id3, 3);
    }

    #[test]
    fn confirm_taken_job_returns_true() {
        let mut q: Queue = Queue::new();
        let id1: u64 = q.add("a".to_string()).unwrap();
        let id2: u64 = q.add("b".to_string()).unwrap();

        q.take().unwrap();
        q.take().unwrap();

        assert_eq!(q.confirm(id1, 1).unwrap(), ConfirmResult::Confirmed);
        assert_eq!(q.confirm(id2, 1).unwrap(), ConfirmResult::Confirmed);
    }

    #[test]
    fn confirm_unknown_id_returns_false() {
        let mut q: Queue = Queue::new();

        assert_eq!(q.confirm(1, 1).unwrap(), ConfirmResult::NotFound);
        assert_eq!(q.confirm(2, 1).unwrap(), ConfirmResult::NotFound);
    }

    #[test]
    fn confirm_same_job_twice_returns_false_second_time() {
        let mut q: Queue = Queue::new();
        let id: u64 = q.add('a'.to_string()).unwrap();
        q.take().unwrap();

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Confirmed);
        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::NotFound);
    }

    #[test]
    fn confirm_not_taken_job_returns_false() {
        let mut q: Queue = Queue::new();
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

        for try_no in 1..=MAX_RETRY_ATTEMPTS {
            assert_eq!(q.take().unwrap(), Some((1, try_no, "a".to_string())));
            wait_past_timeout();
        }

        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.dead_jobs.len(), 1);
        assert_eq!(q.dead_jobs[0].job_id, 1);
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
        q.timeout = DEFAULT_TIMEOUT;

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Expired);
        assert_eq!(q.confirm(id, 2).unwrap(), ConfirmResult::Confirmed);
    }

    #[test]
    fn confirm_of_a_try_that_never_was_returns_not_found() {
        let mut q = Queue::new();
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

        for _ in 0..MAX_RETRY_ATTEMPTS {
            q.take().unwrap();
            wait_past_timeout();
        }

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Expired);
        assert_eq!(q.dead_jobs.len(), 1);
    }

    #[test]
    fn late_confirm_changes_nothing_in_the_journal() {
        let path = temp_log("late-confirm");
        let mut q = Queue::open(&path).unwrap();
        q.timeout = Duration::ZERO;
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();

        assert_eq!(q.confirm(id, 1).unwrap(), ConfirmResult::Expired);

        let log = std::fs::read_to_string(&path).unwrap();
        assert_eq!(log, "ADD 1 a\nTAKE 1\nREQUEUE 1\n");
        let _ = std::fs::remove_file(&path);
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

    fn temp_log(name: &str) -> String {
        let path = std::env::temp_dir().join(format!("spindle-{}-{name}.log", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path.to_string_lossy().into_owned()
    }

    #[test]
    fn expired_job_is_logged_as_requeue() {
        let path = temp_log("requeue");
        let mut q = Queue::open(&path).unwrap();
        q.timeout = Duration::ZERO;

        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        q.take().unwrap();

        let log = std::fs::read_to_string(&path).unwrap();
        assert_eq!(log, "ADD 1 a\nTAKE 1\nREQUEUE 1\nTAKE 1\n");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn job_out_of_tries_is_logged_as_dead() {
        let path = temp_log("dead");
        let mut q = Queue::open(&path).unwrap();
        q.timeout = Duration::ZERO;

        q.add("a".to_string()).unwrap();
        for _ in 0..4 {
            q.take().unwrap();
        }

        let log = std::fs::read_to_string(&path).unwrap();
        assert!(log.ends_with("TAKE 1\nDEAD 1\n"), "log was: {log}");
        assert!(!log.contains("REQUEUE 1\nDEAD"));
        let _ = std::fs::remove_file(&path);
    }

    // fake restart: drop queue, open same journal
    fn restart(q: Queue, path: &str) -> Queue {
        drop(q);
        Queue::open(path).unwrap()
    }

    #[test]
    fn missing_journal_means_empty_queue() {
        let path = temp_log("missing");
        let mut q = Queue::open(&path).unwrap();

        assert_eq!(q.take().unwrap(), None);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn waiting_jobs_survive_a_restart_and_ids_keep_growing() {
        let path = temp_log("waiting");
        let mut q = Queue::open(&path).unwrap();
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();

        let mut q = restart(q, &path);
        assert_eq!(q.add("c".to_string()).unwrap(), 3);
        assert_eq!(q.take().unwrap(), Some((1, 1, "a".to_string())));
        assert_eq!(q.take().unwrap(), Some((2, 1, "b".to_string())));
        assert_eq!(q.take().unwrap(), Some((3, 1, "c".to_string())));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn confirmed_job_is_not_restored() {
        let path = temp_log("confirmed");
        let mut q = Queue::open(&path).unwrap();
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.take().unwrap();
        assert_eq!(q.confirm(1, 1).unwrap(), ConfirmResult::Confirmed);

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), Some((2, 1, "b".to_string())));
        assert_eq!(q.take().unwrap(), None);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn taken_but_unconfirmed_job_is_still_in_progress_after_restart() {
        let path = temp_log("in-progress");
        let mut q = Queue::open(&path).unwrap();
        q.add("a".to_string()).unwrap();
        q.take().unwrap();

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.confirm(1, 1).unwrap(), ConfirmResult::Confirmed);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn requeued_job_is_waiting_again_after_restart() {
        let path = temp_log("requeued");
        let mut q = Queue::open(&path).unwrap();
        q.timeout = Duration::ZERO;
        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        // expired job goes back to queue and taken again
        q.take().unwrap();
        q.timeout = DEFAULT_TIMEOUT;

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.confirm(1, 2).unwrap(), ConfirmResult::Confirmed);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn dead_job_stays_dead_after_restart() {
        let path = temp_log("dead-restart");
        let mut q = Queue::open(&path).unwrap();
        q.timeout = Duration::ZERO;
        q.add("a".to_string()).unwrap();
        for _ in 0..4 {
            q.take().unwrap();
        }

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.dead_jobs.len(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn tries_are_counted_across_a_restart() {
        let path = temp_log("tries");
        let mut q = Queue::open(&path).unwrap();
        q.timeout = Duration::ZERO;
        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        q.take().unwrap();
        q.take().unwrap();

        // 3 tries used, next expiry = dead
        let mut q = restart(q, &path);
        q.timeout = Duration::ZERO;
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.dead_jobs.len(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn torn_last_line_is_dropped_and_cut_off() {
        let path = temp_log("torn");
        std::fs::write(&path, "ADD 1 a\nADD 2 hal").unwrap();

        let mut q = Queue::open(&path).unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "ADD 1 a\n");

        // half written job doesn't take the id
        assert_eq!(q.add("b".to_string()).unwrap(), 2);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "ADD 1 a\nADD 2 b\n"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn broken_line_in_the_middle_stops_the_start() {
        let path = temp_log("broken");
        std::fs::write(&path, "ADD 1 a\nNONSENSE\nADD 2 b\n").unwrap();

        let err = Queue::open(&path).err().expect("must not start");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("line 2"), "got: {err}");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn journal_is_compacted_on_start() {
        let path = temp_log("compact");
        let mut q = Queue::open(&path).unwrap();
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.add("c".to_string()).unwrap();
        q.take().unwrap();
        q.confirm(1, 1).unwrap();
        q.take().unwrap();

        let mut q = restart(q, &path);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "LAST_ID 3\nADD 3 c\nADD 2 b\nTAKE 2\n"
        );
        assert_eq!(q.take().unwrap(), Some((3, 1, "c".to_string())));
        assert_eq!(q.confirm(2, 1).unwrap(), ConfirmResult::Confirmed);
        assert_eq!(q.add("d".to_string()).unwrap(), 4);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn ids_keep_growing_when_every_job_is_confirmed() {
        let path = temp_log("compact-empty");
        let mut q = Queue::open(&path).unwrap();
        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        q.confirm(1, 1).unwrap();

        let mut q = restart(q, &path);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "LAST_ID 1\n");
        assert_eq!(q.add("b".to_string()).unwrap(), 2);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn compacted_journal_keeps_order_and_tries() {
        let path = temp_log("compact-tries");
        let mut q = Queue::open(&path).unwrap();
        // done jobs, compaction drops them
        for _ in 0..3 {
            let id = q.add("done".to_string()).unwrap();
            q.take().unwrap();
            q.confirm(id, 1).unwrap();
        }
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.timeout = Duration::ZERO;
        q.take().unwrap(); // takes 4
        q.take().unwrap(); // 4 expired, goes behind 5, takes 5

        let q = restart(q, &path);
        let compacted = "LAST_ID 5\nADD 4 a\nTAKE 4\nREQUEUE 4\nADD 5 b\nTAKE 5\n";
        assert_eq!(std::fs::read_to_string(&path).unwrap(), compacted);
        assert_eq!(q.jobs[0].tries, 1);

        // second start, same state from short journal
        let mut q = restart(q, &path);
        assert_eq!(std::fs::read_to_string(&path).unwrap(), compacted);
        assert_eq!(q.take().unwrap(), Some((4, 2, "a".to_string())));
        assert_eq!(q.in_progress[&4].tries, 2);
        assert_eq!(q.confirm(5, 1).unwrap(), ConfirmResult::Confirmed);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn dead_job_survives_compaction() {
        let path = temp_log("compact-dead");
        let mut q = Queue::open(&path).unwrap();
        let id = q.add("done".to_string()).unwrap();
        q.take().unwrap();
        q.confirm(id, 1).unwrap();
        q.add("a".to_string()).unwrap();
        q.timeout = Duration::ZERO;
        for _ in 0..4 {
            q.take().unwrap();
        }

        let mut q = restart(q, &path);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "LAST_ID 2\nADD 2 a\nTAKE 2\nREQUEUE 2\nTAKE 2\nREQUEUE 2\nTAKE 2\nDEAD 2\n"
        );
        assert_eq!(q.take().unwrap(), None);
        assert_eq!(q.dead_jobs.len(), 1);
        assert_eq!(q.dead_jobs[0].tries, 3);
        assert_eq!(q.confirm(2, 1).unwrap(), ConfirmResult::Expired);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn short_journal_is_left_as_it_is() {
        let path = temp_log("compact-short");
        std::fs::write(&path, "ADD 1 a\nADD 2 b\n").unwrap();

        let q = Queue::open(&path).unwrap();
        drop(q);

        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "ADD 1 a\nADD 2 b\n"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn event_for_an_unknown_job_stops_the_start() {
        let path = temp_log("unknown-job");
        std::fs::write(&path, "ADD 1 a\nCONFIRM 1\n").unwrap();

        let err = Queue::open(&path).err().expect("must not start");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let _ = std::fs::remove_file(&path);
    }
}
