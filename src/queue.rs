use std::{
    collections::{HashMap, VecDeque},
    io,
    time::{Duration, Instant},
};

use crate::storage::{LogJobEvent, LogJurnal, invalid_data, load_events};

const MAX_RETRY_ATTEMPTS: u8 = 3;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

struct Job {
    job_id: u64,
    payload: String,
    tries: u8,
    taken_at: Option<Instant>,
}

pub struct Queue {
    jobs: VecDeque<Job>, // I choose it because no shifting of elements when u get 0 indexed one.
    in_progress: HashMap<u64, Job>, // Needed for searching data when confirm command is asked
    dead_jobs: Vec<Job>, // storing dead jobs(after 3 tries)
    next_id: u64,        // broker gives id
    timeout: Duration,
    log_jurnal: Option<LogJurnal>, // None in tests: no file, memory only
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

        // The journal is still None here, so replaying writes nothing back.
        let mut queue = Queue::new();
        for (index, event) in events.into_iter().enumerate() {
            queue
                .replay(event)
                .map_err(|msg| invalid_data(format!("{path} line {}: {msg}", index + 1)))?;
        }

        queue.log_jurnal = Some(LogJurnal::open(path)?);
        Ok(queue)
    }

    // Repeats one journaled event in memory only (no clock, no logging).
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
                // The old clock is gone: the timeout starts again from the restart.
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
        }

        Ok(())
    }

    pub fn add(&mut self, payload: String) -> io::Result<u64> {
        self.next_id += 1;

        if let Some(lj) = &mut self.log_jurnal {
            lj.write(&LogJobEvent::Add(self.next_id, payload.clone()))?;
        }

        self.jobs.push_back(Job {
            job_id: self.next_id,
            payload,
            tries: 0,
            taken_at: None,
        });

        Ok(self.next_id)
    }

    pub fn take(&mut self) -> io::Result<Option<(u64, String)>> {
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
                job.taken_at = Some(Instant::now());
                self.in_progress.insert(job_id, job);

                Ok(Some((job_id, job_payload)))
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

    pub fn confirm(&mut self, job_id: u64) -> io::Result<bool> {
        self.requeue_expired()?;

        // Unknown or expired job: nothing changed, so nothing is logged.
        if !self.in_progress.contains_key(&job_id) {
            return Ok(false);
        }

        if let Some(lj) = &mut self.log_jurnal {
            lj.write(&LogJobEvent::Confirm(job_id))?;
        }

        self.in_progress.remove(&job_id);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_returns_jobs_in_fifo_order() {
        let mut q: Queue = Queue::new();
        let first_id: u64 = q.add("a".to_string()).unwrap();
        let second_id: u64 = q.add("b".to_string()).unwrap();

        assert_eq!(q.take().unwrap(), Some((first_id, "a".to_string())));
        assert_eq!(q.take().unwrap(), Some((second_id, "b".to_string())));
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

        assert!(q.confirm(id1).unwrap());
        assert!(q.confirm(id2).unwrap());
    }

    #[test]
    fn confirm_unknown_id_returns_false() {
        let mut q: Queue = Queue::new();

        assert!(!q.confirm(1).unwrap());
        assert!(!q.confirm(2).unwrap());
    }

    #[test]
    fn confirm_same_job_twice_returns_false_second_time() {
        let mut q: Queue = Queue::new();
        let id: u64 = q.add('a'.to_string()).unwrap();
        q.take().unwrap();

        assert!(q.confirm(id).unwrap());
        assert!(!q.confirm(id).unwrap());
    }

    #[test]
    fn confirm_not_taken_job_returns_false() {
        let mut q: Queue = Queue::new();
        let id: u64 = q.add("a".to_string()).unwrap();

        assert!(!q.confirm(id).unwrap());
    }

    const SHORT: Duration = Duration::from_millis(10);

    fn wait_past_timeout() {
        std::thread::sleep(Duration::from_millis(30));
    }

    #[test]
    fn expired_job_returns_to_queue_with_same_id() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string()).unwrap();
        assert_eq!(q.take().unwrap(), Some((1, "a".to_string())));

        wait_past_timeout();

        assert_eq!(q.take().unwrap(), Some((1, "a".to_string())));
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
        assert!(q.confirm(id).unwrap());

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

        assert_eq!(q.take().unwrap(), Some((1, "a".to_string())));
        assert_eq!(q.take().unwrap(), Some((2, "b".to_string())));
    }

    #[test]
    fn job_is_given_out_three_times_then_set_aside() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string()).unwrap();

        for _ in 0..MAX_RETRY_ATTEMPTS {
            assert_eq!(q.take().unwrap(), Some((1, "a".to_string())));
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

        assert!(q.confirm(id).unwrap());
    }

    #[test]
    fn late_confirm_is_rejected_even_if_nobody_called_take() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();

        wait_past_timeout();

        assert!(!q.confirm(id).unwrap());
    }

    #[test]
    fn job_rejected_on_late_confirm_can_be_taken_again() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string()).unwrap();
        q.take().unwrap();

        wait_past_timeout();
        assert!(!q.confirm(id).unwrap());

        assert_eq!(q.take().unwrap(), Some((id, "a".to_string())));
    }

    #[test]
    fn confirm_of_other_job_does_not_return_fresh_ones() {
        let mut q = Queue::with_timeout(Duration::from_secs(3600));
        let first = q.add("a".to_string()).unwrap();
        let second = q.add("b".to_string()).unwrap();
        q.take().unwrap();
        q.take().unwrap();

        assert!(q.confirm(first).unwrap());
        assert!(q.confirm(second).unwrap());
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

    // Drops the queue and opens the same journal again: a simulated restart.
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
        assert_eq!(q.take().unwrap(), Some((1, "a".to_string())));
        assert_eq!(q.take().unwrap(), Some((2, "b".to_string())));
        assert_eq!(q.take().unwrap(), Some((3, "c".to_string())));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn confirmed_job_is_not_restored() {
        let path = temp_log("confirmed");
        let mut q = Queue::open(&path).unwrap();
        q.add("a".to_string()).unwrap();
        q.add("b".to_string()).unwrap();
        q.take().unwrap();
        assert!(q.confirm(1).unwrap());

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), Some((2, "b".to_string())));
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
        assert!(q.confirm(1).unwrap());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn requeued_job_is_waiting_again_after_restart() {
        let path = temp_log("requeued");
        let mut q = Queue::open(&path).unwrap();
        q.timeout = Duration::ZERO;
        q.add("a".to_string()).unwrap();
        q.take().unwrap();
        // This take returns the expired job to the queue, then takes it again.
        q.take().unwrap();
        q.timeout = DEFAULT_TIMEOUT;

        let mut q = restart(q, &path);
        assert_eq!(q.take().unwrap(), None);
        assert!(q.confirm(1).unwrap());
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

        // Three tries are used up: the next expiry must bury the job.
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

        // The next id is not taken by the half-written job.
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
    fn event_for_an_unknown_job_stops_the_start() {
        let path = temp_log("unknown-job");
        std::fs::write(&path, "ADD 1 a\nCONFIRM 1\n").unwrap();

        let err = Queue::open(&path).err().expect("must not start");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        let _ = std::fs::remove_file(&path);
    }
}
