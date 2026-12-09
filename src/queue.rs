use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};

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
        }
    }

    pub fn add(&mut self, payload: String) -> u64 {
        self.next_id += 1;
        self.jobs.push_back(Job {
            job_id: self.next_id,
            payload,
            tries: 0,
            taken_at: None,
        });

        self.next_id
    }

    pub fn take(&mut self) -> Option<(u64, String)> {
        self.requeue_expired();

        match self.jobs.pop_front() {
            Some(mut job) => {
                let job_id = job.job_id;
                let job_payload = job.payload.clone();
                job.tries += 1;
                job.taken_at = Some(Instant::now());
                self.in_progress.insert(job_id, job);

                Some((job_id, job_payload))
            }
            None => None,
        }
    }

    fn requeue_expired(&mut self) {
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
            if let Some(job) = self.in_progress.remove(&id) {
                if job.tries >= MAX_RETRY_ATTEMPTS {
                    self.dead_jobs.push(job);
                } else {
                    self.jobs.push_back(job);
                }
            }
        }
    }

    pub fn confirm(&mut self, job_id: u64) -> bool {
        self.requeue_expired();

        match self.in_progress.remove(&job_id) {
            Some(..) => true,
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_returns_jobs_in_fifo_order() {
        let mut q: Queue = Queue::new();
        let first_id: u64 = q.add("a".to_string());
        let second_id: u64 = q.add("b".to_string());

        assert_eq!(q.take(), Some((first_id, "a".to_string())));
        assert_eq!(q.take(), Some((second_id, "b".to_string())));
    }

    #[test]
    fn take_on_empty_queue_returns_none() {
        let mut q: Queue = Queue::new();

        assert_eq!(q.take(), None);
    }

    #[test]
    fn add_return_unique_id_when_created() {
        let mut q: Queue = Queue::new();
        let id1: u64 = q.add("a".to_string());
        let id2: u64 = q.add("b".to_string());
        let id3: u64 = q.add("c".to_string());

        assert_eq!(id1, 1);
        assert_eq!(id2, 2);
        assert_eq!(id3, 3);
    }

    #[test]
    fn confirm_taken_job_returns_true() {
        let mut q: Queue = Queue::new();
        let id1: u64 = q.add("a".to_string());
        let id2: u64 = q.add("b".to_string());

        q.take();
        q.take();

        assert!(q.confirm(id1));
        assert!(q.confirm(id2));
    }

    #[test]
    fn confirm_unknown_id_returns_false() {
        let mut q: Queue = Queue::new();

        assert!(!q.confirm(1));
        assert!(!q.confirm(2));
    }

    #[test]
    fn confirm_same_job_twice_returns_false_second_time() {
        let mut q: Queue = Queue::new();
        let id: u64 = q.add('a'.to_string());
        q.take();

        assert!(q.confirm(id));
        assert!(!q.confirm(id));
    }

    #[test]
    fn confirm_not_taken_job_returns_false() {
        let mut q: Queue = Queue::new();
        let id: u64 = q.add("a".to_string());

        assert!(!q.confirm(id));
    }

    const SHORT: Duration = Duration::from_millis(10);

    fn wait_past_timeout() {
        std::thread::sleep(Duration::from_millis(30));
    }

    #[test]
    fn expired_job_returns_to_queue_with_same_id() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string());
        assert_eq!(q.take(), Some((1, "a".to_string())));

        wait_past_timeout();

        assert_eq!(q.take(), Some((1, "a".to_string())));
    }

    #[test]
    fn job_within_timeout_is_not_returned() {
        let mut q = Queue::with_timeout(Duration::from_secs(3600));
        q.add("a".to_string());
        q.take();

        assert_eq!(q.take(), None);
    }

    #[test]
    fn confirmed_job_is_not_returned_after_timeout() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string());
        q.take();
        assert!(q.confirm(id));

        wait_past_timeout();

        assert_eq!(q.take(), None);
    }

    #[test]
    fn expired_jobs_return_in_original_order() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string());
        q.add("b".to_string());
        q.take();
        q.take();

        wait_past_timeout();

        assert_eq!(q.take(), Some((1, "a".to_string())));
        assert_eq!(q.take(), Some((2, "b".to_string())));
    }

    #[test]
    fn job_is_given_out_three_times_then_set_aside() {
        let mut q = Queue::with_timeout(SHORT);
        q.add("a".to_string());

        for _ in 0..MAX_RETRY_ATTEMPTS {
            assert_eq!(q.take(), Some((1, "a".to_string())));
            wait_past_timeout();
        }

        assert_eq!(q.take(), None);
        assert_eq!(q.dead_jobs.len(), 1);
        assert_eq!(q.dead_jobs[0].job_id, 1);
    }

    #[test]
    fn job_taken_again_after_expiry_can_be_confirmed() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string());
        q.take();

        wait_past_timeout();
        q.take();

        assert!(q.confirm(id));
    }

    #[test]
    fn late_confirm_is_rejected_even_if_nobody_called_take() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string());
        q.take();

        wait_past_timeout();

        assert!(!q.confirm(id));
    }

    #[test]
    fn job_rejected_on_late_confirm_can_be_taken_again() {
        let mut q = Queue::with_timeout(SHORT);
        let id = q.add("a".to_string());
        q.take();

        wait_past_timeout();
        assert!(!q.confirm(id));

        assert_eq!(q.take(), Some((id, "a".to_string())));
    }

    #[test]
    fn confirm_of_other_job_does_not_return_fresh_ones() {
        let mut q = Queue::with_timeout(Duration::from_secs(3600));
        let first = q.add("a".to_string());
        let second = q.add("b".to_string());
        q.take();
        q.take();

        assert!(q.confirm(first));
        assert!(q.confirm(second));
    }
}
