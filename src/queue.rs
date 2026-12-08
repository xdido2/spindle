use std::collections::{HashMap, VecDeque};

struct Job {
    job_id: u64,
    payload: String,
}

pub struct Queue {
    jobs: VecDeque<Job>, // I choose it because no shifting of elements when u get 0 indexed one.
    in_progress: HashMap<u64, Job>, // Needed for searching data when confirm command is asked
    next_id: u64,        // broker gives id
}

// Need to implement 3 queue commands: add, take, confirm!
impl Queue {
    pub fn new() -> Queue {
        Queue {
            jobs: VecDeque::new(),
            in_progress: HashMap::new(),
            next_id: 0,
        }
    }

    pub fn add(&mut self, payload: String) -> u64 {
        self.next_id += 1;
        self.jobs.push_back(Job {
            job_id: self.next_id,
            payload,
        });

        self.next_id
    }

    pub fn take(&mut self) -> Option<(u64, String)> {
        match self.jobs.pop_front() {
            Some(job) => {
                let job_id = job.job_id;
                let job_payload = job.payload.clone();
                self.in_progress.insert(job_id, job);

                Some((job_id, job_payload))
            }
            None => None,
        }
    }

    pub fn confirm(&mut self, job_id: u64) -> bool {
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
}
