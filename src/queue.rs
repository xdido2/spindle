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
    fn take_returns_first_added_job() {
        let mut q = Queue::new();
        q.add("a".to_string());
        q.add("b".to_string());

        assert_eq!(q.take(), Some((1, "a".to_string())));
    }
}