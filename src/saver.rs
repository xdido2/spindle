use std::{
    io,
    sync::{Condvar, Mutex, MutexGuard},
};

// One sync of the disk for all clients who wait. While the disk works, other clients write
// their lines to the journal, and the next sync takes all of them at once
#[derive(Default)]
pub struct Saver {
    state: Mutex<State>,
    news: Condvar,
}

#[derive(Default)]
struct State {
    saved: u64,    // this change and all before it are on disk
    syncing: bool, // one client works with the disk now, others wait for him
    broken: bool,
}

impl Saver {
    // Ok = this change is really on disk, only now its client can get a reply.
    // sync gives number of the last change it has saved
    pub fn wait(&self, change: u64, sync: impl FnOnce() -> io::Result<u64>) -> io::Result<()> {
        let mut state = self.lock();
        while state.syncing && state.saved < change {
            state = self.news.wait(state).unwrap();
        }
        // second sync after a failed one can say Ok, but the lost bytes stay lost,
        // so nobody tries again
        if state.broken {
            return Err(io::Error::other("disk did not confirm the write"));
        }
        if state.saved >= change {
            return Ok(());
        }
        state.syncing = true;
        drop(state);

        let result = sync();

        let mut state = self.lock();
        state.syncing = false;
        match &result {
            Ok(saved) => state.saved = *saved,
            Err(_) => state.broken = true,
        }
        self.news.notify_all();
        result.map(|_| ())
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // nothing can panic while it is locked
        self.state.lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        },
        thread,
        time::Duration,
    };

    #[test]
    fn saved_change_needs_no_new_sync() {
        let saver = Saver::default();
        saver.wait(0, || panic!("nothing to save")).unwrap();
        saver.wait(1, || Ok(3)).unwrap();
        saver.wait(3, || panic!("3 is saved already")).unwrap();
    }

    #[test]
    fn clients_who_came_during_a_sync_share_the_next_one() {
        const OTHERS: u64 = 20;
        let saver = Arc::new(Saver::default());
        let written = Arc::new(AtomicU64::new(1));
        let syncs = Arc::new(AtomicU64::new(0));

        let sync = |saver: &Saver, change: u64, written: &AtomicU64, syncs: &AtomicU64| {
            saver.wait(change, || {
                let last = written.load(Ordering::SeqCst);
                syncs.fetch_add(1, Ordering::SeqCst);
                // first sync is slow: all others write their lines while it works
                while written.load(Ordering::SeqCst) <= OTHERS {
                    thread::sleep(Duration::from_millis(1));
                }
                Ok(last)
            })
        };

        thread::scope(|s| {
            s.spawn(|| sync(&saver, 1, &written, &syncs).unwrap());
            while syncs.load(Ordering::SeqCst) == 0 {
                thread::yield_now();
            }
            for _ in 0..OTHERS {
                s.spawn(|| {
                    let change = written.fetch_add(1, Ordering::SeqCst) + 1;
                    sync(&saver, change, &written, &syncs).unwrap();
                });
            }
        });

        // sync of change 1 began before the others, so it can't count for them
        assert_eq!(syncs.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn failed_sync_is_never_forgotten() {
        let saver = Saver::default();
        assert!(saver.wait(1, || Err(io::Error::other("bad disk"))).is_err());

        // disk says Ok now, but change 1 can be lost
        assert!(saver.wait(1, || Ok(1)).is_err());
        assert!(saver.wait(2, || Ok(2)).is_err());
    }

    #[test]
    fn failed_sync_fails_for_everyone_who_waits() {
        let saver = Saver::default();
        let started = AtomicU64::new(0);

        thread::scope(|s| {
            let first = s.spawn(|| {
                saver.wait(1, || {
                    started.store(1, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(50));
                    Err(io::Error::other("bad disk"))
                })
            });
            while started.load(Ordering::SeqCst) == 0 {
                thread::yield_now();
            }
            let others: Vec<_> = (2..10)
                .map(|n| {
                    s.spawn({
                        let saver = &saver;
                        move || saver.wait(n, || Ok(n))
                    })
                })
                .collect();

            assert!(first.join().unwrap().is_err());
            for other in others {
                assert!(other.join().unwrap().is_err());
            }
        });
    }
}
