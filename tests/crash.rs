// Clients work, the server gets kill -9 in the middle, again and again.
// Whatever a client got OK for must be true at the end.
mod common;

use std::{
    collections::HashSet,
    env, io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use common::{Client, Server, fresh_dir};

const CLIENTS: usize = 4;

// What one client knows. "Sent" without a reply can be done or not, both are fine.
#[derive(Default)]
struct Seen {
    ids: Vec<u64>,
    add_sent: HashSet<String>,
    add_ok: HashSet<String>,
    confirm_sent: HashSet<String>,
    confirm_ok: HashSet<String>,
}

fn work(mut client: Client, name: &str, seen: &mut Seen, done: &AtomicUsize) -> io::Result<()> {
    // big jobs, so the journal is compacted during the test too
    let tail = "x".repeat(16 * 1024);

    for n in 0.. {
        let job = format!("{name}-{n}");
        seen.add_sent.insert(job.clone());
        let reply = client.try_request(&format!("ADD {job} {tail}"))?;
        seen.ids
            .push(reply.strip_prefix("OK ").unwrap().parse().unwrap());
        seen.add_ok.insert(job);
        done.fetch_add(1, Ordering::SeqCst);

        // two of three jobs are done, the rest stays in the queue
        if n % 3 == 0 {
            continue;
        }
        let reply = client.try_request("TAKE")?;
        let words: Vec<&str> = reply.split(' ').collect();
        if words[0] == "EMPTY" {
            continue;
        }
        let job = words[3].to_string();
        seen.confirm_sent.insert(job.clone());
        let reply = client.try_request(&format!("CONFIRM {} {}", words[1], words[2]))?;
        assert_eq!(reply, "OK");
        seen.confirm_ok.insert(job);
        done.fetch_add(1, Ordering::SeqCst);
    }
    Ok(())
}

#[test]
fn nothing_with_ok_is_lost_after_many_crashes() {
    // SPINDLE_CRASH_ROUNDS=100 cargo test --test crash
    let rounds = env::var("SPINDLE_CRASH_ROUNDS").map_or(6, |n| n.parse().unwrap());
    let never = [("SPINDLE_TIMEOUT_SECS", "3600")];
    let mut dir = fresh_dir();
    let mut all = Seen::default();

    for round in 0..rounds {
        let server = Server::start_in(dir, &never);
        let done = Arc::new(AtomicUsize::new(0));
        let clients: Vec<_> = (0..CLIENTS)
            .map(|n| {
                let client = server.connect();
                let done = Arc::clone(&done);
                thread::spawn(move || {
                    let mut seen = Seen::default();
                    // ends with an error when the server is killed
                    let _ = work(client, &format!("{round}-{n}"), &mut seen, &done);
                    seen
                })
            })
            .collect();

        // killed by the amount of work, not by the clock: disks are different
        let enough = 25 + round * 7 % 20;
        let deadline = Instant::now() + Duration::from_secs(30);
        while done.load(Ordering::SeqCst) < enough {
            assert!(Instant::now() < deadline, "server is too slow");
            thread::sleep(Duration::from_micros(300));
        }
        dir = server.crash();

        for client in clients {
            let seen = client.join().unwrap();
            all.ids.extend(seen.ids);
            all.add_sent.extend(seen.add_sent);
            all.add_ok.extend(seen.add_ok);
            all.confirm_sent.extend(seen.confirm_sent);
            all.confirm_ok.extend(seen.confirm_ok);
        }
    }

    // jobs left without a confirm come back after a second
    let server = Server::start_in(dir, &[("SPINDLE_TIMEOUT_SECS", "1")]);
    let mut client = server.connect();
    thread::sleep(Duration::from_millis(1100));
    let mut left = HashSet::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let reply = client.request("TAKE");
        if reply == "EMPTY" {
            break;
        }
        let words: Vec<&str> = reply.split(' ').collect();
        client.request(&format!("CONFIRM {} {}", words[1], words[2]));
        assert!(left.insert(words[3].to_string()), "job came twice");
        assert!(Instant::now() < deadline, "queue does not get empty");
    }

    println!(
        "{rounds} crashes, {} added, {} confirmed, {} left",
        all.add_ok.len(),
        all.confirm_ok.len(),
        left.len()
    );
    assert!(all.add_ok.len() + all.confirm_ok.len() >= rounds * 25);

    let lost: Vec<_> = all
        .add_ok
        .iter()
        .filter(|job| !left.contains(*job) && !all.confirm_sent.contains(*job))
        .collect();
    assert!(lost.is_empty(), "added with OK and lost: {lost:?}");

    let back: Vec<_> = all.confirm_ok.intersection(&left).collect();
    assert!(back.is_empty(), "confirmed with OK and came back: {back:?}");

    let unknown: Vec<_> = left.difference(&all.add_sent).collect();
    assert!(unknown.is_empty(), "nobody added these: {unknown:?}");

    let ids: HashSet<_> = all.ids.iter().collect();
    assert_eq!(ids.len(), all.ids.len(), "one id was given twice");
}
