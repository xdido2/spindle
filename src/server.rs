use std::{
    io::{self, BufReader, Write},
    net::{TcpListener, TcpStream},
    process,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use crate::{
    commands::{Command, QueueCommands, parse_command},
    config::{Config, MIN_LINE},
    handlers::run_command,
    logging::log,
    queue::Queue,
    reader::{Line, read_line},
    saver::Saver,
};

// client that doesn't read its replies is dropped after this
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);

// journal deleted by someone comes back after this, even if clients are silent
const JOURNAL_CHECK_PAUSE: Duration = Duration::from_secs(1);

// time to say AUTH, strangers must not hold places for long
const AUTH_TIMEOUT: Duration = Duration::from_secs(10);

pub struct Server {
    config: Config,
    queue: Mutex<Queue>,
    saver: Saver,
    clients: AtomicUsize,
}

impl Server {
    pub fn new(config: Config, queue: Queue) -> Server {
        Server {
            config,
            queue: Mutex::new(queue),
            saver: Saver::default(),
            clients: AtomicUsize::new(0),
        }
    }

    // one thread for one client, they meet only at the queue lock
    pub fn run(self, listener: &TcpListener) {
        let server = Arc::new(self);

        let watcher = Arc::clone(&server);
        if let Err(e) = thread::Builder::new().spawn(move || watcher.watch_journal()) {
            stop(&format!("cannot start a thread for the journal: {e}"));
        }

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => start_client(&server, stream),
                // bad accept shouldn't kill the server
                Err(e) => {
                    log(&format!("accept failed: {e}"));
                    // no free sockets: without a pause this loop eats the CPU
                    thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }

    fn watch_journal(&self) {
        let mut last_problem = String::new();
        let mut last_change = 0;
        loop {
            thread::sleep(JOURNAL_CHECK_PAUSE);

            let mut queue = self.lock_queue();
            let problem = match queue.check_journal() {
                Ok(()) => String::new(),
                Err(e) => format!("journal cannot be saved: {e}"),
            };
            // nobody works for a second
            if queue.last_change() == last_change {
                queue.trim_journal();
            }
            last_change = queue.last_change();
            if queue.is_broken() {
                stop("journal is broken");
            }
            drop(queue);

            // same problem every second is one line in the log
            if !problem.is_empty() && problem != last_problem {
                log(&problem);
            }
            last_problem = problem;
        }
    }

    fn talk(&self, stream: &TcpStream, peer: &str) -> io::Result<()> {
        let mut session = Session {
            trusted: self.config.token.is_none(),
            over: false,
        };
        stream.set_nodelay(true)?;

        // writer can borrow the same socket at once.
        let mut reader = BufReader::new(stream);
        let mut writer = stream;

        while !session.over {
            // stranger gets less time and less memory
            let (idle, max_line) = if session.trusted {
                (self.config.idle, self.config.max_line)
            } else {
                (self.config.idle.min(AUTH_TIMEOUT), MIN_LINE)
            };
            stream.set_read_timeout(Some(idle))?;

            let mut reply = match read_line(&mut reader, max_line)? {
                Some(Line::Text(line)) => self.answer(&line, peer, &mut session),
                Some(Line::TooLong) => format!("Err: line is longer than {max_line} bytes"),
                Some(Line::NotUtf8) => "Err: line is not valid UTF-8".to_string(),
                None => break,
            };

            // '\n' at the end, so client knows where reply ends
            reply.push('\n');
            writer.write_all(reply.as_bytes())?;
        }

        Ok(())
    }

    fn answer(&self, line: &str, peer: &str, session: &mut Session) -> String {
        let command = match parse_command(line) {
            Ok(command) => command,
            Err(msg) => return format!("Err: {msg}"),
        };
        let name = command.to_string();

        let reply = match command {
            // no lock here, so PING works while disk is slow
            Command::Ping => "PONG".to_string(),
            Command::Auth(token) => match &self.config.token {
                None => "Err: this server has no token".to_string(),
                Some(right) if right.is(&token) => {
                    session.trusted = true;
                    "OK".to_string()
                }
                Some(_) => {
                    log(&format!("[{peer}] wrong token"));
                    session.over = true;
                    "Err: wrong token".to_string()
                }
            },
            Command::Queue(_) if !session.trusted => "Err: say AUTH <token> first".to_string(),
            Command::Queue(command) => self.run_on_queue(command).unwrap_or_else(|msg| {
                log(&msg);
                format!("Err: {msg}")
            }),
        };

        if self.config.verbose {
            log(&format!("[{peer}] {name} -> {}", without_payload(&reply)));
        }
        reply
    }

    fn run_on_queue(&self, command: QueueCommands) -> Result<String, String> {
        let mut queue = self.lock_queue();
        let result = run_command(command, &mut queue);

        // no reply here: change can be on disk or not, restart reads the truth
        if queue.is_broken() {
            stop(&format!(
                "journal is broken: {}",
                result.err().unwrap_or_default()
            ));
        }
        let change = queue.last_change();
        drop(queue);

        // Every reply waits, EMPTY and NOT_FOUND too: they can be about a change
        // of other client that is not on disk yet
        if let Err(e) = self.saver.wait(change, || self.sync_journal()) {
            stop(&format!("journal is broken: {e}"));
        }
        result
    }

    // gives number of the last change that is on disk now
    fn sync_journal(&self) -> io::Result<u64> {
        let queue = self.lock_queue();
        let (change, disk) = (queue.last_change(), queue.journal_disk());
        // others can use the queue while the disk works
        drop(queue);

        if let Some(disk) = disk {
            disk.sync()?;
        }
        Ok(change)
    }

    fn lock_queue(&self) -> MutexGuard<'_, Queue> {
        match self.queue.lock() {
            Ok(queue) => queue,
            // some thread panicked in the middle of a change
            Err(_) => stop("queue state is unknown"),
        }
    }
}

struct Session {
    trusted: bool, // said the right token or no token is needed
    over: bool,    // close after this reply
}

// queue in memory can't be trusted, but the journal can: next start replays it
fn stop(why: &str) -> ! {
    log(&format!("stopping: {why}"));
    process::exit(1);
}

fn start_client(server: &Arc<Server>, stream: TcpStream) {
    let _ = stream.set_write_timeout(Some(WRITE_TIMEOUT));

    let Some(seat) = Seat::take(server) else {
        let _ = (&stream).write_all(b"Err: too many clients\n");
        return;
    };

    let client = thread::Builder::new().spawn(move || {
        let peer = match stream.peer_addr() {
            Ok(addr) => addr.to_string(),
            Err(_) => "unknown".to_string(),
        };
        let result = seat.server.talk(&stream, &peer);

        // broken or silent connection, drop only this client
        if let Err(e) = result
            && seat.server.config.verbose
        {
            log(&format!("[{peer}] dropped: {e}"));
        }
    });

    if let Err(e) = client {
        log(&format!("cannot start a thread for a client: {e}"));
    }
}

// place of one client, free again on drop, even if its thread panics
struct Seat {
    server: Arc<Server>,
}

impl Seat {
    fn take(server: &Arc<Server>) -> Option<Seat> {
        // only the accept loop takes seats, so nobody comes between check and add
        if server.clients.load(Ordering::SeqCst) >= server.config.max_clients {
            return None;
        }
        server.clients.fetch_add(1, Ordering::SeqCst);
        Some(Seat {
            server: Arc::clone(server),
        })
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        self.server.clients.fetch_sub(1, Ordering::SeqCst);
    }
}

// payload can be private and never goes to logs, it is always after 3 words
fn without_payload(reply: &str) -> String {
    let words: Vec<&str> = reply.split(' ').take(3).collect();
    words.join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        queue::Rules,
        storage::{encode_event, fake_disk::FakeDisk, load_events},
    };
    use std::{collections::HashSet, fs, sync::atomic::AtomicBool};

    fn server_on(disk: &FakeDisk) -> Server {
        let config = Config {
            addr: String::new(),
            journal: String::new(),
            rules: Rules::default(),
            max_line: MIN_LINE,
            max_clients: 1,
            idle: Duration::from_secs(1),
            token: None,
            verbose: false,
        };
        Server::new(config, Queue::on_disk(disk))
    }

    fn say(server: &Server, line: &str) -> String {
        let mut session = Session {
            trusted: true,
            over: false,
        };
        server.answer(line, "test", &mut session)
    }

    // kill -9 can't check it: OS cache survives it, so a forgotten sync is not seen
    #[test]
    fn power_cut_at_any_moment_loses_nothing_with_ok() {
        let disk = FakeDisk::default();
        disk.0.lock().unwrap().sync_time = Duration::from_millis(2);
        let server = server_on(&disk);
        // lines of the journal that some client has a reply about
        let promised = Mutex::new(Vec::new());
        let over = AtomicBool::new(false);

        let dir = std::env::temp_dir().join(format!("spindle-{}-power", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("queue.log").to_string_lossy().into_owned();
        let mut seed: u64 = 88172645463325252;
        let mut coin = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed.is_multiple_of(2)
        };

        thread::scope(|s| {
            for name in 0..8 {
                let (server, promised, over) = (&server, &promised, &over);
                s.spawn(move || {
                    let promise = |line: String| promised.lock().unwrap().push(line);
                    for n in 0.. {
                        if over.load(Ordering::SeqCst) {
                            break;
                        }
                        let reply = say(server, &format!("ADD job-{name}-{n}"));
                        let id = reply.strip_prefix("OK ").unwrap();
                        promise(format!("ADD {id} job-{name}-{n}"));

                        // every client adds before it takes, so there is always a job
                        let reply = say(server, "TAKE");
                        let words: Vec<&str> = reply.split(' ').collect();
                        promise(format!("TAKE {}", words[1]));

                        let reply = say(server, &format!("CONFIRM {} {}", words[1], words[2]));
                        assert_eq!(reply, "OK");
                        promise(format!("CONFIRM {}", words[1]));
                    }
                });
            }

            let mut checked = 0;
            for _ in 0..40 {
                thread::sleep(Duration::from_millis(3));
                // promises first: what comes after them can only add lines to the disk
                let promised = promised.lock().unwrap().clone();
                fs::write(&path, disk.power_cut(&mut coin)).unwrap();

                let left = load_events(&path).map(|events| {
                    let lines: HashSet<String> = events.iter().map(encode_event).collect();
                    promised.iter().find(|line| !lines.contains(*line)).cloned()
                });
                let start = Queue::open(&path, Rules::default()).map(|_| ());
                if !matches!((&left, &start), (Ok(None), Ok(()))) {
                    over.store(true, Ordering::SeqCst);
                }
                assert_eq!(left.unwrap(), None, "client has a reply, disk has nothing");
                start.expect("server starts by itself");
                checked = promised.len();
            }
            over.store(true, Ordering::SeqCst);
            assert!(checked > 100, "only {checked} replies");
        });

        // some cuts were in the middle of a few lines, so the test was not too easy
        assert!(fs::exists(format!("{path}.damaged")).unwrap());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn reply_about_a_change_of_other_client_waits_for_the_disk_too() {
        let disk = FakeDisk::default();
        disk.0.lock().unwrap().sync_time = Duration::from_millis(50);
        let server = server_on(&disk);

        thread::scope(|s| {
            s.spawn(|| say(&server, "ADD a"));
            while disk.text().is_empty() {
                thread::yield_now();
            }
            // job is in memory, but a power cut now would erase it
            assert_eq!(disk.synced_text(), "");
            assert!(say(&server, "STATS").starts_with("OK waiting=1"));
            assert_eq!(disk.synced_text(), "ADD 1 a\n");
        });
    }
}
