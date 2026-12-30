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
    clients: AtomicUsize,
}

impl Server {
    pub fn new(config: Config, queue: Queue) -> Server {
        Server {
            config,
            queue: Mutex::new(queue),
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
        loop {
            thread::sleep(JOURNAL_CHECK_PAUSE);

            let mut queue = self.lock_queue();
            let problem = match queue.check_journal() {
                Ok(()) => String::new(),
                Err(e) => format!("journal cannot be saved: {e}"),
            };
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
        result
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
