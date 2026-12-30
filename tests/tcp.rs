use std::{
    env, fs,
    io::{self, BufRead, BufReader, Write},
    net::TcpStream,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicU32, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

static PORT_LOCK: Mutex<()> = Mutex::new(());
static NEXT_DIR: AtomicU32 = AtomicU32::new(0);
const ADDR: &str = "127.0.0.1:8084";

struct Server {
    child: Child,
    // The server runs in its own folder, so its journal never leaks between tests.
    dir: PathBuf,
    keep_dir: bool,
    _guard: MutexGuard<'static, ()>,
}

fn fresh_dir() -> PathBuf {
    let n = NEXT_DIR.fetch_add(1, Ordering::SeqCst);
    let dir = env::temp_dir().join(format!("spindle-tcp-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

impl Server {
    fn start() -> Server {
        Server::start_in(fresh_dir())
    }

    // Starts a server in an existing folder: its journal is replayed.
    fn start_in(dir: PathBuf) -> Server {
        let guard = PORT_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        assert!(
            TcpStream::connect(ADDR).is_err(),
            "port 8084 is already in use: stop the server you started by hand"
        );

        let mut child = Command::new(env!("CARGO_BIN_EXE_spindle"))
            .current_dir(&dir)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("failed to start the server binary");

        let deadline = Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(ADDR).is_err() {
            assert!(child.try_wait().unwrap().is_none(), "server exited early");
            assert!(Instant::now() < deadline, "server did not start in time");
            thread::sleep(Duration::from_millis(20));
        }

        Server {
            child,
            dir,
            keep_dir: false,
            _guard: guard,
        }
    }

    // Like `kill -9`: no goodbye, no flush. The folder (and journal) stays.
    fn crash(mut self) -> PathBuf {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.keep_dir = true;
        self.dir.clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if !self.keep_dir {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    fn connect() -> Client {
        let writer = TcpStream::connect(ADDR).unwrap();
        // A hung server must fail the test, not hang it.
        writer
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let reader = BufReader::new(writer.try_clone().unwrap());
        Client { reader, writer }
    }

    fn send_raw(&mut self, text: &str) {
        self.send_bytes(text.as_bytes());
    }

    fn send_bytes(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).unwrap();
    }

    fn try_read_line(&mut self) -> io::Result<String> {
        let mut line = String::new();
        if self.reader.read_line(&mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(line.trim_end().to_string())
    }

    fn read_line(&mut self) -> String {
        self.try_read_line().expect("no response from server")
    }

    // One command, one response line.
    fn request(&mut self, command: &str) -> String {
        self.send_raw(&format!("{command}\n"));
        self.read_line()
    }
}

#[test]
fn add_take_confirm_work_over_the_socket() {
    let _server = Server::start();
    let mut client = Client::connect();

    assert_eq!(client.request("ADD hello"), "OK 1");
    assert_eq!(client.request("ADD world"), "OK 2");
    assert_eq!(client.request("TAKE"), "OK 1 1 hello");
    assert_eq!(client.request("CONFIRM 1 1"), "OK");
    assert_eq!(client.request("CONFIRM 1 1"), "NOT_FOUND");
    assert_eq!(client.request("CONFIRM 99 1"), "NOT_FOUND");
}

#[test]
fn take_on_empty_queue_says_empty() {
    let _server = Server::start();
    let mut client = Client::connect();

    assert_eq!(client.request("TAKE"), "EMPTY");
}

#[test]
fn several_commands_in_one_write_get_several_answers() {
    let _server = Server::start();
    let mut client = Client::connect();

    client.send_raw("ADD a\nADD b\nTAKE\n");

    assert_eq!(client.read_line(), "OK 1");
    assert_eq!(client.read_line(), "OK 2");
    assert_eq!(client.read_line(), "OK 1 1 a");
}

#[test]
fn one_command_split_across_writes_is_still_one_command() {
    let _server = Server::start();
    let mut client = Client::connect();

    client.send_raw("AD");
    thread::sleep(Duration::from_millis(100));
    client.send_raw("D hel");
    thread::sleep(Duration::from_millis(100));
    client.send_raw("lo\n");

    assert_eq!(client.read_line(), "OK 1");
    assert_eq!(client.request("TAKE"), "OK 1 1 hello");
}

#[test]
fn bad_input_gets_an_error_and_keeps_the_connection() {
    let _server = Server::start();
    let mut client = Client::connect();

    assert!(client.request("BOGUS").starts_with("Err"));
    assert!(client.request("").starts_with("Err"));
    assert!(client.request("ADD").starts_with("Err"));
    assert!(client.request("CONFIRM abc 1").starts_with("Err"));

    // Still alive and the queue is untouched.
    assert_eq!(client.request("ADD ok"), "OK 1");
}

#[test]
fn crlf_line_endings_are_accepted() {
    let _server = Server::start();
    let mut client = Client::connect();

    client.send_raw("ADD hi\r\n");

    assert_eq!(client.read_line(), "OK 1");
}

#[test]
fn queue_state_survives_a_reconnect() {
    let _server = Server::start();

    let mut first = Client::connect();
    assert_eq!(first.request("ADD keep"), "OK 1");
    drop(first);

    let mut second = Client::connect();
    assert_eq!(second.request("TAKE"), "OK 1 1 keep");
}

#[test]
fn command_cut_by_a_disconnect_is_not_executed() {
    let _server = Server::start();

    let mut client = Client::connect();
    for n in 1..=12 {
        assert_eq!(client.request("ADD x"), format!("OK {n}"));
        client.request("TAKE");
    }

    // it wanted to say CONFIRM 1 12, and try 1 of job 1 is real
    client.send_raw("CONFIRM 1 1");
    drop(client);

    let mut next = Client::connect();
    assert_eq!(next.request("CONFIRM 1 1"), "OK");
}

#[test]
fn too_long_line_gets_an_error_and_keeps_the_connection() {
    let _server = Server::start();
    let mut client = Client::connect();

    client.send_raw("ADD ");
    for _ in 0..3 {
        client.send_bytes(&[b'x'; 1024 * 1024]);
    }
    client.send_raw("\n");

    assert!(client.read_line().starts_with("Err: line is longer"));
    assert_eq!(client.request("TAKE"), "EMPTY");
}

#[test]
fn bad_utf8_gets_an_error_and_keeps_the_connection() {
    let _server = Server::start();
    let mut client = Client::connect();

    client.send_bytes(b"ADD \xff\xfe\n");

    assert!(
        client
            .read_line()
            .starts_with("Err: line is not valid UTF-8")
    );
    assert_eq!(client.request("TAKE"), "EMPTY");
}

#[test]
fn second_client_waits_until_the_first_one_leaves() {
    let _server = Server::start();

    let mut first = Client::connect();
    assert_eq!(first.request("ADD x"), "OK 1");

    // The server is single-threaded and busy with `first`.
    let mut second = Client::connect();
    second
        .writer
        .set_read_timeout(Some(Duration::from_millis(300)))
        .unwrap();
    second.send_raw("TAKE\n");
    assert!(
        second.try_read_line().is_err(),
        "second client got an answer too early"
    );

    drop(first);

    second
        .writer
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    assert_eq!(second.read_line(), "OK 1 1 x");
}

#[test]
fn state_survives_a_killed_server() {
    let server = Server::start();
    let mut client = Client::connect();

    assert_eq!(client.request("ADD a"), "OK 1");
    assert_eq!(client.request("ADD b"), "OK 2");
    assert_eq!(client.request("ADD c"), "OK 3");
    assert_eq!(client.request("TAKE"), "OK 1 1 a");
    assert_eq!(client.request("CONFIRM 1 1"), "OK");
    assert_eq!(client.request("TAKE"), "OK 2 1 b");

    let dir = server.crash();
    drop(client);

    let _server = Server::start_in(dir);
    let mut client = Client::connect();

    // 1 was confirmed, 2 is still in progress, 3 is still waiting.
    assert_eq!(client.request("TAKE"), "OK 3 1 c");
    assert_eq!(client.request("TAKE"), "EMPTY");
    assert_eq!(client.request("CONFIRM 2 1"), "OK");
    assert_eq!(client.request("CONFIRM 1 1"), "NOT_FOUND");
    // Ids go on after the old ones.
    assert_eq!(client.request("ADD d"), "OK 4");
}
