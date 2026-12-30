// every test file uses its own part of this
#![allow(dead_code)]

use std::{
    env, fs,
    io::{self, BufRead, BufReader, Write},
    net::TcpStream,
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    thread,
    time::Duration,
};

static NEXT_DIR: AtomicU32 = AtomicU32::new(0);

pub fn fresh_dir() -> PathBuf {
    let n = NEXT_DIR.fetch_add(1, Ordering::SeqCst);
    let dir = env::temp_dir().join(format!("spindle-tcp-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

// Free port and only the settings from the test.
pub fn command(dir: &PathBuf, vars: &[(&str, &str)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_spindle"));
    command
        .current_dir(dir)
        .env_clear()
        .env("SPINDLE_ADDR", "127.0.0.1:0")
        .envs(vars.iter().copied())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    command
}

// For servers that must refuse to start.
pub fn run_to_exit(dir: &PathBuf, vars: &[(&str, &str)]) -> Output {
    command(dir, vars).output().unwrap()
}

pub struct Server {
    child: Child,
    pub addr: String,
    // The server runs in its own folder, so its journal never leaks between tests.
    pub dir: PathBuf,
    keep_dir: bool,
    logs: Arc<Mutex<String>>,
}

impl Server {
    pub fn start() -> Server {
        Server::start_with(&[])
    }

    pub fn start_with(vars: &[(&str, &str)]) -> Server {
        Server::start_in(fresh_dir(), vars)
    }

    // Starts a server in an existing folder: its journal is replayed.
    pub fn start_in(dir: PathBuf, vars: &[(&str, &str)]) -> Server {
        let mut child = command(&dir, vars)
            .spawn()
            .expect("failed to start the server binary");

        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut start_logs = String::new();
        let addr = loop {
            let mut line = String::new();
            let n = stderr.read_line(&mut line).unwrap();
            assert!(n > 0, "server exited early:\n{start_logs}");
            start_logs.push_str(&line);
            if let Some(addr) = line.trim().strip_prefix("listening on ") {
                break addr.to_string();
            }
        };

        // Somebody has to read the logs, or the pipe gets full.
        let logs = Arc::new(Mutex::new(start_logs));
        let sink = Arc::clone(&logs);
        thread::spawn(move || {
            for line in stderr.lines().map_while(Result::ok) {
                sink.lock().unwrap().push_str(&format!("{line}\n"));
            }
        });

        Server {
            child,
            addr,
            dir,
            keep_dir: false,
            logs,
        }
    }

    pub fn connect(&self) -> Client {
        Client::connect(&self.addr)
    }

    pub fn logs(&self) -> String {
        self.logs.lock().unwrap().clone()
    }

    pub fn is_running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    // Like `kill -9`: no goodbye, no flush. The folder (and journal) stays.
    pub fn crash(mut self) -> PathBuf {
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

pub struct Client {
    reader: BufReader<TcpStream>,
    pub writer: TcpStream,
}

impl Client {
    pub fn connect(addr: &str) -> Client {
        let writer = TcpStream::connect(addr).unwrap();
        // A hung server must fail the test, not hang it.
        writer
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let reader = BufReader::new(writer.try_clone().unwrap());
        Client { reader, writer }
    }

    pub fn send_raw(&mut self, text: &str) {
        self.send_bytes(text.as_bytes());
    }

    pub fn send_bytes(&mut self, bytes: &[u8]) {
        self.writer.write_all(bytes).unwrap();
    }

    pub fn try_read_line(&mut self) -> io::Result<String> {
        let mut line = String::new();
        if self.reader.read_line(&mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(line.trim_end().to_string())
    }

    pub fn read_line(&mut self) -> String {
        self.try_read_line().expect("no response from server")
    }

    // One command, one response line.
    pub fn request(&mut self, command: &str) -> String {
        self.send_raw(&format!("{command}\n"));
        self.read_line()
    }

    // For servers that can die in the middle.
    pub fn try_request(&mut self, command: &str) -> io::Result<String> {
        self.writer.write_all(format!("{command}\n").as_bytes())?;
        self.try_read_line()
    }
}
