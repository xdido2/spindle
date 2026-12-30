use std::{
    io::{BufReader, Write},
    net::{TcpListener, TcpStream},
};

use config::Config;
use handlers::handle_line;
use logging::log;
use queue::Queue;
use reader::{Line, read_line};

mod commands;
mod config;
mod handlers;
mod logging;
mod queue;
mod reader;
mod storage;

const BANNER: &str = r"
███████╗██████╗ ██╗███╗   ██╗██████╗ ██╗     ███████╗
██╔════╝██╔══██╗██║████╗  ██║██╔══██╗██║     ██╔════╝
███████╗██████╔╝██║██╔██╗ ██║██║  ██║██║     █████╗
╚════██║██╔═══╝ ██║██║╚██╗██║██║  ██║██║     ██╔══╝
███████║██║     ██║██║ ╚████║██████╔╝███████╗███████╗
╚══════╝╚═╝     ╚═╝╚═╝  ╚═══╝╚═════╝ ╚══════╝╚══════╝
";

fn main() {
    log(BANNER);
    log(&format!(
        "  job queue server, v{}\n",
        env!("CARGO_PKG_VERSION")
    ));

    if let Err(msg) = run() {
        log(&format!("cannot start: {msg}"));
        std::process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let config = Config::from_env()?;

    let mut queue = Queue::open(&config.journal, config.rules.clone())
        .map_err(|e| format!("journal {}: {e}", config.journal))?;

    let listener =
        TcpListener::bind(&config.addr).map_err(|e| format!("address {}: {e}", config.addr))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    log(&format!("listening on {addr}"));

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => handle_conn(stream, &mut queue, &config),
            // bad accept shouldn't kill the server
            Err(e) => log(&format!("accept failed: {e}")),
        }
    }

    Ok(())
}

fn handle_conn(stream: TcpStream, queue: &mut Queue, config: &Config) {
    let peer = match stream.peer_addr() {
        Ok(addr) => addr.to_string(),
        Err(_) => "unknown".to_string(),
    };

    // writer can borrow the same socket at once.
    let mut reader = BufReader::new(&stream);
    let mut writer = &stream;

    loop {
        let line = match read_line(&mut reader, config.max_line) {
            Ok(Some(line)) => line,
            Ok(None) => break,
            // broken connection, drop only this client
            Err(e) => {
                log(&format!("[{peer}] read failed: {e}"));
                break;
            }
        };

        let response = match line {
            Line::Text(line) => handle_line(&line, queue),
            Line::TooLong => format!("Err: line is longer than {} bytes", config.max_line),
            Line::NotUtf8 => "Err: line is not valid UTF-8".to_string(),
        };
        if config.verbose {
            log(&format!("[{peer}] {}", without_payload(&response)));
        }

        // no reply here: change can be on disk or not, restart reads the truth
        if queue.is_broken() {
            log(&format!("journal is broken, stopping: {response}"));
            std::process::exit(1);
        }
        // '\n' at the end, so client knows where reply ends
        if writeln!(writer, "{response}").is_err() {
            break;
        }
    }
}

// payload can be private and never goes to logs, it is always after 3 words
fn without_payload(response: &str) -> String {
    let words: Vec<&str> = response.split(' ').take(3).collect();
    words.join(" ")
}
