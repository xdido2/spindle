use std::{
    io::{BufReader, Write},
    net::{TcpListener, TcpStream},
};

use handlers::handle_line;
use queue::Queue;
use reader::{Line, read_line};

mod commands;
mod handlers;
mod queue;
mod reader;
mod storage;

const LOG_PATH: &str = "queue.log";
const MAX_LINE: usize = 1024 * 1024;

const BANNER: &str = r"
███████╗██████╗ ██╗███╗   ██╗██████╗ ██╗     ███████╗
██╔════╝██╔══██╗██║████╗  ██║██╔══██╗██║     ██╔════╝
███████╗██████╔╝██║██╔██╗ ██║██║  ██║██║     █████╗
╚════██║██╔═══╝ ██║██║╚██╗██║██║  ██║██║     ██╔══╝
███████║██║     ██║██║ ╚████║██████╔╝███████╗███████╗
╚══════╝╚═╝     ╚═╝╚═╝  ╚═══╝╚═════╝ ╚══════╝╚══════╝
";

fn main() {
    eprintln!("{BANNER}");
    eprintln!("  job queue server, v{}\n", env!("CARGO_PKG_VERSION"));

    let listener = TcpListener::bind("0.0.0.0:8084").unwrap();

    let mut queue = match Queue::open(LOG_PATH) {
        Ok(queue) => queue,
        Err(e) => {
            eprintln!("cannot open journal: {e}");
            std::process::exit(1);
        }
    };

    for stream in listener.incoming() {
        match stream {
            Ok(stream) => handle_conn(stream, &mut queue),
            // bad accept shouldn't kill the server
            Err(e) => eprintln!("accept failed: {e}"),
        }
    }
}

fn handle_conn(stream: TcpStream, queue: &mut Queue) {
    let peer = match stream.peer_addr() {
        Ok(addr) => addr.to_string(),
        Err(_) => "unknown".to_string(),
    };
    eprintln!("{peer} connected");

    // writer can borrow the same socket at once.
    let mut reader = BufReader::new(&stream);
    let mut writer = &stream;

    loop {
        let line = match read_line(&mut reader, MAX_LINE) {
            Ok(Some(line)) => line,
            Ok(None) => break,
            // broken connection, drop only this client
            Err(e) => {
                eprintln!("[{peer}] read failed: {e}");
                break;
            }
        };

        let response = match line {
            Line::Text(line) => {
                eprintln!("{peer}: {line}");
                handle_line(&line, queue)
            }
            Line::TooLong => format!("Err: line is longer than {MAX_LINE} bytes"),
            Line::NotUtf8 => "Err: line is not valid UTF-8".to_string(),
        };
        eprintln!("{peer}: {response}");

        // no reply here: change can be on disk or not, restart reads the truth
        if queue.is_broken() {
            eprintln!("journal is broken, stopping: {response}");
            std::process::exit(1);
        }
        // '\n' at the end, so client knows where reply ends
        if writeln!(writer, "{response}").is_err() {
            break;
        }
    }
}
