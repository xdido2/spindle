use std::{
    io::{BufReader, prelude::*},
    net::{TcpListener, TcpStream},
};

use handlers::handle_line;
use queue::Queue;

mod commands;
mod handlers;
mod queue;
mod storage;

const LOG_PATH: &str = "queue.log";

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
    let reader = BufReader::new(&stream);
    let mut writer = &stream;

    for line in reader.lines() {
        let line = match line {
            Ok(line) => line,
            // broken connection, drop only this client
            Err(e) => {
                eprintln!("[{peer}] read failed: {e}");
                break;
            }
        };
        eprintln!("{peer}: {line}");

        let response = handle_line(&line, queue);
        // no reply here: change can be on disk or not, restart reads the truth
        if queue.is_broken() {
            eprintln!("journal is broken, stopping: {response}");
            std::process::exit(1);
        }
        eprintln!("{peer}: {response}");

        // '\n' at the end, so client knows where reply ends
        if writeln!(writer, "{response}").is_err() {
            break;
        }
    }
}
