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

fn main() {
    let listener = TcpListener::bind("127.0.0.1:8084").unwrap();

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
            // A failed accept must not kill the server.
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
            // Broken connection: drop this client only.
            Err(e) => {
                eprintln!("[{peer}] read failed: {e}");
                break;
            }
        };
        eprintln!("{peer}: {line}");

        let response = handle_line(&line, queue);
        eprintln!("{peer}: {response}");

        // Every response ends with '\n' so the client can find its end.
        if writeln!(writer, "{response}").is_err() {
            break;
        }
    }
}
