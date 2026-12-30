use std::{io, net::TcpListener};

use config::Config;
use logging::log;
use queue::Queue;
use server::Server;

mod commands;
mod config;
mod handlers;
mod logging;
mod queue;
mod reader;
mod saver;
mod server;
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

    let queue = Queue::open(&config.journal, config.rules.clone())
        .map_err(|e| format!("journal {}: {e}{}", config.journal, advice(&e)))?;

    let listener =
        TcpListener::bind(&config.addr).map_err(|e| format!("address {}: {e}", config.addr))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    if config.token.is_none() && !addr.ip().is_loopback() {
        log("warning: no SPINDLE_TOKEN, anyone who can reach this address controls the queue");
    }
    log(&format!("listening on {addr}"));

    Server::new(config, queue).run(&listener);
    Ok(())
}

// skipping a bad line would silently lose jobs, so a person decides
fn advice(e: &io::Error) -> &'static str {
    match e.kind() {
        io::ErrorKind::InvalidData => {
            "\nThe file is damaged or was changed by someone. Put back a good copy of it, \
             or move it away to start with an empty queue"
        }
        _ => "",
    }
}
