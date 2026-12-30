mod common;

use std::{
    fs,
    io::{BufRead, BufReader},
    thread,
    time::Duration,
};

use common::{Client, Server, command, fresh_dir, run_to_exit};

#[test]
fn add_take_confirm_work_over_the_socket() {
    let server = Server::start();
    let mut client = server.connect();

    assert_eq!(client.request("ADD hello"), "OK 1");
    assert_eq!(client.request("ADD world"), "OK 2");
    assert_eq!(client.request("TAKE"), "OK 1 1 hello");
    assert_eq!(client.request("CONFIRM 1 1"), "OK");
    assert_eq!(client.request("CONFIRM 1 1"), "NOT_FOUND");
    assert_eq!(client.request("CONFIRM 99 1"), "NOT_FOUND");
}

#[test]
fn take_on_empty_queue_says_empty() {
    let server = Server::start();
    let mut client = server.connect();

    assert_eq!(client.request("TAKE"), "EMPTY");
}

#[test]
fn several_commands_in_one_write_get_several_answers() {
    let server = Server::start();
    let mut client = server.connect();

    client.send_raw("ADD a\nADD b\nTAKE\n");

    assert_eq!(client.read_line(), "OK 1");
    assert_eq!(client.read_line(), "OK 2");
    assert_eq!(client.read_line(), "OK 1 1 a");
}

#[test]
fn one_command_split_across_writes_is_still_one_command() {
    let server = Server::start();
    let mut client = server.connect();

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
    let server = Server::start();
    let mut client = server.connect();

    assert!(client.request("BOGUS").starts_with("Err"));
    assert!(client.request("").starts_with("Err"));
    assert!(client.request("ADD").starts_with("Err"));
    assert!(client.request("CONFIRM abc 1").starts_with("Err"));

    // Still alive and the queue is untouched.
    assert_eq!(client.request("ADD ok"), "OK 1");
}

#[test]
fn crlf_line_endings_are_accepted() {
    let server = Server::start();
    let mut client = server.connect();

    client.send_raw("ADD hi\r\n");

    assert_eq!(client.read_line(), "OK 1");
}

#[test]
fn queue_state_survives_a_reconnect() {
    let server = Server::start();

    let mut first = server.connect();
    assert_eq!(first.request("ADD keep"), "OK 1");
    drop(first);

    let mut second = server.connect();
    assert_eq!(second.request("TAKE"), "OK 1 1 keep");
}

#[test]
fn command_cut_by_a_disconnect_is_not_executed() {
    let server = Server::start();

    let mut client = server.connect();
    for n in 1..=12 {
        assert_eq!(client.request("ADD x"), format!("OK {n}"));
        client.request("TAKE");
    }

    // it wanted to say CONFIRM 1 12, and try 1 of job 1 is real
    client.send_raw("CONFIRM 1 1");
    drop(client);

    let mut next = server.connect();
    assert_eq!(next.request("CONFIRM 1 1"), "OK");
}

#[test]
fn too_long_line_gets_an_error_and_keeps_the_connection() {
    let server = Server::start();
    let mut client = server.connect();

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
    let server = Server::start();
    let mut client = server.connect();

    client.send_bytes(b"ADD \xff\xfe\n");

    assert!(
        client
            .read_line()
            .starts_with("Err: line is not valid UTF-8")
    );
    assert_eq!(client.request("TAKE"), "EMPTY");
}

#[test]
fn ping_does_not_touch_the_queue() {
    let server = Server::start();
    let mut client = server.connect();

    assert_eq!(client.request("ADD a"), "OK 1");
    assert_eq!(client.request("PING"), "PONG");
    assert_eq!(client.request("ping\r"), "PONG");
    assert_eq!(client.request("ADD b"), "OK 2");
    assert_eq!(client.request("TAKE"), "OK 1 1 a");
}

#[test]
fn silent_client_does_not_block_the_others() {
    let server = Server::start();
    let mut silent = server.connect();
    silent.send_raw("ADD half of a comm");

    let mut second = server.connect();
    assert_eq!(second.request("PING"), "PONG");
    assert_eq!(second.request("ADD x"), "OK 1");

    silent.send_raw("and\n");
    assert_eq!(silent.read_line(), "OK 2");
}

#[test]
fn every_job_goes_to_only_one_of_many_workers() {
    const JOBS: usize = 200;
    let server = Server::start();
    let mut producer = server.connect();
    for n in 0..JOBS {
        producer.request(&format!("ADD {n}"));
    }

    let workers: Vec<_> = (0..8)
        .map(|_| {
            let mut client = server.connect();
            thread::spawn(move || {
                let mut done = Vec::new();
                loop {
                    let reply = client.request("TAKE");
                    if reply == "EMPTY" {
                        return done;
                    }
                    let words: Vec<&str> = reply.split(' ').collect();
                    let confirm = format!("CONFIRM {} {}", words[1], words[2]);
                    assert_eq!(client.request(&confirm), "OK");
                    done.push(words[3].parse::<usize>().unwrap());
                }
            })
        })
        .collect();

    let mut done: Vec<usize> = workers
        .into_iter()
        .flat_map(|worker| worker.join().unwrap())
        .collect();
    done.sort_unstable();
    assert_eq!(done, (0..JOBS).collect::<Vec<_>>());
}

#[test]
fn clients_over_the_limit_are_refused_until_a_place_is_free() {
    let server = Server::start_with(&[("SPINDLE_MAX_CLIENTS", "2")]);
    let mut first = server.connect();
    let mut second = server.connect();
    assert_eq!(first.request("PING"), "PONG");
    assert_eq!(second.request("PING"), "PONG");

    let mut third = server.connect();
    assert_eq!(third.read_line(), "Err: too many clients");
    assert!(third.try_read_line().is_err());

    drop(first);
    let place_is_free = (0..50).any(|_| {
        thread::sleep(Duration::from_millis(20));
        matches!(server.connect().try_request("PING"), Ok(reply) if reply == "PONG")
    });
    assert!(place_is_free);
}

#[test]
fn silent_client_is_dropped_after_the_idle_time() {
    let server = Server::start_with(&[("SPINDLE_IDLE_SECS", "1")]);
    let mut client = server.connect();
    assert_eq!(client.request("PING"), "PONG");

    // closed by the server, not by the 5 second timeout of the test client
    let err = client.try_read_line().unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
}

#[test]
fn state_survives_a_killed_server() {
    let server = Server::start();
    let mut client = server.connect();

    assert_eq!(client.request("ADD a"), "OK 1");
    assert_eq!(client.request("ADD b"), "OK 2");
    assert_eq!(client.request("ADD c"), "OK 3");
    assert_eq!(client.request("TAKE"), "OK 1 1 a");
    assert_eq!(client.request("CONFIRM 1 1"), "OK");
    assert_eq!(client.request("TAKE"), "OK 2 1 b");

    let dir = server.crash();
    drop(client);

    let server = Server::start_in(dir, &[]);
    let mut client = server.connect();

    // 1 was confirmed, 2 is still in progress, 3 is still waiting.
    assert_eq!(client.request("TAKE"), "OK 3 1 c");
    assert_eq!(client.request("TAKE"), "EMPTY");
    assert_eq!(client.request("CONFIRM 2 1"), "OK");
    assert_eq!(client.request("CONFIRM 1 1"), "NOT_FOUND");
    // Ids go on after the old ones.
    assert_eq!(client.request("ADD d"), "OK 4");
}

// somebody cleans the file in an editor, jobs move on, then the server is restarted
#[test]
fn journal_emptied_under_a_working_server_loses_nothing() {
    let server = Server::start_with(&[("SPINDLE_TIMEOUT_SECS", "1")]);
    let mut client = server.connect();
    assert_eq!(client.request("ADD a"), "OK 1");
    assert_eq!(client.request("ADD b"), "OK 2");
    assert_eq!(client.request("TAKE"), "OK 1 1 a");

    fs::write(server.dir.join("queue.log"), "").unwrap();
    thread::sleep(Duration::from_millis(1100));
    // 1 expired, so its return to the queue is written first
    assert_eq!(client.request("TAKE"), "OK 2 1 b");
    assert_eq!(client.request("ADD c"), "OK 3");
    assert!(server.logs().contains("deleted or changed"));

    let server = Server::start_in(server.crash(), &[]);
    let mut client = server.connect();
    assert_eq!(client.request("CONFIRM 2 1"), "OK");
    assert_eq!(client.request("TAKE"), "OK 1 2 a");
    assert_eq!(client.request("TAKE"), "OK 3 1 c");
}

#[test]
fn deleted_journal_comes_back_while_clients_are_silent() {
    let server = Server::start();
    assert_eq!(server.connect().request("ADD a"), "OK 1");

    let journal = server.dir.join("queue.log");
    fs::remove_file(&journal).unwrap();
    let back = (0..50).any(|_| {
        thread::sleep(Duration::from_millis(100));
        journal.exists()
    });
    assert!(back, "logs: {}", server.logs());

    let server = Server::start_in(server.crash(), &[]);
    assert_eq!(server.connect().request("TAKE"), "OK 1 1 a");
}

#[test]
fn settings_come_from_the_environment() {
    let server = Server::start_with(&[
        ("SPINDLE_JOURNAL", "jobs.log"),
        ("SPINDLE_TIMEOUT_SECS", "1"),
        ("SPINDLE_MAX_TRIES", "1"),
        ("SPINDLE_MAX_JOBS", "1"),
        ("SPINDLE_MAX_LINE_BYTES", "1024"),
    ]);
    let mut client = server.connect();

    assert_eq!(client.request("ADD a"), "OK 1");
    assert!(client.request("ADD b").contains("queue is full"));
    assert!(client.request(&"x".repeat(1025)).contains("1024 bytes"));
    assert!(server.dir.join("jobs.log").exists());

    assert_eq!(client.request("TAKE"), "OK 1 1 a");
    thread::sleep(Duration::from_millis(1100));
    assert_eq!(client.request("TAKE"), "EMPTY");
    assert_eq!(client.request("CONFIRM 1 1"), "EXPIRED");
}

#[test]
fn bad_start_says_why_and_exits_with_1() {
    let running = Server::start();
    let dir = fresh_dir();
    fs::write(dir.join("broken.log"), "NONSENSE\n").unwrap();

    let cases = [
        (&dir, ("SPINDLE_MAX_TRIES", "many"), "SPINDLE_MAX_TRIES"),
        (&dir, ("SPINDLE_ADDR", running.addr.as_str()), "address"),
        (&dir, ("SPINDLE_JOURNAL", "broken.log"), "line 1"),
        (
            &dir,
            ("SPINDLE_JOURNAL", "broken.log"),
            "Put back a good copy",
        ),
        (&running.dir, ("SPINDLE_VERBOSE", "0"), "other server"),
    ];
    for (dir, var, expected) in cases {
        let output = run_to_exit(dir, &[var]);
        let logs = String::from_utf8_lossy(&output.stderr);

        assert_eq!(output.status.code(), Some(1), "{var:?}");
        assert!(logs.contains(expected), "{var:?} got: {logs}");
        assert!(!logs.contains("panicked"), "{var:?} got: {logs}");
    }
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn payload_never_gets_into_logs() {
    let server = Server::start_with(&[("SPINDLE_VERBOSE", "1")]);
    let mut client = server.connect();

    client.request("ADD secret");
    client.request("TAKE");
    client.request("secret");
    client.request("CONFIRM 1 secret");
    client.request("CONFIRM 1 1");
    thread::sleep(Duration::from_millis(100));

    let logs = server.logs();
    assert!(logs.contains("OK 1 1"), "got: {logs}");
    assert!(!logs.contains("secret"), "got: {logs}");
}

#[test]
fn server_lives_when_nobody_reads_its_logs() {
    let dir = fresh_dir();
    let mut child = command(&dir, &[("SPINDLE_VERBOSE", "1")]).spawn().unwrap();
    let addr = BufReader::new(child.stderr.take().unwrap())
        .lines()
        .map_while(Result::ok)
        .find_map(|line| line.strip_prefix("listening on ").map(str::to_string))
        .unwrap();

    // the pipe is closed now, every log line fails
    let mut client = Client::connect(&addr);
    let replies = [client.try_request("ADD a"), client.try_request("TAKE")];

    let _ = child.kill();
    let _ = child.wait();
    let _ = fs::remove_dir_all(dir);
    assert_eq!(replies.map(Result::unwrap), ["OK 1", "OK 1 1 a"]);
}

#[test]
fn dead_job_is_retried_and_survives_a_restart() {
    let settings = [("SPINDLE_TIMEOUT_SECS", "1"), ("SPINDLE_MAX_TRIES", "1")];
    let server = Server::start_with(&settings);
    let mut client = server.connect();
    client.request("ADD a");
    client.request("ADD b");
    client.request("TAKE");
    client.request("TAKE");
    thread::sleep(Duration::from_millis(1100));

    assert_eq!(client.request("DEAD"), "OK 1 1 a");
    assert_eq!(client.request("RETRY 1"), "OK 3");
    assert_eq!(client.request("DROP 2"), "OK");
    assert!(server.logs().contains("2 jobs set aside"));

    let server = Server::start_in(server.crash(), &settings);
    let mut client = server.connect();
    assert_eq!(client.request("DEAD"), "EMPTY");
    assert!(
        client
            .request("STATS")
            .starts_with("OK waiting=1 taken=0 dead=0 journal_bytes=")
    );
    assert_eq!(client.request("TAKE"), "OK 3 1 a");
}

#[test]
fn server_with_a_token_wants_auth_first() {
    let server = Server::start_with(&[("SPINDLE_TOKEN", "s3cret"), ("SPINDLE_VERBOSE", "1")]);
    let mut client = server.connect();

    // healthcheck works without a token
    assert_eq!(client.request("PING"), "PONG");
    for command in ["ADD a", "TAKE", "CONFIRM 1 1", "DEAD", "STATS"] {
        assert_eq!(client.request(command), "Err: say AUTH <token> first");
    }
    assert!(client.request(&"x".repeat(2000)).contains("1024 bytes"));

    assert_eq!(client.request("AUTH s3cret"), "OK");
    assert_eq!(client.request(&format!("ADD {}", "x".repeat(2000))), "OK 1");

    // every connection says it again
    let mut other = server.connect();
    assert!(other.request("TAKE").starts_with("Err"));
    assert!(!server.logs().contains("s3cret"));
}

#[test]
fn wrong_token_closes_the_connection() {
    let server = Server::start_with(&[("SPINDLE_TOKEN", "s3cret")]);
    let mut client = server.connect();

    assert_eq!(client.request("AUTH guess"), "Err: wrong token");
    assert!(client.try_request("AUTH s3cret").is_err());
    assert!(server.logs().contains("wrong token"));
    assert!(!server.logs().contains("guess"));
}

#[test]
fn auth_on_a_server_without_a_token_is_an_error() {
    let server = Server::start();
    let mut client = server.connect();

    assert!(
        client
            .request("AUTH x")
            .starts_with("Err: this server has no token")
    );
    assert_eq!(client.request("ADD a"), "OK 1");
}

#[test]
fn open_address_without_a_token_gives_a_warning() {
    let open = [("SPINDLE_ADDR", "0.0.0.0:0")];
    assert!(Server::start_with(&open).logs().contains("warning"));

    let with_token = [("SPINDLE_ADDR", "0.0.0.0:0"), ("SPINDLE_TOKEN", "x")];
    assert!(!Server::start_with(&with_token).logs().contains("warning"));
    assert!(!Server::start().logs().contains("warning"));
}
