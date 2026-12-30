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
fn second_client_waits_until_the_first_one_leaves() {
    let server = Server::start();

    let mut first = server.connect();
    assert_eq!(first.request("ADD x"), "OK 1");

    // The server is single-threaded and busy with `first`.
    let mut second = server.connect();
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
