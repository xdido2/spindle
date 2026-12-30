use crate::commands::QueueCommands;
use crate::queue::{ConfirmResult, Queue};

// Err = change was not saved, queue is the same as before the command
pub fn run_command(cmd: QueueCommands, queue: &mut Queue) -> Result<String, String> {
    match cmd {
        QueueCommands::Add(payload) => match queue.add(payload) {
            Ok(id) => Ok(format!("OK {}", id)),
            Err(e) => Err(format!("job was not saved: {}", e)),
        },
        QueueCommands::Take => match queue.take() {
            Ok(Some((id, try_no, payload))) => Ok(format!("OK {} {} {}", id, try_no, payload)),
            Ok(None) => Ok("EMPTY".to_string()),
            Err(e) => Err(format!("take was not saved: {}", e)),
        },
        QueueCommands::Confirm(id, try_no) => match queue.confirm(id, try_no) {
            Ok(ConfirmResult::Confirmed) => Ok("OK".to_string()),
            Ok(ConfirmResult::Expired) => Ok("EXPIRED".to_string()),
            Ok(ConfirmResult::NotFound) => Ok("NOT_FOUND".to_string()),
            Err(e) => Err(format!("confirm was not saved: {}", e)),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::{Command, parse_command};
    use crate::queue::Rules;

    fn handle_line(line: &str, queue: &mut Queue) -> String {
        let result = match parse_command(line) {
            Ok(Command::Queue(cmd)) => run_command(cmd, queue),
            Ok(other) => panic!("not a queue command: {other}"),
            Err(msg) => Err(msg),
        };
        result.unwrap_or_else(|msg| format!("Err: {msg}"))
    }

    #[test]
    fn add_returns_ok_with_id() {
        let mut q = Queue::new(Rules::default());

        assert_eq!(handle_line("ADD hello", &mut q), "OK 1");
        assert_eq!(handle_line("ADD world", &mut q), "OK 2");
    }

    #[test]
    fn take_returns_id_and_payload() {
        let mut q = Queue::new(Rules::default());
        handle_line("ADD hello big world", &mut q);

        assert_eq!(handle_line("TAKE", &mut q), "OK 1 1 hello big world");
    }

    #[test]
    fn take_on_empty_queue_returns_empty() {
        let mut q = Queue::new(Rules::default());

        assert_eq!(handle_line("TAKE", &mut q), "EMPTY");
    }

    #[test]
    fn take_gives_jobs_in_fifo_order() {
        let mut q = Queue::new(Rules::default());
        handle_line("ADD a", &mut q);
        handle_line("ADD b", &mut q);

        assert_eq!(handle_line("TAKE", &mut q), "OK 1 1 a");
        assert_eq!(handle_line("TAKE", &mut q), "OK 2 1 b");
        assert_eq!(handle_line("TAKE", &mut q), "EMPTY");
    }

    #[test]
    fn confirm_taken_job_returns_ok() {
        let mut q = Queue::new(Rules::default());
        handle_line("ADD a", &mut q);
        handle_line("TAKE", &mut q);

        assert_eq!(handle_line("CONFIRM 1 1", &mut q), "OK");
    }

    #[test]
    fn confirm_twice_returns_not_found_second_time() {
        let mut q = Queue::new(Rules::default());
        handle_line("ADD a", &mut q);
        handle_line("TAKE", &mut q);

        assert_eq!(handle_line("CONFIRM 1 1", &mut q), "OK");
        assert_eq!(handle_line("CONFIRM 1 1", &mut q), "NOT_FOUND");
    }

    #[test]
    fn confirm_not_taken_job_returns_not_found() {
        let mut q = Queue::new(Rules::default());
        handle_line("ADD a", &mut q);

        assert_eq!(handle_line("CONFIRM 1 1", &mut q), "NOT_FOUND");
    }

    #[test]
    fn late_confirm_returns_expired() {
        let mut q = Queue::with_timeout(std::time::Duration::from_millis(10));
        handle_line("ADD a", &mut q);
        handle_line("TAKE", &mut q);

        std::thread::sleep(std::time::Duration::from_millis(30));

        assert_eq!(handle_line("CONFIRM 1 1", &mut q), "EXPIRED");
        assert_eq!(handle_line("CONFIRM 2 1", &mut q), "NOT_FOUND");
    }

    #[test]
    fn confirm_unknown_id_returns_not_found() {
        let mut q = Queue::new(Rules::default());

        assert_eq!(handle_line("CONFIRM 42 1", &mut q), "NOT_FOUND");
    }

    #[test]
    fn bad_input_returns_err_and_does_not_touch_queue() {
        let mut q = Queue::new(Rules::default());

        assert!(handle_line("", &mut q).starts_with("Err: "));
        assert!(handle_line("DELETE 1", &mut q).starts_with("Err: "));
        assert!(handle_line("ADD", &mut q).starts_with("Err: "));
        assert!(handle_line("CONFIRM abc 1", &mut q).starts_with("Err: "));

        assert_eq!(handle_line("TAKE", &mut q), "EMPTY");
    }

    #[test]
    fn trailing_newline_from_socket_is_ignored() {
        let mut q = Queue::new(Rules::default());

        assert_eq!(handle_line("ADD hello\r\n", &mut q), "OK 1");
        assert_eq!(handle_line("TAKE\n", &mut q), "OK 1 1 hello");
        assert_eq!(handle_line("CONFIRM 1 1\r\n", &mut q), "OK");
    }
}
