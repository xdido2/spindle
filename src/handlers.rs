use crate::commands::{QueueCommands, parse_command};
use crate::queue::{ConfirmResult, Queue};

pub fn handle_line(line: &str, queue: &mut Queue) -> String {
    match parse_command(line) {
        Ok(cmd) => match cmd {
            QueueCommands::Ping => "PONG".to_string(),
            QueueCommands::Add(payload) => match queue.add(payload) {
                Ok(id) => format!("OK {}", id),
                Err(e) => format!("Err: job was not saved: {}", e),
            },
            QueueCommands::Take => match queue.take() {
                Ok(Some((id, try_no, payload))) => format!("OK {} {} {}", id, try_no, payload),
                Ok(None) => "EMPTY".to_string(),
                Err(e) => format!("Err: take was not saved: {}", e),
            },
            QueueCommands::Confirm(id, try_no) => match queue.confirm(id, try_no) {
                Ok(ConfirmResult::Confirmed) => "OK".to_string(),
                Ok(ConfirmResult::Expired) => "EXPIRED".to_string(),
                Ok(ConfirmResult::NotFound) => "NOT_FOUND".to_string(),
                Err(e) => format!("Err: confirm was not saved: {}", e),
            },
        },
        Err(msg) => format!("Err: {}", msg),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::Rules;

    #[test]
    fn ping_returns_pong() {
        let mut q = Queue::new(Rules::default());

        assert_eq!(handle_line("PING", &mut q), "PONG");
        assert_eq!(handle_line("ping\r\n", &mut q), "PONG");
    }

    #[test]
    fn ping_does_not_touch_queue() {
        let mut q = Queue::new(Rules::default());
        handle_line("ADD a", &mut q);

        handle_line("PING", &mut q);

        // job is still waiting, and the next id was not used up by PING
        assert_eq!(handle_line("ADD b", &mut q), "OK 2");
        assert_eq!(handle_line("TAKE", &mut q), "OK 1 1 a");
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
