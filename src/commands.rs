use std::{fmt, str::FromStr};

pub enum Command {
    Ping,
    Auth(String),
    Queue(QueueCommands),
}

pub enum QueueCommands {
    Add(String),
    Take,
    Confirm(u64, u32), // job id and number of the try, both come from TAKE
    // jobs set aside after all tries
    Dead(u64), // first one after this id
    Retry(u64),
    Drop(u64),
    Stats,
}

// for logs, so no payload and no token here
impl fmt::Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Command::Ping => write!(f, "PING"),
            Command::Auth(_) => write!(f, "AUTH"),
            Command::Queue(command) => match command {
                QueueCommands::Add(payload) => write!(f, "ADD ({} bytes)", payload.len()),
                QueueCommands::Take => write!(f, "TAKE"),
                QueueCommands::Confirm(id, try_no) => write!(f, "CONFIRM {id} {try_no}"),
                QueueCommands::Dead(after_id) => write!(f, "DEAD {after_id}"),
                QueueCommands::Retry(id) => write!(f, "RETRY {id}"),
                QueueCommands::Drop(id) => write!(f, "DROP {id}"),
                QueueCommands::Stats => write!(f, "STATS"),
            },
        }
    }
}

pub fn parse_command(raw_cmd: &str) -> Result<Command, String> {
    let trimmed = raw_cmd.trim();

    let (cmd, arg) = trimmed.split_once(" ").unwrap_or((trimmed, ""));

    match cmd.to_uppercase().as_str() {
        "ADD" => {
            let arg: String = arg.trim().to_string();
            if !arg.is_empty() {
                Ok(Command::Queue(QueueCommands::Add(arg)))
            } else {
                Err("Add must not be empty!".to_string())
            }
        }
        "TAKE" if arg.trim().is_empty() => Ok(Command::Queue(QueueCommands::Take)),
        "TAKE" => Err("TAKE has no arguments".to_string()),
        "CONFIRM" => {
            let (id, try_no) = arg
                .trim()
                .split_once(" ")
                .ok_or("CONFIRM expected '<id> <try>'")?;
            Ok(Command::Queue(QueueCommands::Confirm(
                parse_number(id)?,
                parse_number(try_no)?,
            )))
        }
        // ids start from 1, so DEAD alone begins from the first job
        "DEAD" if arg.trim().is_empty() => Ok(Command::Queue(QueueCommands::Dead(0))),
        "DEAD" => Ok(Command::Queue(QueueCommands::Dead(parse_number(arg)?))),
        "RETRY" => Ok(Command::Queue(QueueCommands::Retry(parse_number(arg)?))),
        "DROP" => Ok(Command::Queue(QueueCommands::Drop(parse_number(arg)?))),
        "STATS" => Ok(Command::Queue(QueueCommands::Stats)),
        "AUTH" => Ok(Command::Auth(arg.trim().to_string())),
        "PING" => Ok(Command::Ping),
        _ => Err(format!("Unknown Command: '{}'", cmd)),
    }
}

fn parse_number<T: FromStr>(text: &str) -> Result<T, String> {
    text.trim()
        .parse()
        .map_err(|_| format!("Incorrect number: '{}'", text))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_is_parsed() {
        assert!(matches!(
            parse_command("TAKE"),
            Ok(Command::Queue(QueueCommands::Take))
        ));
    }

    #[test]
    fn ping_is_parsed() {
        assert!(matches!(parse_command("PING"), Ok(Command::Ping)));
        assert!(matches!(parse_command("ping"), Ok(Command::Ping)));
        assert!(matches!(parse_command("  PiNg \r\n"), Ok(Command::Ping)));
    }

    #[test]
    fn add_keeps_payload() {
        assert!(matches!(
            parse_command("ADD hello"),
            Ok(Command::Queue(QueueCommands::Add(p))) if p == "hello"
        ));
    }

    #[test]
    fn add_keeps_spaces_inside_payload() {
        assert!(matches!(
            parse_command("ADD hello big world"),
            Ok(Command::Queue(QueueCommands::Add(p))) if p == "hello big world"
        ));
    }

    #[test]
    fn add_without_payload_is_error() {
        assert!(parse_command("ADD").is_err());
        assert!(parse_command("ADD ").is_err());
        assert!(parse_command("ADD    ").is_err());
        assert!(parse_command("ADD \r\n").is_err());
    }

    #[test]
    fn confirm_parses_id_and_try() {
        assert!(matches!(
            parse_command("CONFIRM 5 2"),
            Ok(Command::Queue(QueueCommands::Confirm(5, 2)))
        ));
    }

    #[test]
    fn confirm_accepts_max_u64() {
        assert!(matches!(
            parse_command("CONFIRM 18446744073709551615 1"),
            Ok(Command::Queue(QueueCommands::Confirm(u64::MAX, 1)))
        ));
    }

    #[test]
    fn confirm_rejects_non_number() {
        assert!(parse_command("CONFIRM abc 1").is_err());
        assert!(parse_command("CONFIRM 1 abc").is_err());
    }

    #[test]
    fn confirm_rejects_missing_id_or_try() {
        assert!(parse_command("CONFIRM").is_err());
        assert!(parse_command("CONFIRM 5").is_err());
        assert!(parse_command("CONFIRM 5 ").is_err());
    }

    #[test]
    fn confirm_rejects_extra_words() {
        assert!(parse_command("CONFIRM 5 1 1").is_err());
    }

    #[test]
    fn take_rejects_arguments() {
        assert!(parse_command("TAKE 5").is_err());
    }

    #[test]
    fn confirm_rejects_negative_id() {
        assert!(parse_command("CONFIRM -1 1").is_err());
    }

    #[test]
    fn confirm_rejects_id_bigger_than_u64() {
        assert!(parse_command("CONFIRM 18446744073709551616 1").is_err());
    }

    #[test]
    fn empty_line_is_error() {
        assert!(parse_command("").is_err());
        assert!(parse_command("   ").is_err());
    }

    #[test]
    fn unknown_command_is_error() {
        assert!(parse_command("DELETE 1").is_err());
    }

    #[test]
    fn surrounding_whitespace_and_newline_are_ignored() {
        assert!(matches!(
            parse_command("  TAKE \r\n"),
            Ok(Command::Queue(QueueCommands::Take))
        ));
        assert!(matches!(
            parse_command("CONFIRM 7  1\n"),
            Ok(Command::Queue(QueueCommands::Confirm(7, 1)))
        ));
    }

    #[test]
    fn command_for_logs_has_no_payload() {
        let text = |line| {
            parse_command(line)
                .unwrap_or_else(|e| panic!("{e}"))
                .to_string()
        };

        assert_eq!(text("ADD secret"), "ADD (6 bytes)");
        assert_eq!(text("AUTH secret"), "AUTH");
        assert_eq!(text("CONFIRM 5 2"), "CONFIRM 5 2");
    }

    #[test]
    fn commands_for_dead_jobs_are_parsed() {
        assert!(matches!(
            parse_command("DEAD"),
            Ok(Command::Queue(QueueCommands::Dead(0)))
        ));
        assert!(matches!(
            parse_command("dead 7"),
            Ok(Command::Queue(QueueCommands::Dead(7)))
        ));
        assert!(matches!(
            parse_command("RETRY 7"),
            Ok(Command::Queue(QueueCommands::Retry(7)))
        ));
        assert!(matches!(
            parse_command("DROP 7"),
            Ok(Command::Queue(QueueCommands::Drop(7)))
        ));
        assert!(parse_command("DEAD x").is_err());
        assert!(parse_command("RETRY").is_err());
        assert!(parse_command("DROP").is_err());
        assert!(parse_command("DROP 1 2").is_err());
    }
}
