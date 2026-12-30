use std::str::FromStr;

pub enum QueueCommands {
    Ping,

    Add(String),
    Take,
    Confirm(u64, u32), // job id and number of the try, both come from TAKE
}

pub fn parse_command(raw_cmd: &str) -> Result<QueueCommands, String> {
    let trimmed = raw_cmd.trim();

    let (cmd, arg) = trimmed.split_once(" ").unwrap_or((trimmed, ""));

    match cmd.to_uppercase().as_str() {
        "ADD" => {
            let arg: String = arg.trim().to_string();
            if !arg.is_empty() {
                Ok(QueueCommands::Add(arg))
            } else {
                Err("Add must not be empty!".to_string())
            }
        }
        "TAKE" if arg.trim().is_empty() => Ok(QueueCommands::Take),
        "TAKE" => Err("TAKE has no arguments".to_string()),
        "CONFIRM" => {
            let (id, try_no) = arg
                .trim()
                .split_once(" ")
                .ok_or("CONFIRM expected '<id> <try>'")?;
            Ok(QueueCommands::Confirm(
                parse_number(id)?,
                parse_number(try_no)?,
            ))
        }
        "PING" => Ok(QueueCommands::Ping),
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
        assert!(matches!(parse_command("TAKE"), Ok(QueueCommands::Take)));
    }

    #[test]
    fn ping_is_parsed() {
        assert!(matches!(parse_command("PING"), Ok(QueueCommands::Ping)));
        assert!(matches!(parse_command("ping"), Ok(QueueCommands::Ping)));
        assert!(matches!(
            parse_command("  PiNg \r\n"),
            Ok(QueueCommands::Ping)
        ));
    }

    #[test]
    fn add_keeps_payload() {
        assert!(matches!(
            parse_command("ADD hello"),
            Ok(QueueCommands::Add(p)) if p == "hello"
        ));
    }

    #[test]
    fn add_keeps_spaces_inside_payload() {
        assert!(matches!(
            parse_command("ADD hello big world"),
            Ok(QueueCommands::Add(p)) if p == "hello big world"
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
            Ok(QueueCommands::Confirm(5, 2))
        ));
    }

    #[test]
    fn confirm_accepts_max_u64() {
        assert!(matches!(
            parse_command("CONFIRM 18446744073709551615 1"),
            Ok(QueueCommands::Confirm(u64::MAX, 1))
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
            Ok(QueueCommands::Take)
        ));
        assert!(matches!(
            parse_command("CONFIRM 7  1\n"),
            Ok(QueueCommands::Confirm(7, 1))
        ));
    }
}
