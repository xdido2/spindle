pub enum QueueCommands {
    Ping,

    Add(String),
    Take,
    Confirm(u64),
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
        "TAKE" => Ok(QueueCommands::Take),
        "CONFIRM" => match arg.trim().parse::<u64>() {
            Ok(id) => Ok(QueueCommands::Confirm(id)),
            Err(_) => Err(format!("Incorrect ID: '{}'", arg)),
        },
        "PING" => Ok(QueueCommands::Ping),
        _ => Err(format!("Unknown Command: '{}'", cmd)),
    }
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
    fn confirm_parses_id() {
        assert!(matches!(
            parse_command("CONFIRM 5"),
            Ok(QueueCommands::Confirm(5))
        ));
    }

    #[test]
    fn confirm_accepts_max_u64() {
        assert!(matches!(
            parse_command("CONFIRM 18446744073709551615"),
            Ok(QueueCommands::Confirm(u64::MAX))
        ));
    }

    #[test]
    fn confirm_rejects_non_number() {
        assert!(parse_command("CONFIRM abc").is_err());
    }

    #[test]
    fn confirm_rejects_missing_id() {
        assert!(parse_command("CONFIRM").is_err());
    }

    #[test]
    fn confirm_rejects_negative_id() {
        assert!(parse_command("CONFIRM -1").is_err());
    }

    #[test]
    fn confirm_rejects_id_bigger_than_u64() {
        assert!(parse_command("CONFIRM 18446744073709551616").is_err());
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
            parse_command("CONFIRM 7\n"),
            Ok(QueueCommands::Confirm(7))
        ));
    }
}
