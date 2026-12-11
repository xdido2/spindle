use std::{
    fs::{self, File, OpenOptions},
    io,
    io::Write,
    path::Path,
};

pub struct LogJurnal {
    file: File,
}

impl LogJurnal {
    pub fn open(path: &str) -> io::Result<LogJurnal> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;

        Ok(LogJurnal { file })
    }

    pub fn write(&mut self, event: &LogJobEvent) -> io::Result<()> {
        // line + '\n' in one write, crash can cut only this line
        let mut line = encode_event(event);
        line.push('\n');
        self.file.write_all(line.as_bytes())?;

        // wait till line is really on disk, not in OS cache (power cut safe)
        self.file.sync_data()?;

        Ok(())
    }
}

// reads all events from journal, oldest first
pub fn load_events(path: &str) -> io::Result<Vec<LogJobEvent>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };

    let complete_len = bytes
        .iter()
        .rposition(|&b| b == b'\n')
        .map_or(0, |last_newline| last_newline + 1);

    if complete_len < bytes.len() {
        OpenOptions::new()
            .write(true)
            .open(path)?
            .set_len(complete_len as u64)?;
    }

    let text = std::str::from_utf8(&bytes[..complete_len])
        .map_err(|e| invalid_data(format!("{path}: not valid UTF-8: {e}")))?;

    let mut events = Vec::new();
    for (index, line) in text.lines().enumerate() {
        let event = decode_event(line)
            .map_err(|msg| invalid_data(format!("{path} line {}: {msg}", index + 1)))?;
        events.push(event);
    }

    Ok(events)
}

// swaps journal with new events in one step, after crash u have old file or new, never half
pub fn rewrite_journal(path: &str, events: &[LogJobEvent]) -> io::Result<()> {
    let mut text = String::new();
    for event in events {
        text.push_str(&encode_event(event));
        text.push('\n');
    }

    // write new journal to tmp file and push it to disk
    let tmp_path = format!("{path}.tmp");
    let mut tmp = File::create(&tmp_path)?;
    tmp.write_all(text.as_bytes())?;
    tmp.sync_all()?;

    // rename is atomic, name points to old or new file
    fs::rename(&tmp_path, path)?;

    // rename changes folder, so sync folder too
    let dir = match Path::new(path).parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    File::open(dir)?.sync_all()
}

pub fn invalid_data(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

pub enum LogJobEvent {
    Add(u64, String),
    Take(u64),
    Confirm(u64),
    Requeue(u64),
    Dead(u64),
    LastId(u64), // last given id, so ids don't start from 1 after rewrite
}

pub fn encode_event(event: &LogJobEvent) -> String {
    match event {
        LogJobEvent::Add(job_id, payload) => format!("ADD {} {}", job_id, payload),
        LogJobEvent::Take(job_id) => format!("TAKE {}", job_id),
        LogJobEvent::Confirm(job_id) => format!("CONFIRM {}", job_id),
        LogJobEvent::Requeue(job_id) => format!("REQUEUE {}", job_id),
        LogJobEvent::Dead(job_id) => format!("DEAD {}", job_id),
        LogJobEvent::LastId(job_id) => format!("LAST_ID {}", job_id),
    }
}

pub fn decode_event(line: &str) -> Result<LogJobEvent, String> {
    let trimmed = line.trim();

    let (cmd, arg) = trimmed.split_once(" ").unwrap_or((trimmed, ""));

    match cmd.to_uppercase().as_str() {
        "ADD" => {
            let (id, payload) = arg
                .split_once(" ")
                .ok_or(format!("ADD expected '<id> <payload>'"))?;
            let id = id
                .trim()
                .parse()
                .map_err(|_| format!("bad job id: {}", id))?;
            Ok(LogJobEvent::Add(id, payload.to_string()))
        }
        "TAKE" => Ok(LogJobEvent::Take(parse_id(arg)?)),
        "CONFIRM" => Ok(LogJobEvent::Confirm(parse_id(arg)?)),
        "REQUEUE" => Ok(LogJobEvent::Requeue(parse_id(arg)?)),
        "DEAD" => Ok(LogJobEvent::Dead(parse_id(arg)?)),
        "LAST_ID" => Ok(LogJobEvent::LastId(parse_id(arg)?)),
        other => Err(format!("Unknown command: {}", other)),
    }
}

fn parse_id(arg: &str) -> Result<u64, String> {
    arg.trim()
        .parse()
        .map_err(|_| format! {"bad job id: {}", arg})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_is_encoded_with_id_and_payload() {
        let event = LogJobEvent::Add(1, "hello".to_string());

        assert_eq!(encode_event(&event), "ADD 1 hello");
    }

    #[test]
    fn add_keeps_spaces_inside_payload() {
        let event = LogJobEvent::Add(7, "big  hello world".to_string());

        assert_eq!(encode_event(&event), "ADD 7 big  hello world");
    }

    #[test]
    fn take_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::Take(1)), "TAKE 1");
    }

    #[test]
    fn confirm_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::Confirm(2)), "CONFIRM 2");
    }

    #[test]
    fn requeue_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::Requeue(3)), "REQUEUE 3");
    }

    #[test]
    fn dead_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::Dead(4)), "DEAD 4");
    }

    #[test]
    fn last_id_is_encoded() {
        assert_eq!(encode_event(&LogJobEvent::LastId(5)), "LAST_ID 5");
    }

    #[test]
    fn last_id_is_decoded() {
        assert!(matches!(
            decode_event("LAST_ID 5"),
            Ok(LogJobEvent::LastId(5))
        ));
        assert!(decode_event("LAST_ID").is_err());
    }

    #[test]
    fn rewrite_puts_new_lines_in_place_and_leaves_no_tmp_file() {
        let path = std::env::temp_dir()
            .join(format!("spindle-{}-rewrite.log", std::process::id()))
            .to_string_lossy()
            .into_owned();
        fs::write(&path, "ADD 1 a\nTAKE 1\nCONFIRM 1\n").unwrap();

        rewrite_journal(&path, &[LogJobEvent::LastId(1)]).unwrap();

        assert_eq!(fs::read_to_string(&path).unwrap(), "LAST_ID 1\n");
        assert!(!Path::new(&format!("{path}.tmp")).exists());
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn big_id_is_encoded_in_full() {
        assert_eq!(
            encode_event(&LogJobEvent::Take(u64::MAX)),
            "TAKE 18446744073709551615"
        );
    }

    #[test]
    fn encoded_line_has_no_newline_at_the_end() {
        let line = encode_event(&LogJobEvent::Add(1, "hello".to_string()));

        assert!(!line.ends_with('\n'));
    }

    #[test]
    fn add_is_decoded() {
        assert!(matches!(
            decode_event("ADD 1 hello"),
            Ok(LogJobEvent::Add(1, p)) if p == "hello"
        ));
    }

    #[test]
    fn decoded_add_keeps_spaces_inside_payload() {
        assert!(matches!(
            decode_event("ADD 7 big  hello world"),
            Ok(LogJobEvent::Add(7, p)) if p == "big  hello world"
        ));
    }

    #[test]
    fn take_is_decoded() {
        assert!(matches!(decode_event("TAKE 1"), Ok(LogJobEvent::Take(1))));
    }

    #[test]
    fn confirm_is_decoded() {
        assert!(matches!(
            decode_event("CONFIRM 2"),
            Ok(LogJobEvent::Confirm(2))
        ));
    }

    #[test]
    fn requeue_is_decoded() {
        assert!(matches!(
            decode_event("REQUEUE 3"),
            Ok(LogJobEvent::Requeue(3))
        ));
    }

    #[test]
    fn dead_is_decoded() {
        assert!(matches!(decode_event("DEAD 4"), Ok(LogJobEvent::Dead(4))));
    }

    #[test]
    fn every_event_survives_encode_then_decode() {
        let events = [
            LogJobEvent::Add(1, "hello big world".to_string()),
            LogJobEvent::Take(2),
            LogJobEvent::Confirm(3),
            LogJobEvent::Requeue(4),
            LogJobEvent::Dead(u64::MAX),
            LogJobEvent::LastId(6),
        ];

        for event in &events {
            let line = encode_event(event);
            let back = decode_event(&line).expect("own line must decode");

            assert_eq!(encode_event(&back), line);
        }
    }

    #[test]
    fn line_ending_from_the_file_is_ignored() {
        assert!(matches!(
            decode_event("TAKE 1\r\n"),
            Ok(LogJobEvent::Take(1))
        ));
    }

    #[test]
    fn empty_line_is_error() {
        assert!(decode_event("").is_err());
    }

    #[test]
    fn unknown_word_is_error() {
        assert!(decode_event("DELETE 1").is_err());
    }

    #[test]
    fn simple_events_without_id_are_errors() {
        assert!(decode_event("TAKE").is_err());
        assert!(decode_event("CONFIRM").is_err());
        assert!(decode_event("REQUEUE").is_err());
        assert!(decode_event("DEAD").is_err());
    }

    #[test]
    fn id_that_is_not_a_number_is_error() {
        assert!(decode_event("TAKE abc").is_err());
        assert!(decode_event("TAKE -1").is_err());
        assert!(decode_event("ADD abc hello").is_err());
    }

    #[test]
    fn id_too_big_for_u64_is_error() {
        assert!(decode_event("TAKE 18446744073709551616").is_err());
    }

    #[test]
    fn garbage_after_id_is_error() {
        assert!(decode_event("TAKE 1 extra").is_err());
    }

    #[test]
    fn add_without_payload_is_error() {
        assert!(decode_event("ADD").is_err());
        assert!(decode_event("ADD 1").is_err());
    }
}
