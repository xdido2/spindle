use std::io::{self, BufRead};

#[derive(Debug, PartialEq)]
pub enum Line {
    Text(String),
    TooLong,
    NotUtf8,
}

// one line without '\n', None = client is gone
pub fn read_line(reader: &mut impl BufRead, max_len: usize) -> io::Result<Option<Line>> {
    let mut line = Vec::new();
    let mut too_long = false;

    loop {
        let chunk = match reader.fill_buf() {
            Ok(chunk) => chunk,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };

        // no '\n' came: command was cut, "CONFIRM 1" can be a half of "CONFIRM 12"
        if chunk.is_empty() {
            return Ok(None);
        }

        let newline = chunk.iter().position(|&b| b == b'\n');
        let part = &chunk[..newline.unwrap_or(chunk.len())];

        // long line is read to its end, but not kept in memory
        if too_long || line.len() + part.len() > max_len {
            too_long = true;
            line = Vec::new();
        } else {
            line.extend_from_slice(part);
        }

        let used = part.len() + usize::from(newline.is_some());
        reader.consume(used);

        if newline.is_some() {
            break;
        }
    }

    if too_long {
        return Ok(Some(Line::TooLong));
    }

    Ok(Some(match String::from_utf8(line) {
        Ok(text) => Line::Text(text),
        Err(_) => Line::NotUtf8,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufReader;

    // buffer of 4 bytes, so lines come in pieces like from a socket
    fn read_all(input: &[u8], max_len: usize) -> Vec<Line> {
        let mut reader = BufReader::with_capacity(4, input);
        let mut lines = Vec::new();
        while let Some(line) = read_line(&mut reader, max_len).unwrap() {
            lines.push(line);
        }
        lines
    }

    fn text(s: &str) -> Line {
        Line::Text(s.to_string())
    }

    #[test]
    fn lines_are_split_by_newline() {
        assert_eq!(
            read_all(b"ADD hello\n\nTAKE\r\n", 100),
            [text("ADD hello"), text(""), text("TAKE\r")]
        );
    }

    #[test]
    fn tail_without_newline_is_dropped() {
        assert_eq!(read_all(b"TAKE\nCONFIRM 1", 100), [text("TAKE")]);
        assert_eq!(read_all(b"", 100), []);
    }

    #[test]
    fn line_of_max_length_is_accepted_and_one_byte_more_is_not() {
        assert_eq!(
            read_all(b"123456\n1234567\nok\n", 6),
            [text("123456"), Line::TooLong, text("ok")]
        );
    }

    #[test]
    fn end_of_a_long_line_is_not_a_new_command() {
        assert_eq!(
            read_all(b"xxxxxxxxxxxxxxxxxxxxTAKE\nPING\n", 6),
            [Line::TooLong, text("PING")]
        );
    }

    #[test]
    fn bad_utf8_is_reported_and_next_line_works() {
        assert_eq!(
            read_all(b"ADD \xff\xfe\nPING\n", 100),
            [Line::NotUtf8, text("PING")]
        );
    }

    #[test]
    fn letter_split_between_pieces_is_kept() {
        assert_eq!(
            read_all("ADD привет\n".as_bytes(), 100),
            [text("ADD привет")]
        );
    }
}
