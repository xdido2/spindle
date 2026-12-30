use std::io::{self, Write};

// eprintln! panics when nobody reads stderr, but server must live without logs too
pub fn log(text: &str) {
    let _ = io::stderr().write_all(format!("{text}\n").as_bytes());
}
