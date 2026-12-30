use std::{
    env::{self, VarError},
    fmt::{self, Display},
    fs,
    str::FromStr,
    time::Duration,
};

use crate::queue::Rules;

// every command except ADD must fit in the shortest line
pub const MIN_LINE: usize = 1024;
const MAX_TOKEN: usize = 512;

pub struct Token(String);

impl Token {
    fn new(name: &str, text: &str) -> Result<Token, String> {
        let text = text.trim();
        // empty token is a forgotten variable, not "no token": don't open the door silently
        if text.is_empty() {
            return Err(format!("{name}: token is empty"));
        }
        if text.len() > MAX_TOKEN || text.contains(char::is_whitespace) {
            return Err(format!(
                "{name}: token must be one word, {MAX_TOKEN} bytes or less"
            ));
        }
        Ok(Token(text.to_string()))
    }

    // looks at every byte, so time of the answer doesn't tell how much is guessed
    pub fn is(&self, other: &str) -> bool {
        let bytes = self.0.bytes().zip(other.bytes());
        self.0.len() == other.len() && bytes.fold(0, |diff, (a, b)| diff | (a ^ b)) == 0
    }
}

// token never goes to logs
impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Token(***)")
    }
}

#[derive(Debug)]
pub struct Config {
    pub addr: String,
    pub journal: String,
    pub rules: Rules,
    pub max_line: usize,
    pub max_clients: usize,
    pub idle: Duration, // silent client is dropped after this
    pub token: Option<Token>,
    pub verbose: bool,
}

impl Config {
    pub fn from_env() -> Result<Config, String> {
        Config::read(|name| env::var(name))
    }

    // wrong value stops the start, server never runs with a setting u didn't ask for
    fn read(var: impl Fn(&str) -> Result<String, VarError>) -> Result<Config, String> {
        let text = |name: &str, default: &str| match var(name) {
            Ok(value) if value.trim().is_empty() => Ok(default.to_string()),
            Ok(value) => Ok(value.trim().to_string()),
            Err(VarError::NotPresent) => Ok(default.to_string()),
            Err(e) => Err(format!("{name}: {e}")),
        };
        let seconds = |name: &str, default: u64| {
            number(name, &text(name, &default.to_string())?, 1).map(Duration::from_secs)
        };
        let count = |name: &str, default: usize, min: usize| {
            number(name, &text(name, &default.to_string())?, min)
        };

        let rules = Rules::default();
        Ok(Config {
            addr: text("SPINDLE_ADDR", "127.0.0.1:8084")?,
            journal: text("SPINDLE_JOURNAL", "queue.log")?,
            rules: Rules {
                timeout: seconds("SPINDLE_TIMEOUT_SECS", rules.timeout.as_secs())?,
                max_tries: number(
                    "SPINDLE_MAX_TRIES",
                    &text("SPINDLE_MAX_TRIES", &rules.max_tries.to_string())?,
                    1,
                )?,
                max_jobs: count("SPINDLE_MAX_JOBS", rules.max_jobs, 1)?,
            },
            max_line: count("SPINDLE_MAX_LINE_BYTES", 1024 * 1024, MIN_LINE)?,
            max_clients: count("SPINDLE_MAX_CLIENTS", 256, 1)?,
            idle: seconds("SPINDLE_IDLE_SECS", 300)?,
            token: token(&var)?,
            verbose: match text("SPINDLE_VERBOSE", "0")?.as_str() {
                "1" | "true" => true,
                "0" | "false" => false,
                other => return Err(format!("SPINDLE_VERBOSE: expected 1 or 0, got '{other}'")),
            },
        })
    }
}

fn token(var: impl Fn(&str) -> Result<String, VarError>) -> Result<Option<Token>, String> {
    const TOKEN: &str = "SPINDLE_TOKEN";
    const FILE: &str = "SPINDLE_TOKEN_FILE";

    match (var(TOKEN), var(FILE)) {
        (Err(VarError::NotPresent), Err(VarError::NotPresent)) => Ok(None),
        (Ok(text), Err(VarError::NotPresent)) => Token::new(TOKEN, &text).map(Some),
        (Err(VarError::NotPresent), Ok(path)) => {
            let text = fs::read_to_string(&path).map_err(|e| format!("{FILE}: {path}: {e}"))?;
            Token::new(FILE, &text).map(Some)
        }
        (Ok(_), Ok(_)) => Err(format!("{TOKEN}: use it or {FILE}, not both")),
        (Err(e), _) | (_, Err(e)) => Err(format!("{TOKEN}: {e}")),
    }
}

fn number<T: FromStr + PartialOrd + Display>(name: &str, value: &str, min: T) -> Result<T, String> {
    match value.parse::<T>() {
        Ok(n) if n >= min => Ok(n),
        _ => Err(format!(
            "{name}: expected a number, {min} or more, got '{value}'"
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(vars: &[(&str, &str)]) -> Result<Config, String> {
        Config::read(|name| {
            vars.iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.to_string())
                .ok_or(VarError::NotPresent)
        })
    }

    #[test]
    fn empty_env_gives_defaults() {
        let config = read(&[]).unwrap();

        assert_eq!(config.addr, "127.0.0.1:8084");
        assert_eq!(config.journal, "queue.log");
        assert_eq!(config.rules.timeout, Duration::from_secs(30));
        assert_eq!(config.rules.max_tries, 3);
        assert_eq!(config.max_line, 1024 * 1024);
        assert!(!config.verbose);
    }

    #[test]
    fn values_are_read_from_env() {
        let config = read(&[
            ("SPINDLE_ADDR", "0.0.0.0:9000"),
            ("SPINDLE_TIMEOUT_SECS", " 5 "),
            ("SPINDLE_MAX_TRIES", "10"),
            ("SPINDLE_VERBOSE", "1"),
        ])
        .unwrap();

        assert_eq!(config.addr, "0.0.0.0:9000");
        assert_eq!(config.rules.timeout, Duration::from_secs(5));
        assert_eq!(config.rules.max_tries, 10);
        assert!(config.verbose);
    }

    #[test]
    fn empty_value_means_default() {
        assert_eq!(
            read(&[("SPINDLE_MAX_TRIES", "")]).unwrap().rules.max_tries,
            3
        );
    }

    #[test]
    fn wrong_value_is_an_error_that_names_the_variable() {
        for (name, value) in [
            ("SPINDLE_TIMEOUT_SECS", "0"),
            ("SPINDLE_TIMEOUT_SECS", "30s"),
            ("SPINDLE_MAX_TRIES", "-1"),
            ("SPINDLE_MAX_JOBS", "0"),
            ("SPINDLE_MAX_LINE_BYTES", "10"),
            ("SPINDLE_VERBOSE", "yep"),
        ] {
            let err = read(&[(name, value)]).unwrap_err();
            assert!(err.starts_with(name), "got: {err}");
        }
    }

    #[test]
    fn token_comes_from_variable_or_file() {
        assert!(read(&[]).unwrap().token.is_none());

        let token = read(&[("SPINDLE_TOKEN", "abc")]).unwrap().token.unwrap();
        assert!(token.is("abc"));
        assert!(!token.is("abd") && !token.is("ab") && !token.is("abcd") && !token.is(""));
        assert_eq!(format!("{token:?}"), "Token(***)");

        let path = env::temp_dir().join(format!("spindle-{}-token", std::process::id()));
        fs::write(&path, "from-file\n").unwrap();
        let config = read(&[("SPINDLE_TOKEN_FILE", path.to_str().unwrap())]).unwrap();
        assert!(config.token.unwrap().is("from-file"));
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn bad_token_stops_the_start() {
        let long = "x".repeat(MAX_TOKEN + 1);
        for vars in [
            &[("SPINDLE_TOKEN", "")][..],
            &[("SPINDLE_TOKEN", "two words")],
            &[("SPINDLE_TOKEN", long.as_str())],
            &[("SPINDLE_TOKEN_FILE", "/no/such/file")],
            &[("SPINDLE_TOKEN", "a"), ("SPINDLE_TOKEN_FILE", "b")],
        ] {
            let err = read(vars).unwrap_err();
            assert!(err.starts_with("SPINDLE_TOKEN"), "got: {err}");
        }
    }
}
