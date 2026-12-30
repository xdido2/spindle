use std::{
    env::{self, VarError},
    fmt::Display,
    str::FromStr,
    time::Duration,
};

use crate::queue::Rules;

// every command except ADD must fit in the shortest line
const MIN_LINE: usize = 1024;

#[derive(Debug)]
pub struct Config {
    pub addr: String,
    pub journal: String,
    pub rules: Rules,
    pub max_line: usize,
    pub max_clients: usize,
    pub idle: Duration, // silent client is dropped after this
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
            verbose: match text("SPINDLE_VERBOSE", "0")?.as_str() {
                "1" | "true" => true,
                "0" | "false" => false,
                other => return Err(format!("SPINDLE_VERBOSE: expected 1 or 0, got '{other}'")),
            },
        })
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
}
