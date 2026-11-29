use std::{iter::Peekable, path::PathBuf};

pub(super) const USAGE: &str = "Usage: client-cli [connection options] [SQL | --update SQL | --ingest TABLE FILE.arrow [max_rows_per_file] | --interactive]

Print the release version with --version.
Interactive mode: terminate SQL with ;, use \\r to clear input or \\q to quit.

Connection options (before SQL or operation):
  --uri URI              Flight SQL endpoint (default: http://127.0.0.1:50060)
  --user USERNAME        Sign in over HTTPS
  --password-file PATH   Read password from a file; use - for standard input
  --ca-cert PATH         PEM certificate for a private CA

Environment fallbacks: FLIGHT_SQL_URI, FLIGHT_SQL_USER, FLIGHT_SQL_PASSWORD,
FLIGHT_SQL_CA_CERT. Never pass a plaintext password in an argument or URI.";

#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct ConnectionArgs {
    pub uri: Option<String>,
    pub user: Option<String>,
    pub password_file: Option<PathBuf>,
    pub ca_cert: Option<PathBuf>,
}

impl ConnectionArgs {
    pub(super) fn parse(args: &mut Peekable<impl Iterator<Item = String>>) -> anyhow::Result<Self> {
        let mut options = Self::default();
        while let Some(flag) = args.peek() {
            match flag.as_str() {
                "--uri" => options.uri = Some(value(args, "--uri")?),
                "--user" => options.user = Some(value(args, "--user")?),
                "--password-file" => {
                    options.password_file = Some(value(args, "--password-file")?.into())
                }
                "--ca-cert" => options.ca_cert = Some(value(args, "--ca-cert")?.into()),
                "--" => {
                    args.next();
                    break;
                }
                flag if flag.starts_with("--")
                    && !matches!(
                        flag,
                        "--help" | "--version" | "--update" | "--ingest" | "--interactive"
                    ) =>
                {
                    // Do not echo unidentified arguments: they may contain credentials.
                    anyhow::bail!("Unknown connection option; see client-cli --help");
                }
                _ => break,
            }
        }
        Ok(options)
    }
}

fn value(args: &mut Peekable<impl Iterator<Item = String>>, flag: &str) -> anyhow::Result<String> {
    args.next();
    match args.peek() {
        Some(value) if !value.is_empty() && !value.starts_with("--") => Ok(args.next().unwrap()),
        _ => anyhow::bail!("{flag} requires a value"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flags_do_not_change_existing_operation_arguments() {
        let mut args = [
            "--user",
            "alice",
            "--uri",
            "https://localhost:50060",
            "--ca-cert",
            "ca.pem",
            "--password-file",
            "-",
            "--ingest",
            "sales.orders",
            "orders.arrow",
            "1000",
        ]
        .into_iter()
        .map(str::to_owned)
        .peekable();
        assert_eq!(
            ConnectionArgs::parse(&mut args).unwrap(),
            ConnectionArgs {
                uri: Some("https://localhost:50060".into()),
                user: Some("alice".into()),
                password_file: Some("-".into()),
                ca_cert: Some("ca.pem".into()),
            }
        );
        assert_eq!(
            args.collect::<Vec<_>>(),
            ["--ingest", "sales.orders", "orders.arrow", "1000"]
        );
        for flag in ["--update", "--help", "--version", "SELECT 1"] {
            let mut args = [flag].into_iter().map(str::to_owned).peekable();
            assert_eq!(
                ConnectionArgs::parse(&mut args).unwrap(),
                ConnectionArgs::default()
            );
            assert_eq!(args.next().as_deref(), Some(flag));
        }
    }

    #[test]
    fn option_errors_are_local_and_do_not_echo_values() {
        for tokens in [["--uri", "--update"], ["--password=do-not-log", "SELECT 1"]] {
            let mut args = tokens.into_iter().map(str::to_owned).peekable();
            let error = ConnectionArgs::parse(&mut args).unwrap_err().to_string();
            assert!(!error.contains("do-not-log"));
        }
    }
}
