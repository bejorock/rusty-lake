use std::{fmt, iter::Peekable, path::PathBuf};

pub(super) const USAGE: &str = "Usage: client-cli [connection options] [SQL | --update SQL | --ingest TABLE FILE.arrow [max_rows_per_file] | --interactive]

Print the release version with --version.
Interactive mode: terminate SQL with ;, use \\r to clear input or \\q to quit.

Connection options (before SQL or operation):
  --uri URI              Flight SQL endpoint (default: http://127.0.0.1:50060)
  --user USERNAME        Sign in over HTTPS
  --password-file PATH   Read password from a file; use - for standard input
  --ca-cert PATH         PEM certificate for a private CA
  --handshake-header NAME=VALUE
                         Non-secret, lowercase x-* metadata for HTTPS login only; repeat for distinct names

Environment fallbacks: FLIGHT_SQL_URI, FLIGHT_SQL_USER, FLIGHT_SQL_PASSWORD,
FLIGHT_SQL_CA_CERT. Never pass secrets in handshake options, other arguments, or URIs.";

#[derive(Default, Debug, PartialEq, Eq)]
pub(super) struct ConnectionArgs {
    pub uri: Option<String>,
    pub user: Option<String>,
    pub password_file: Option<PathBuf>,
    pub ca_cert: Option<PathBuf>,
    pub handshake_headers: Vec<HandshakeHeader>,
}

#[derive(PartialEq, Eq)]
pub(super) struct HandshakeHeader {
    pub(super) name: String,
    pub(super) value: String,
}

impl HandshakeHeader {
    fn parse(raw: &str) -> anyhow::Result<Self> {
        let (name, value) = raw
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("--handshake-header requires NAME=VALUE"))?;
        anyhow::ensure!(
            name.len() > 2
                && name.starts_with("x-")
                && !name.ends_with("-bin")
                && name.bytes().all(|byte| byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_' | b'.')),
            "--handshake-header requires a lowercase x-* metadata name (not -bin)"
        );
        anyhow::ensure!(
            !value.is_empty() && value.bytes().all(|byte| (b' '..=b'~').contains(&byte)),
            "--handshake-header requires a non-empty printable ASCII value"
        );
        Ok(Self {
            name: name.into(),
            value: value.into(),
        })
    }
}

impl fmt::Debug for HandshakeHeader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HandshakeHeader").finish_non_exhaustive()
    }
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
                "--handshake-header" => {
                    let header = HandshakeHeader::parse(&value(args, "--handshake-header")?)?;
                    anyhow::ensure!(
                        !options
                            .handshake_headers
                            .iter()
                            .any(|h| h.name == header.name),
                        "Duplicate --handshake-header name"
                    );
                    options.handshake_headers.push(header);
                }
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
                handshake_headers: Vec::new(),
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
    fn handshake_headers_are_repeatable_and_leave_operations_untouched() {
        let mut args = [
            "--handshake-header",
            "x-test-scope=west=1",
            "--handshake-header",
            "x-test-mode=reader",
            "--update",
            "UPDATE FIXTURE",
        ]
        .into_iter()
        .map(str::to_owned)
        .peekable();
        let parsed = ConnectionArgs::parse(&mut args).unwrap();
        assert_eq!(parsed.handshake_headers.len(), 2);
        assert_eq!(args.collect::<Vec<_>>(), ["--update", "UPDATE FIXTURE"]);
    }

    #[test]
    fn handshake_header_errors_do_not_echo_arguments() {
        for invalid in [
            "do-not-log",
            "authorization=do-not-log",
            "grpc-encoding=do-not-log",
            "content-type=do-not-log",
            "x-test-bin=do-not-log",
            "X-Test=do-not-log",
            "x-test=",
            "x-test=line\ndo-not-log",
            "x-test=édo-not-log",
        ] {
            let mut args = ["--handshake-header", invalid]
                .into_iter()
                .map(str::to_owned)
                .peekable();
            let error = ConnectionArgs::parse(&mut args).unwrap_err().to_string();
            assert!(!error.contains("do-not-log"));
        }
        let mut duplicate = [
            "--handshake-header",
            "x-test-scope=first",
            "--handshake-header",
            "x-test-scope=do-not-log",
        ]
        .into_iter()
        .map(str::to_owned)
        .peekable();
        let error = ConnectionArgs::parse(&mut duplicate)
            .unwrap_err()
            .to_string();
        assert!(!error.contains("do-not-log"));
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
