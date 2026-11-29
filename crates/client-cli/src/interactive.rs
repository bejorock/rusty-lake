use crate::{connection::Connection, run};
use std::io::{self, BufRead, IsTerminal, Write};

mod input;
use input::SqlInput;

pub(super) async fn run_shell(connection: &mut Connection) -> anyhow::Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let prompts = stdin.is_terminal() && stdout.is_terminal();
    let mut stdin = stdin.lock();
    let mut buffer = SqlInput::default();
    let mut line = String::new();
    loop {
        if prompts {
            print!(
                "{}",
                if buffer.is_empty() {
                    "erica:root> "
                } else {
                    "      ...> "
                }
            );
            stdout.lock().flush()?;
        }
        line.clear();
        if stdin.read_line(&mut line)? == 0 {
            anyhow::ensure!(
                buffer.is_empty(),
                "Input ended before the terminating semicolon"
            );
            return Ok(());
        }
        match line.trim() {
            "\\q" => return Ok(()),
            "\\r" => buffer.clear(),
            _ => match buffer.push(&line) {
                Ok(commands) => {
                    for command in commands {
                        // Choose the RPC before sending SQL. Never try a write again
                        // because a response (including an auth response) failed.
                        if let Err(error) = run(
                            connection,
                            command.sql,
                            false,
                            command.update,
                            std::iter::empty(),
                        )
                        .await
                        {
                            eprintln!("Error: {error:#}");
                        }
                    }
                }
                Err(error) => eprintln!("Error: {error}"),
            },
        }
    }
}
