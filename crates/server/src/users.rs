//! Command-line flags and output for trusted account operators.
use std::io::Read;

use clap::Subcommand;
use controller::users::{manage_users, password_verifier, UserAction, UserResult, MAX_PASSWORD};
use zeroize::Zeroizing;

#[derive(Subcommand)]
pub(crate) enum Command {
    /// Manage Flight SQL accounts with trusted operator access to PostgreSQL.
    #[command(subcommand)]
    Users(UserCommand),
}

#[derive(Subcommand)]
pub(crate) enum UserCommand {
    /// Create the first account; read its password from stdin.
    Bootstrap { username: String },
    /// Create a new account; read its password from stdin.
    Create { username: String },
    /// List account IDs, usernames and enabled status (no verifiers).
    List,
    /// Grant SQL user administration to an existing enabled account.
    GrantAdmin { username: String },
    /// Disable an account and invalidate its sessions for new RPCs.
    Disable { username: String },
    /// Re-enable a disabled account. Old sessions remain invalid.
    Enable { username: String },
    /// Replace a password from stdin and invalidate existing sessions.
    ResetPassword { username: String },
}

impl Command {
    pub(crate) async fn run(self, database: Option<&str>) -> anyhow::Result<()> {
        let Self::Users(command) = self;
        let database = database.ok_or_else(|| {
            anyhow::anyhow!("User management requires --control-database or ERICA_CONTROL_DATABASE")
        })?;
        let secret = if matches!(
            command,
            UserCommand::Bootstrap { .. }
                | UserCommand::Create { .. }
                | UserCommand::ResetPassword { .. }
        ) {
            Some(tokio::task::spawn_blocking(read_stdin).await??)
        } else {
            None
        };
        let secret = secret.as_deref().map(Vec::as_slice);
        let action = match &command {
            UserCommand::Bootstrap { username } | UserCommand::Create { username } => {
                UserAction::Create {
                    username,
                    password: secret.expect("password command"),
                    bootstrap: matches!(command, UserCommand::Bootstrap { .. }),
                }
            }
            UserCommand::List => UserAction::List,
            UserCommand::GrantAdmin { username } => UserAction::GrantAdmin { username },
            UserCommand::Disable { username } | UserCommand::Enable { username } => {
                UserAction::SetEnabled {
                    username,
                    enabled: matches!(command, UserCommand::Enable { .. }),
                }
            }
            UserCommand::ResetPassword { username } => UserAction::ResetPassword {
                username,
                password: secret.expect("password command"),
            },
        };
        let result = manage_users(database, action).await?;
        match (command, result) {
            (
                UserCommand::Bootstrap { username } | UserCommand::Create { username },
                UserResult::Created(id),
            ) => println!("Created {username} ({id})"),
            (UserCommand::List, UserResult::Listed(rows)) => {
                println!("ID\tUSERNAME\tSTATUS");
                for row in rows {
                    println!(
                        "{}\t{}\t{}",
                        row.id,
                        row.username,
                        if row.enabled { "enabled" } else { "disabled" }
                    );
                }
            }
            (UserCommand::GrantAdmin { username }, UserResult::Changed) => {
                println!("Granted user administration to {username}")
            }
            (UserCommand::Disable { username }, UserResult::Changed) => {
                println!("Disabled {username}")
            }
            (UserCommand::Enable { username }, UserResult::Changed) => {
                println!("Enabled {username}")
            }
            (UserCommand::ResetPassword { username }, UserResult::Changed) => {
                println!("Reset password for {username}")
            }
            _ => anyhow::bail!("Unexpected user management result"),
        }
        Ok(())
    }
}

fn read_stdin() -> anyhow::Result<Zeroizing<Vec<u8>>> {
    let mut password = Zeroizing::new(Vec::new());
    std::io::stdin()
        .lock()
        .take((MAX_PASSWORD + 3) as u64)
        .read_to_end(&mut password)?;
    if password.last() == Some(&b'\n') {
        password.pop();
        if password.last() == Some(&b'\r') {
            password.pop();
        }
    }
    Ok(password)
}

pub(crate) fn print_verifier() -> anyhow::Result<()> {
    println!("{}", password_verifier(&read_stdin()?)?);
    Ok(())
}
