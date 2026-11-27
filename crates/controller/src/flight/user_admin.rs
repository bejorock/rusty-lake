//! Frontend-only account commands. These never enter DataFusion, Ballista, or
//! the warehouse write ledger. Only prepared updates may carry a password.
use std::sync::Arc;

use arrow_flight::{
    decode::FlightRecordBatchStream, error::FlightError, sql::server::PeekableFlightDataStream,
};
use datafusion::{
    arrow::{
        array::{Array, BooleanArray, LargeStringArray, StringArray},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    sql::sqlparser::{
        dialect::GenericDialect,
        parser::Parser,
        tokenizer::{Token, Tokenizer},
    },
};
use futures::StreamExt;
use tonic::Status;
use zeroize::Zeroizing;

use super::{handles::ResultPlan, status::internal, SqlService};
use crate::auth::{self, Auth, Caller, UserChange};

pub(super) enum Command {
    Show,
    Change(UserChange),
}

fn word(token: &Token, expected: &str) -> bool {
    matches!(token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(expected))
}

fn invalid_command() -> Status {
    Status::invalid_argument("Expected SHOW USERS, CREATE USER name PASSWORD ?, ALTER USER name ENABLE | DISABLE | PASSWORD ?, or DROP USER [IF EXISTS] name. Passwords must be bound, not written as SQL literals")
}

pub(super) fn parse(sql: &str) -> Result<Option<Command>, Status> {
    let dialect = GenericDialect {};
    let mut tokens = Vec::new();
    let result = Tokenizer::new(&dialect, sql).tokenize_with_location_into_buf(&mut tokens);
    let mut p = Parser::new(&dialect).with_tokens_with_locations(tokens);
    let [first, second] = p.peek_tokens_ref::<2>();
    let show = word(&first.token, "SHOW") && word(&second.token, "USERS");
    let create = word(&first.token, "CREATE") && word(&second.token, "USER");
    let alter = word(&first.token, "ALTER") && word(&second.token, "USER");
    let drop = word(&first.token, "DROP") && word(&second.token, "USER");
    if !show && !create && !alter && !drop {
        return Ok(None);
    }
    result.map_err(|_| invalid_command())?;
    p.next_token();
    p.next_token();
    let command = if show {
        Command::Show
    } else {
        let if_exists = if drop && word(&p.peek_token().token, "IF") {
            p.next_token();
            if !word(&p.next_token().token, "EXISTS") {
                return Err(invalid_command());
            }
            true
        } else {
            false
        };
        let name = p.parse_identifier().map_err(|_| invalid_command())?;
        let username = match name.quote_style {
            None => name.value.to_ascii_lowercase(),
            Some('"') => name.value,
            _ => return Err(invalid_command()),
        };
        if !auth::valid_username(&username) {
            return Err(Status::invalid_argument("Invalid username"));
        }
        if drop {
            Command::Change(UserChange::Drop {
                name: username,
                if_exists,
            })
        } else {
            let verb = p.next_token().token;
            let change = if word(&verb, "PASSWORD")
                && matches!(p.next_token().token, Token::Placeholder(s) if s == "?" || s == "$1")
            {
                if create {
                    UserChange::Create(username)
                } else {
                    UserChange::ResetPassword(username)
                }
            } else if !create && (word(&verb, "ENABLE") || word(&verb, "DISABLE")) {
                UserChange::SetEnabled(username, word(&verb, "ENABLE"))
            } else {
                return Err(invalid_command());
            };
            Command::Change(change)
        }
    };
    let _ = p.consume_token(&Token::SemiColon);
    if p.peek_token().token != Token::EOF {
        return Err(invalid_command());
    }
    Ok(Some(command))
}

pub(super) fn parameter_schema(change: &UserChange) -> Schema {
    if change.needs_password() {
        Schema::new(vec![Field::new("password", DataType::Utf8, false)])
    } else {
        Schema::empty()
    }
}

impl SqlService {
    fn user_admin_auth(&self) -> Result<&Auth, Status> {
        self.auth
            .as_deref()
            .ok_or_else(|| Status::permission_denied("Managed account administrator required"))
    }

    pub(super) async fn plan_user_admin(
        &self,
        command: Command,
        caller: &Caller,
    ) -> Result<ResultPlan, Status> {
        let auth = self.user_admin_auth()?;
        auth.require_admin(caller).await?;
        Ok(match command {
            Command::Show => ResultPlan::ShowUsers,
            Command::Change(change) => ResultPlan::UserUpdate(change),
        })
    }

    pub(super) async fn resolve_user_list(
        &self,
        plan: ResultPlan,
        caller: &Caller,
    ) -> Result<ResultPlan, Status> {
        if !matches!(plan, ResultPlan::ShowUsers) {
            return Ok(plan);
        }
        let rows = self.user_admin_auth()?.list_users(caller).await?;
        let schema = user_list_schema();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|r| r.id.to_string()),
                )),
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|r| &r.username),
                )),
                Arc::new(BooleanArray::from_iter(
                    rows.iter().map(|r| Some(r.enabled)),
                )),
                Arc::new(BooleanArray::from_iter(
                    rows.iter().map(|r| Some(r.is_admin)),
                )),
            ],
        )
        .map_err(internal)?;
        Ok(ResultPlan::Metadata(batch))
    }

    pub(super) async fn execute_plain_user_admin(
        &self,
        command: Command,
        caller: &Caller,
    ) -> Result<i64, Status> {
        let auth = self.user_admin_auth()?;
        auth.require_admin(caller).await?;
        match command {
            Command::Change(change) if !change.needs_password() => {
                self.apply_user_update(auth, caller, change, None).await
            }
            Command::Change(_) => Err(Status::invalid_argument(
                "Prepare the statement and bind one password; do not use a SQL password literal",
            )),
            Command::Show => Err(Status::invalid_argument("SHOW USERS is a query")),
        }
    }

    pub(super) async fn execute_user_admin(
        &self,
        caller: &Caller,
        change: UserChange,
        stream: PeekableFlightDataStream,
    ) -> Result<i64, Status> {
        let auth = self.user_admin_auth()?;
        auth.require_admin(caller).await?;
        let secret = self.read_admin_password(&change, stream).await?;
        self.apply_user_update(auth, caller, change, secret).await
    }

    async fn apply_user_update(
        &self,
        auth: &Auth,
        caller: &Caller,
        change: UserChange,
        secret: Option<Zeroizing<Vec<u8>>>,
    ) -> Result<i64, Status> {
        if self.namespace_preview {
            if let UserChange::Drop { name, if_exists } = change {
                return self.preview_drop_user(caller, &name, if_exists).await;
            }
        }
        auth.change_user(caller, change, secret).await
    }

    async fn read_admin_password(
        &self,
        change: &UserChange,
        stream: PeekableFlightDataStream,
    ) -> Result<Option<Zeroizing<Vec<u8>>>, Status> {
        let invalid = || {
            Status::invalid_argument("Bind exactly one non-null UTF-8 password (1–1024 bytes); other user updates take no parameters")
        };
        let needs_password = change.needs_password();
        tokio::time::timeout(self.app.execution_timeout, async {
            let mut parameters = FlightRecordBatchStream::new_from_flight_data(
                stream.map(|m| m.map_err(FlightError::from)),
            );
            let mut secret = None;
            while let Some(batch) = parameters.next().await {
                let batch = batch.map_err(|_| invalid())?;
                if !needs_password && batch.num_columns() == 0 && batch.num_rows() == 0 {
                    continue;
                }
                if !needs_password
                    || secret.is_some()
                    || batch.num_columns() != 1
                    || batch.num_rows() != 1
                    || batch.column(0).is_null(0)
                {
                    return Err(invalid());
                }
                let column = batch.column(0).as_any();
                let value = column
                    .downcast_ref::<StringArray>()
                    .map(|s| s.value(0))
                    .or_else(|| {
                        column
                            .downcast_ref::<LargeStringArray>()
                            .map(|s| s.value(0))
                    })
                    .ok_or_else(invalid)?;
                if !(1..=auth::MAX_PASSWORD).contains(&value.len()) {
                    return Err(invalid());
                }
                secret = Some(Zeroizing::new(value.as_bytes().to_vec()));
            }
            if needs_password != secret.is_some()
                || parameters
                    .schema()
                    .is_some_and(|s| s.fields().len() != usize::from(needs_password))
            {
                return Err(invalid());
            }
            Ok(secret)
        })
        .await
        .map_err(|_| Status::deadline_exceeded("User update parameter stream timed out"))?
    }
}

pub(super) fn user_list_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("username", DataType::Utf8, false),
        Field::new("enabled", DataType::Boolean, false),
        Field::new("is_admin", DataType::Boolean, false),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_single_drop_user_statement() {
        assert!(
            matches!(parse("drop user Reporter;"), Ok(Some(Command::Change(UserChange::Drop { name, if_exists: false }))) if name == "reporter")
        );
        assert!(
            matches!(parse("DROP USER IF EXISTS \"Case-Name\""), Ok(Some(Command::Change(UserChange::Drop { name, if_exists: true }))) if name == "Case-Name")
        );
        assert!(matches!(parse("DROP TABLE reporter"), Ok(None)));
        for sql in [
            "DROP USER",
            "DROP USER IF EXISTS",
            "DROP USER x CASCADE",
            "DROP USER x, y",
            "DROP USER x.y",
            "DROP USER x; SELECT 1",
        ] {
            assert_eq!(
                parse(sql).err().expect(sql).code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn only_explicit_top_level_admin_commands_are_recognized() {
        assert!(matches!(
            parse("/* user admin */ SHOW users;"),
            Ok(Some(Command::Show))
        ));
        assert!(
            matches!(parse("CREATE USER Reporter PASSWORD ?"), Ok(Some(Command::Change(UserChange::Create(n)))) if n == "reporter")
        );
        assert!(
            matches!(parse("ALTER USER \"Case-Name\" PASSWORD $1;"), Ok(Some(Command::Change(UserChange::ResetPassword(n)))) if n == "Case-Name")
        );
        assert!(
            matches!(parse("ALTER USER reporter DISABLE"), Ok(Some(Command::Change(UserChange::SetEnabled(n, false)))) if n == "reporter")
        );
        for sql in [
            "SELECT 'SHOW USERS'",
            "CREATE TABLE users (id BIGINT)",
            "ALTER TABLE users ENABLE",
        ] {
            assert!(matches!(parse(sql), Ok(None)));
        }
        for sql in [
            "CREATE USER x PASSWORD 'fake-secret'",
            "ALTER USER x PASSWORD 'fake-secret",
            "ALTER USER x ADMIN",
            "SHOW USERS; SELECT 1",
            "CREATE USER x PASSWORD $2",
            "ALTER USER x.y DISABLE",
        ] {
            let error = parse(sql).err().expect(sql);
            assert!(!error.message().contains("fake-secret"));
        }
    }
}
