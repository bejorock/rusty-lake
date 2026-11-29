use sqlparser::{
    dialect::GenericDialect,
    tokenizer::{Location, Token, Tokenizer},
};

const MAX_STATEMENT_BYTES: usize = 1024 * 1024;

pub(super) struct Command {
    pub(super) sql: String,
    pub(super) update: bool,
}

/// Split on actual SQL terminators, but send the original SQL text to the server.
/// In particular, do not use the upstream SQL AST to accept/reject Erica DDL.
#[derive(Default)]
pub(super) struct SqlInput(String);

impl SqlInput {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.0.clear();
    }

    pub(super) fn push(&mut self, line: &str) -> anyhow::Result<Vec<Command>> {
        if self.0.len().saturating_add(line.len()) > MAX_STATEMENT_BYTES {
            self.clear();
            anyhow::bail!("SQL input exceeds 1 MiB; input cleared");
        }
        self.0.push_str(line);
        let mut tokens = Vec::new();
        let outcome = Tokenizer::new(&GenericDialect {}, &self.0)
            .tokenize_with_location_into_buf(&mut tokens);
        if outcome
            .as_ref()
            .is_err_and(|error| !is_incomplete(&error.message))
        {
            self.clear();
            anyhow::bail!("Cannot tokenize SQL input; input cleared");
        }

        let mut position = Location { line: 1, column: 1 };
        let mut offsets = self.0.char_indices().map(|(byte, ch)| {
            let current = position;
            if ch == '\n' {
                position.line += 1;
                position.column = 1;
            } else {
                position.column += 1;
            }
            (current, byte)
        });
        let mut first = None;
        let mut start = 0;
        let mut commands = Vec::new();
        for token in &tokens {
            match &token.token {
                Token::Whitespace(_) => {}
                Token::SemiColon => {
                    let end = offsets
                        .find(|(location, _)| *location == token.span.start)
                        .expect("tokenizer positions refer to input characters")
                        .1
                        + 1;
                    if let Some(update) = first.take() {
                        commands.push(Command {
                            sql: self.0[start..end].trim().to_owned(),
                            update,
                        });
                    }
                    start = end;
                }
                token => {
                    first.get_or_insert_with(|| is_update(token));
                }
            }
        }
        if first.is_none() && outcome.is_ok() {
            self.clear();
        } else {
            self.0.drain(..start);
        }
        Ok(commands)
    }
}

fn is_update(token: &Token) -> bool {
    matches!(token, Token::Word(word) if word.quote_style.is_none()
        && matches!(word.value.to_ascii_uppercase().as_str(),
            "CREATE" | "DROP" | "INSERT" | "DELETE" | "ALTER" | "GRANT" | "REVOKE" | "CALL" | "UPDATE"))
}

fn is_incomplete(message: &str) -> bool {
    message.starts_with("Unterminated ")
        || message == "Unexpected EOF while in a multi-line comment"
        || (message.starts_with("Expected close delimiter") && message.ends_with("before EOF."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_multiline_utf8_without_losing_original_sql() {
        let mut input = SqlInput::default();
        assert!(input
            .push("-- not a command ;\nSELECT 'café;\n")
            .unwrap()
            .is_empty());
        let output = input.push("雪'; SELECT 2; /* comment ; */\n").unwrap();
        assert_eq!(output[0].sql, "-- not a command ;\nSELECT 'café;\n雪';");
        assert_eq!(output[1].sql, "SELECT 2;");
        assert!(!output.iter().any(|command| command.update));
        assert!(input.is_empty());
    }

    #[test]
    fn classifies_writes_and_preserves_incomplete_tail() {
        let mut input = SqlInput::default();
        let output = input
            .push("; /* write */ CrEaTe NAMESPACE sales; DELETE\n")
            .unwrap();
        assert_eq!(output.len(), 1);
        assert!(output[0].update);
        let output = input
            .push("FROM sales.orders; WITH x AS (SELECT 1) SELECT * FROM x;\n")
            .unwrap();
        assert_eq!(output[0].sql, "DELETE\nFROM sales.orders;");
        assert!(output[0].update);
        assert!(!output[1].update);
        assert!(input.is_empty());
    }

    #[test]
    fn ignores_terminators_inside_delimited_tokens() {
        let mut input = SqlInput::default();
        let output = input
            .push("SELECT $$a;b$$ AS \"a;b\", 'x'';y'; /* nested /* ; */")
            .unwrap();
        assert_eq!(output.len(), 1);
        assert!(!input.is_empty());
        assert!(input.push(" still inside ; */\n").unwrap().is_empty());
        assert!(input.is_empty());
        assert!(input.push("SELECT \"unterminated\n").unwrap().is_empty());
        input.clear();
        assert_eq!(input.push("SELECT 1;").unwrap().len(), 1);
    }
}
