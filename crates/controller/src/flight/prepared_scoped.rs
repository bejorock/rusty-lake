//! Syntax-only classification; execution always uses the regular scoped dispatcher.
use datafusion::sql::{
    parser::{DFParser, Statement},
    sqlparser::{
        ast::Statement as Ast,
        dialect::GenericDialect,
        tokenizer::{Token, Tokenizer},
    },
};
use tonic::Status;

pub(super) fn is_update(sql: &str) -> Result<bool, Status> {
    let statements = match DFParser::parse_sql(sql) {
        Ok(statements) => statements,
        Err(_) => return Ok(false),
    };
    if statements.len() != 1 {
        return Ok(false);
    }
    let update = matches!(statements.front(), Some(Statement::Statement(ast)) if matches!(ast.as_ref(), Ast::Insert(_) | Ast::Delete(_)));
    if update
        && Tokenizer::new(&GenericDialect {}, sql)
            .tokenize()
            .map_err(|e| Status::invalid_argument(e.to_string()))?
            .iter()
            .any(|token| matches!(token, Token::Placeholder(_)))
    {
        return Err(Status::unimplemented("Bound parameters are not supported"));
    }
    Ok(update)
}
