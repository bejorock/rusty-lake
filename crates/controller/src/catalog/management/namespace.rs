use datafusion::sql::sqlparser::{
    dialect::GenericDialect, keywords::Keyword, parser::Parser, tokenizer::Token,
};
use lance::CatalogChange;
use tonic::Status;

pub(crate) fn is_namespace_ddl(sql: &str) -> bool {
    !matches!(parse(sql), Ok(None))
}

pub(crate) fn drop_path(change: CatalogChange) -> Result<(lance::ObjectPath, bool), Status> {
    match change {
        CatalogChange::DropNamespace {
            path,
            if_exists,
            database: false,
        } => Ok((path, if_exists)),
        _ => Err(super::invalid(
            "Scoped DROP NAMESPACE requires one plain namespace path",
        )),
    }
}

// sqlparser does not have a CREATE/DROP NAMESPACE AST. Parse just this
// command's small grammar using the same SQL tokenizer and identifier parser.
pub(crate) fn parse(sql: &str) -> Result<Option<CatalogChange>, Status> {
    use super::invalid;
    let mut p = Parser::new(&GenericDialect {})
        .try_with_sql(sql)
        .map_err(invalid)?;
    let create = if p.parse_keyword(Keyword::CREATE) {
        true
    } else if p.parse_keyword(Keyword::DROP) {
        false
    } else {
        return Ok(None);
    };
    if !matches!(p.next_token().token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("namespace"))
    {
        return Ok(None);
    }
    let conditional = if create {
        p.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS])
    } else {
        p.parse_keywords(&[Keyword::IF, Keyword::EXISTS])
    };
    let name = p.parse_object_name(false).map_err(invalid)?;
    let _ = p.consume_token(&Token::SemiColon);
    if p.peek_token().token != Token::EOF {
        return Err(invalid("Expected one namespace command without modifiers"));
    }
    let path = lance::namespace_path(&name).map_err(invalid)?;
    Ok(Some(if create {
        CatalogChange::CreateNamespace {
            path,
            if_not_exists: conditional,
            database: false,
        }
    } else {
        CatalogChange::DropNamespace {
            path,
            if_exists: conditional,
            database: false,
        }
    }))
}
