use datafusion::sql::sqlparser::{dialect::GenericDialect, parser::Parser, tokenizer::Token};
use lance::RelationKind;
use tonic::Status;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Resource {
    Namespace,
    Relation(RelationKind),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Grantee {
    User(String),
    Role(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Privilege {
    Usage,
    Create,
    Select,
    Insert,
    Delete,
}

impl Privilege {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Usage => "usage",
            Self::Create => "create",
            Self::Select => "select",
            Self::Insert => "insert",
            Self::Delete => "delete",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        [
            Self::Usage,
            Self::Create,
            Self::Select,
            Self::Insert,
            Self::Delete,
        ]
        .into_iter()
        .find(|p| value.eq_ignore_ascii_case(p.as_str()))
    }

    fn supports(self, kind: Resource) -> bool {
        match kind {
            Resource::Namespace => matches!(self, Self::Usage | Self::Create),
            Resource::Relation(RelationKind::Table) => {
                matches!(self, Self::Select | Self::Insert | Self::Delete)
            }
            Resource::Relation(RelationKind::View) => self == Self::Select,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RoleChange {
    Create(String),
    Drop(String),
    Membership {
        grant: bool,
        role: String,
        user: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Change {
    Role(RoleChange),
    Grant {
        grant: bool,
        privileges: Vec<Privilege>,
        resource: Resource,
        path: Vec<String>,
        grantee: Grantee,
    },
    Owner {
        resource: Resource,
        path: Vec<String>,
        owner: Grantee,
    },
}

pub(super) fn word(token: &Token, value: &str) -> bool {
    matches!(token, Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(value))
}

pub(super) fn invalid() -> Status {
    Status::invalid_argument("Invalid role or resource authorization command")
}

pub(super) fn expect(p: &mut Parser<'_>, value: &str) -> Result<(), Status> {
    if word(&p.next_token().token, value) {
        Ok(())
    } else {
        Err(invalid())
    }
}

pub(super) fn name(p: &mut Parser<'_>) -> Result<String, Status> {
    let id = p.parse_identifier().map_err(|_| invalid())?;
    let name = match id.quote_style {
        None => id.value.to_ascii_lowercase(),
        Some('"') => id.value,
        _ => return Err(invalid()),
    };
    if !crate::auth::valid_username(&name) || name.eq_ignore_ascii_case("public") {
        return Err(invalid());
    }
    Ok(name)
}

fn grantee(p: &mut Parser<'_>) -> Result<Grantee, Status> {
    let token = p.next_token().token;
    if word(&token, "USER") {
        Ok(Grantee::User(name(p)?))
    } else if word(&token, "ROLE") {
        Ok(Grantee::Role(name(p)?))
    } else {
        Err(invalid())
    }
}

fn resource(token: &Token) -> Option<Resource> {
    if word(token, "NAMESPACE") {
        Some(Resource::Namespace)
    } else if word(token, "TABLE") {
        Some(Resource::Relation(RelationKind::Table))
    } else if word(token, "VIEW") {
        Some(Resource::Relation(RelationKind::View))
    } else {
        None
    }
}

fn path(p: &mut Parser<'_>, resource: Resource) -> Result<Vec<String>, Status> {
    let name = p.parse_object_name(false).map_err(|_| invalid())?;
    match resource {
        Resource::Namespace => lance::namespace_path(&name),
        Resource::Relation(_) => lance::object_path(&name),
    }
    .map_err(|_| invalid())
}

fn privilege(token: &Token) -> Option<Privilege> {
    match token {
        Token::Word(w) if w.quote_style.is_none() => Privilege::parse(&w.value),
        _ => None,
    }
}

fn owner_change(
    p: &mut Parser<'_>,
    resource: Resource,
) -> Result<(lance::ObjectPath, Grantee), Status> {
    let path = path(p, resource)?;
    expect(p, "OWNER")?;
    expect(p, "TO")?;
    Ok((path, grantee(p)?))
}

impl Resource {
    pub(crate) fn native(self) -> lance::OwnedObjectKind {
        match self {
            Self::Namespace => lance::OwnedObjectKind::Namespace,
            Self::Relation(k) => k.into(),
        }
    }
}

/// Parse only an admitted object's owner statement, with an explicit user target.
pub(crate) fn owner_statement(
    sql: &str,
    allowed: impl FnOnce(Resource) -> bool,
) -> Result<Option<(Resource, lance::ObjectPath, String)>, Status> {
    if sql.len() > 4096 {
        return Ok(None);
    }
    let mut p = Parser::new(&GenericDialect {})
        .try_with_sql(sql)
        .map_err(|_| invalid())?;
    let [first, second] = p.peek_tokens_ref::<2>();
    let Some(resource) =
        resource(&second.token).filter(|r| word(&first.token, "ALTER") && allowed(*r))
    else {
        return Ok(None);
    };
    p.next_token();
    p.next_token();
    let (path, target) = owner_change(&mut p, resource)?;
    finish(&mut p)?;
    match target {
        Grantee::User(login) => Ok(Some((resource, path, login))),
        Grantee::Role(_) => Err(Status::unimplemented(
            "Scoped table ownership transfer requires a USER target",
        )),
    }
}

pub(super) fn finish(p: &mut Parser<'_>) -> Result<(), Status> {
    let _ = p.consume_token(&Token::SemiColon);
    if p.peek_token().token != Token::EOF {
        return Err(invalid());
    }
    Ok(())
}

/// Bounded frontend grammar: explicit USER/ROLE targets avoid ambiguous
/// namespaces between existing login names and the new ordinary role names.
pub(crate) fn parse(sql: &str) -> Result<Option<Change>, Status> {
    let dialect = GenericDialect {};
    let mut p = Parser::new(&dialect)
        .try_with_sql(sql)
        .map_err(|_| invalid())?;
    let [first, second] = p.peek_tokens_ref::<2>();
    let create = word(&first.token, "CREATE") && word(&second.token, "ROLE");
    let drop = word(&first.token, "DROP") && word(&second.token, "ROLE");
    let owner = word(&first.token, "ALTER")
        .then(|| resource(&second.token))
        .flatten();
    let grant = word(&first.token, "GRANT");
    let revoke = word(&first.token, "REVOKE");
    if !(create || drop || owner.is_some() || grant || revoke) {
        return Ok(None);
    }
    p.next_token();
    let change = if create || drop {
        p.next_token();
        let role = name(&mut p)?;
        Change::Role(if create {
            RoleChange::Create(role)
        } else {
            RoleChange::Drop(role)
        })
    } else if let Some(resource) = owner {
        p.next_token();
        let (path, owner) = owner_change(&mut p, resource)?;
        Change::Owner {
            resource,
            path,
            owner,
        }
    } else {
        let to = if grant { "TO" } else { "FROM" };
        let next = p.peek_token();
        if privilege(&next.token).is_some() {
            let mut privileges = Vec::new();
            loop {
                let privilege = privilege(&p.next_token().token).ok_or_else(invalid)?;
                if privileges.contains(&privilege) {
                    return Err(invalid());
                }
                privileges.push(privilege);
                if !p.consume_token(&Token::Comma) {
                    break;
                }
            }
            expect(&mut p, "ON")?;
            let resource = resource(&p.next_token().token).ok_or_else(invalid)?;
            if !privileges.iter().all(|p| p.supports(resource)) {
                return Err(invalid());
            }
            let path = path(&mut p, resource)?;
            expect(&mut p, to)?;
            Change::Grant {
                grant,
                privileges,
                resource,
                path,
                grantee: grantee(&mut p)?,
            }
        } else {
            expect(&mut p, "ROLE")?;
            let role = name(&mut p)?;
            expect(&mut p, to)?;
            expect(&mut p, "USER")?;
            Change::Role(RoleChange::Membership {
                grant,
                role,
                user: name(&mut p)?,
            })
        }
    };
    finish(&mut p)?;
    Ok(Some(change))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_only_single_bounded_commands() {
        assert_eq!(
            parse("GRANT ROLE analysts TO USER ALICE;").unwrap(),
            Some(Change::Role(RoleChange::Membership {
                grant: true,
                role: "analysts".into(),
                user: "alice".into()
            }))
        );
        assert_eq!(
            parse("REVOKE USAGE, CREATE ON NAMESPACE sales.archive FROM ROLE analysts").unwrap(),
            Some(Change::Grant {
                grant: false,
                privileges: vec![Privilege::Usage, Privilege::Create],
                resource: Resource::Namespace,
                path: vec!["sales".into(), "archive".into()],
                grantee: Grantee::Role("analysts".into()),
            })
        );
        assert!(matches!(
            parse("ALTER NAMESPACE sales OWNER TO USER alice"),
            Ok(Some(Change::Owner { .. }))
        ));
        assert!(matches!(parse("DROP NAMESPACE sales"), Ok(None)));
        for sql in [
            "GRANT ROLE x TO ROLE y",
            "GRANT ROLE x TO USER y WITH ADMIN OPTION",
            "GRANT USAGE ON NAMESPACE sales TO USER PUBLIC",
            "DROP ROLE x CASCADE",
            "CREATE ROLE x; SELECT 1",
            "ALTER NAMESPACE sales RENAME TO x",
        ] {
            assert!(parse(sql).is_err(), "{sql}");
        }
    }
}
