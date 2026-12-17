pub type ToSqlError = Box<dyn std::error::Error + Sync + Send>;

/// RUSTRINO PATCH (RUSTRINO_PATCH.md): a PostgreSQL ERROR with `sqlstate` for a
/// value that cannot be encoded or decoded (instead of a panic or a changed value).
pub(crate) fn user_error(sqlstate: &str, message: String) -> pgwire::error::PgWireError {
    pgwire::error::PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new(
        "ERROR".to_string(),
        sqlstate.to_string(),
        message,
    )))
}
