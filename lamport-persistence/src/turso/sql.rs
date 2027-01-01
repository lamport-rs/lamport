//! Statements with their parameters, and the rows they return, for the Turso engine.

use ::turso::{Connection, Value};

use crate::{DatabaseError, Error, Result};

/// A statement under construction: its text, with a `?` for every bound value.
#[derive(Debug)]
pub(crate) struct Sql {
    text: String,
    params: Vec<Value>,
}

impl Sql {
    /// Starts a statement with `text`.
    pub(crate) fn new(text: &str) -> Self {
        Self {
            text: text.to_owned(),
            params: Vec::new(),
        }
    }

    /// Appends `text`.
    pub(crate) fn push(&mut self, text: &str) -> &mut Self {
        self.text.push_str(text);
        self
    }

    /// Appends a parameter holding `value`.
    pub(crate) fn bind(&mut self, value: impl Into<Value>) -> &mut Self {
        self.text.push('?');
        self.params.push(value.into());
        self
    }

    /// Appends a parameter for each of `values`, separated by commas.
    pub(crate) fn bind_all<V: Into<Value>>(&mut self, values: impl IntoIterator<Item = V>) -> &mut Self {
        for (index, value) in values.into_iter().enumerate() {
            if index > 0 {
                self.text.push_str(", ");
            }
            self.bind(value);
        }
        self
    }

    pub(crate) fn text(&self) -> &str {
        &self.text
    }

    pub(crate) fn params(&self) -> Vec<Value> {
        self.params.clone()
    }
}

/// Runs `sql` on `connection` and returns every row.
///
/// The connection prepares a statement once for each text and keeps it, because preparing costs several times as
/// much as a lookup.
pub(crate) async fn query(connection: &Connection, sql: &Sql) -> Result<Rows> {
    let mut statement = connection.prepare_cached(sql.text()).await?;
    let mut rows = statement.query(sql.params()).await?;
    let mut read = Vec::new();
    while let Some(row) = rows.next().await? {
        read.push(Row(row));
    }
    Ok(Rows(read))
}

/// Runs `sql` on `connection`, prepared as [`query`] prepares it, and returns how many rows
/// it changed.
pub(crate) async fn execute(connection: &Connection, sql: &Sql) -> Result<u64> {
    let mut statement = connection.prepare_cached(sql.text()).await?;
    Ok(statement.execute(sql.params()).await?)
}

/// Runs the statement `text`, which takes no values, prepared as [`query`] prepares it.
pub(crate) async fn run(connection: &Connection, text: &str) -> Result<()> {
    let mut statement = connection.prepare_cached(text).await?;
    statement.execute(()).await?;
    Ok(())
}

/// The rows of a query.
#[derive(Debug)]
pub(crate) struct Rows(Vec<Row>);

impl Rows {
    /// Returns the first row, if there is one.
    pub(crate) fn first(&self) -> Option<&Row> {
        self.0.first()
    }

    pub(crate) fn iter(&self) -> std::slice::Iter<'_, Row> {
        self.0.iter()
    }
}

/// A row, read by column.
#[derive(Debug)]
pub(crate) struct Row(::turso::Row);

impl Row {
    fn value(&self, column: usize) -> Result<Value> {
        Ok(self.0.get_value(column)?)
    }

    fn unexpected(column: usize, value: &Value, wanted: &str) -> Error {
        Error::Database(DatabaseError::message(format!(
            "column {column} holds {value:?}, not {wanted}"
        )))
    }

    pub(crate) fn int(&self, column: usize) -> Result<i64> {
        match self.value(column)? {
            Value::Integer(value) => Ok(value),
            other => Err(Self::unexpected(column, &other, "an integer")),
        }
    }

    pub(crate) fn text(&self, column: usize) -> Result<String> {
        match self.value(column)? {
            Value::Text(value) => Ok(value),
            other => Err(Self::unexpected(column, &other, "text")),
        }
    }

    pub(crate) fn blob(&self, column: usize) -> Result<Vec<u8>> {
        self.opt_blob(column)?
            .ok_or_else(|| Self::unexpected(column, &Value::Null, "a blob"))
    }

    pub(crate) fn opt_blob(&self, column: usize) -> Result<Option<Vec<u8>>> {
        match self.value(column)? {
            Value::Null => Ok(None),
            Value::Blob(value) => Ok(Some(value)),
            other => Err(Self::unexpected(column, &other, "a blob")),
        }
    }
}

#[cfg(test)]
mod tests {
    use ::turso::Value;

    use super::Sql;

    #[test]
    fn every_bound_value_gets_a_placeholder_in_order() {
        let mut sql = Sql::new("SELECT 1 WHERE a = ");
        sql.bind(1_i64).push(" AND b IN (").bind_all(["x", "y"]).push(")");
        assert_eq!(sql.text(), "SELECT 1 WHERE a = ? AND b IN (?, ?)");
        let text = |value: &str| Value::Text(value.to_owned());
        assert_eq!(sql.params(), [Value::Integer(1), text("x"), text("y")]);
    }
}
