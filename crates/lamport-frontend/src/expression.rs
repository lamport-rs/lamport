//! The expression language of ad-hoc queries and persistent stream filters.
//!
//! A query is a filter optionally followed by stages, separated by `|`:
//!
//! ```text
//! type = "OrderPlaced" and tags.customer = "c-1" | select(token, type) | limit(10)
//! ```
//!
//! A filter compares fields with literals using `=`, `!=`, `<`, `<=`, `>`, `>=`, `contains`,
//! and `in [..]`, combined with `and`, `or`, `not`, and parentheses. An empty filter selects
//! everything. The fields are the columns of what is filtered, given by a [`Schema`]; a
//! column that holds a map, such as `metaData` or `tags`, is addressed by key as
//! `metaData.<key>`. `timestamp` compares as milliseconds since the epoch.
//!
//! A filter is as long and as deep as the node's [`Limits`] allow when a client sends it, and one
//! that was stored is read whatever they are now.
//!
//! The stages are `select(field, ..)`, which keeps only the named columns, `limit(n)`, which
//! stops after `n` rows, and `count()`, which replaces the rows with their number.

use std::cmp::Ordering;

use crate::limits::Limits;
use crate::proto::compat::INVALID_IDENTIFIER;
use crate::proto::grpc::event::Event;
use crate::proto::grpc::meta_data_value::Data as MetaData;

/// Most parentheses and `not`s inside each other a filter may ever have, whatever the limits.
///
/// Parsing a filter and comparing an event with it are calls within calls, one or more for each
/// level, on a worker thread's stack of 2 MiB.
pub(crate) const MAX_FILTER_DEPTH: usize = 256;

/// The columns a filter or a query can refer to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Schema {
    /// Columns, in the order query results list them.
    pub(crate) columns: &'static [&'static str],
    /// The columns among them that hold a map and are addressed as `<column>.<key>`.
    pub(crate) maps: &'static [&'static str],
}

/// The fields of an event as persistent streams deliver it, for their filters.
pub(crate) const DELIVERED_EVENT: Schema = Schema {
    columns: &[
        "token",
        "eventIdentifier",
        "aggregateIdentifier",
        "aggregateSequenceNumber",
        "aggregateType",
        "payloadType",
        "payloadRevision",
        "payloadData",
        "timestamp",
        "metaData",
    ],
    maps: &["metaData"],
};

/// The columns of an ad-hoc query over events.
pub(crate) const EVENTS: Schema = Schema {
    columns: &[
        "token",
        "eventIdentifier",
        "type",
        "version",
        "data",
        "timestamp",
        "metaData",
        "tags",
    ],
    maps: &["metaData", "tags"],
};

/// The columns of an ad-hoc query over snapshots.
pub(crate) const SNAPSHOTS: Schema = Schema {
    columns: &["key", "sequence", "type", "version", "timestamp", "data", "metaData"],
    maps: &["metaData"],
};

/// Something a filter can be applied to: it has a value for each column of its schema.
pub(crate) trait Record {
    /// Returns the value of a column that holds a single value.
    fn field(&self, column: &str) -> Value;

    /// Returns the value stored under `key` in a column that holds a map.
    fn entry(&self, column: &str, key: &str) -> Value;
}

/// An event as persistent streams deliver it, at its token.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Delivered<'a> {
    /// Token of the event.
    pub(crate) token: i64,
    /// The event.
    pub(crate) event: &'a Event,
}

impl Record for Delivered<'_> {
    #[allow(clippy::cast_precision_loss, reason = "tokens and timestamps stay far below 2^53")]
    fn field(&self, column: &str) -> Value {
        let event = self.event;
        let payload = event.payload.as_ref();
        match column {
            "token" => Value::Number(self.token as f64),
            "eventIdentifier" => Value::Text(event.message_identifier.clone()),
            "aggregateIdentifier" => Value::Text(event.aggregate_identifier.clone()),
            "aggregateSequenceNumber" => Value::Number(event.aggregate_sequence_number as f64),
            "aggregateType" => Value::Text(event.aggregate_type.clone()),
            "payloadType" => Value::Text(payload.map(|payload| payload.r#type.clone()).unwrap_or_default()),
            "payloadRevision" => Value::Text(payload.map(|payload| payload.revision.clone()).unwrap_or_default()),
            "payloadData" => Value::Text(
                payload
                    .map(|payload| String::from_utf8_lossy(&payload.data).into_owned())
                    .unwrap_or_default(),
            ),
            "timestamp" => Value::Number(event.timestamp as f64),
            _ => Value::Missing,
        }
    }

    #[allow(clippy::cast_precision_loss, reason = "metadata numbers compare as doubles")]
    fn entry(&self, _column: &str, key: &str) -> Value {
        match self.event.meta_data.get(key).and_then(|value| value.data.as_ref()) {
            Some(MetaData::TextValue(text)) => Value::Text(text.clone()),
            Some(MetaData::NumberValue(number)) => Value::Number(*number as f64),
            Some(MetaData::DoubleValue(double)) => Value::Number(*double),
            Some(MetaData::BooleanValue(boolean)) => Value::Boolean(*boolean),
            Some(MetaData::BytesValue(_)) | None => Value::Missing,
        }
    }
}

/// A value an operand evaluates to.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Text(String),
    Number(f64),
    Boolean(bool),
    Missing,
}

impl Value {
    /// Orders two values: numerically if both are numbers or look like numbers, else as text.
    fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self.as_number(), other.as_number()) {
            (Some(left), Some(right)) => left.partial_cmp(&right),
            _ => Some(self.as_text()?.cmp(&other.as_text()?)),
        }
    }

    fn as_number(&self) -> Option<f64> {
        match self {
            Self::Number(number) => Some(*number),
            Self::Text(text) => text.trim().parse().ok(),
            Self::Boolean(_) | Self::Missing => None,
        }
    }

    fn as_text(&self) -> Option<String> {
        match self {
            Self::Text(text) => Some(text.clone()),
            Self::Number(number) => Some(number.to_string()),
            Self::Boolean(boolean) => Some(boolean.to_string()),
            Self::Missing => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Operand {
    Field(String),
    Entry(String, String),
    Literal(Value),
}

impl Operand {
    fn evaluate(&self, record: &dyn Record) -> Value {
        match self {
            Self::Literal(value) => value.clone(),
            Self::Field(column) => record.field(column),
            Self::Entry(column, key) => record.entry(column, key),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Comparison {
    Equal,
    NotEqual,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
    Contains,
}

#[derive(Debug, Clone, PartialEq)]
enum Node {
    Always,
    Compare(Operand, Comparison, Operand),
    In(Operand, Vec<Operand>),
    Truthy(Operand),
    Not(Box<Node>),
    /// Every one of them. A chain of `and`s is one node, so that its length costs no stack.
    All(Vec<Node>),
    /// At least one of them, for a chain of `or`s.
    Any(Vec<Node>),
}

impl Node {
    fn matches(&self, record: &dyn Record) -> bool {
        match self {
            Self::Always => true,
            Self::Not(inner) => !inner.matches(record),
            Self::All(nodes) => nodes.iter().all(|node| node.matches(record)),
            Self::Any(nodes) => nodes.iter().any(|node| node.matches(record)),
            Self::Truthy(operand) => operand.evaluate(record) == Value::Boolean(true),
            Self::In(operand, options) => {
                let value = operand.evaluate(record);
                options
                    .iter()
                    .any(|option| value.compare(&option.evaluate(record)) == Some(Ordering::Equal))
            }
            Self::Compare(left, comparison, right) => {
                let (left, right) = (left.evaluate(record), right.evaluate(record));
                if *comparison == Comparison::Contains {
                    return matches!((left.as_text(), right.as_text()), (Some(left), Some(right)) if left.contains(&right));
                }
                let Some(ordering) = left.compare(&right) else {
                    return *comparison == Comparison::NotEqual;
                };
                match comparison {
                    Comparison::Equal => ordering == Ordering::Equal,
                    Comparison::NotEqual => ordering != Ordering::Equal,
                    Comparison::Less => ordering == Ordering::Less,
                    Comparison::LessOrEqual => ordering != Ordering::Greater,
                    Comparison::Greater => ordering == Ordering::Greater,
                    Comparison::GreaterOrEqual => ordering != Ordering::Less,
                    Comparison::Contains => false,
                }
            }
        }
    }
}

/// A filter over records of one schema.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Expression(Node);

impl Expression {
    /// Parses a filter over `schema`, as large as `limits` allow. An empty or blank text selects
    /// everything.
    pub(crate) fn parse(text: &str, schema: Schema, limits: &Limits) -> Result<Self, String> {
        let query = Query::parse(text, schema, limits)?;
        if query.stages.is_empty() {
            Ok(query.filter)
        } else {
            Err("a filter cannot have stages".to_owned())
        }
    }

    /// Parses a filter that was allowed when it was stored. Limits lowered since don't apply.
    pub(crate) fn stored(text: &str, schema: Schema) -> Result<Self, String> {
        let limits = Limits {
            filter_bytes: usize::MAX,
            filter_depth: MAX_FILTER_DEPTH,
            filter_terms: usize::MAX,
            ..Limits::default()
        };
        Self::parse(text, schema, &limits)
    }

    /// Returns whether `record` passes the filter.
    pub(crate) fn matches(&self, record: &dyn Record) -> bool {
        self.0.matches(record)
    }
}

/// A step applied to the rows that pass a query's filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Keep only these columns.
    Select(Vec<String>),
    /// Stop after this many rows.
    Limit(u64),
    /// Replace the rows with their number.
    Count,
}

/// A parsed ad-hoc query: a filter and the stages after it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Query {
    pub(crate) filter: Expression,
    pub(crate) stages: Vec<Stage>,
    schema: Schema,
}

impl Query {
    /// Parses a query over `schema`, as large as `limits` allow.
    pub(crate) fn parse(text: &str, schema: Schema, limits: &Limits) -> Result<Self, String> {
        if text.len() > limits.filter_bytes {
            return Err(format!(
                "the filter has {} bytes, and may have {}",
                text.len(),
                limits.filter_bytes
            ));
        }
        let mut parser = Parser {
            tokens: tokenize(text)?,
            position: 0,
            schema,
            depth_left: limits.filter_depth,
            terms_left: limits.filter_terms,
            limits,
        };
        // A query without a filter may start with its first stage, with or without a pipe.
        let mut stages = Vec::new();
        let filter = if parser.at_end() || parser.peek_is(&Token::Pipe) {
            Node::Always
        } else if parser.at_stage() {
            stages.push(parser.stage()?);
            Node::Always
        } else {
            parser.or()?
        };
        while parser.take(&Token::Pipe) {
            stages.push(parser.stage()?);
        }
        if parser.at_end() {
            Ok(Self {
                filter: Expression(filter),
                stages,
                schema,
            })
        } else {
            Err(format!("unexpected {}", parser.describe()))
        }
    }

    /// Returns the columns the query's rows carry.
    pub(crate) fn columns(&self) -> Vec<String> {
        let mut columns: Vec<String> = self.schema.columns.iter().map(|column| (*column).to_owned()).collect();
        for stage in &self.stages {
            match stage {
                Stage::Select(selected) => columns.clone_from(selected),
                Stage::Count => columns = vec!["count".to_owned()],
                Stage::Limit(_) => {}
            }
        }
        columns
    }

    /// Returns the number of rows after which the query stops, if it has a limit.
    pub(crate) fn limit(&self) -> Option<u64> {
        self.stages.iter().find_map(|stage| {
            if let Stage::Limit(limit) = stage {
                Some(*limit)
            } else {
                None
            }
        })
    }

    /// Returns whether the query reports the number of rows instead of the rows.
    pub(crate) fn counts(&self) -> bool {
        self.stages.contains(&Stage::Count)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Text(String),
    Number(f64),
    Symbol(&'static str),
    Pipe,
}

fn tokenize(text: &str) -> Result<Vec<Token>, String> {
    let characters: Vec<char> = text.chars().collect();
    let mut tokens = Vec::new();
    let mut index = 0;
    while let Some(&character) = characters.get(index) {
        if character.is_whitespace() {
            index += 1;
        } else if character == '"' || character == '\'' {
            let mut value = String::new();
            index += 1;
            loop {
                match characters.get(index) {
                    None => return Err("a quoted text is not closed".to_owned()),
                    Some(end) if *end == character => break,
                    Some('\\') if index + 1 < characters.len() => {
                        value.push(characters[index + 1]);
                        index += 1;
                    }
                    Some(other) => value.push(*other),
                }
                index += 1;
            }
            index += 1;
            tokens.push(Token::Text(value));
        } else if character.is_ascii_digit()
            || (character == '-' && characters.get(index + 1).is_some_and(char::is_ascii_digit))
        {
            let start = index;
            index += 1;
            while characters
                .get(index)
                .is_some_and(|next| next.is_ascii_digit() || *next == '.')
            {
                index += 1;
            }
            let literal: String = characters[start..index].iter().collect();
            tokens.push(Token::Number(
                literal.parse().map_err(|_error| format!("{literal} is not a number"))?,
            ));
        } else if character.is_alphabetic() || character == '_' {
            let start = index;
            while characters
                .get(index)
                .is_some_and(|next| next.is_alphanumeric() || matches!(next, '_' | '.' | '-'))
            {
                index += 1;
            }
            tokens.push(Token::Word(characters[start..index].iter().collect()));
        } else {
            let pair: String = characters[index..characters.len().min(index + 2)].iter().collect();
            let symbol = ["!=", "<>", "<=", ">="].into_iter().find(|symbol| pair == *symbol);
            let symbol = symbol.or_else(|| {
                ["=", "<", ">", "(", ")", "[", "]", ","]
                    .into_iter()
                    .find(|symbol| pair.starts_with(symbol))
            });
            match symbol {
                Some(symbol) => {
                    index += symbol.len();
                    tokens.push(Token::Symbol(symbol));
                }
                None if character == '|' => {
                    index += 1;
                    tokens.push(Token::Pipe);
                }
                None => return Err(format!("unexpected character {character:?}")),
            }
        }
    }
    Ok(tokens)
}

struct Parser<'a> {
    tokens: Vec<Token>,
    position: usize,
    schema: Schema,
    /// Levels the filter may still go down from where the parser is.
    depth_left: usize,
    /// Conditions the filter may still have.
    terms_left: usize,
    limits: &'a Limits,
}

impl Parser<'_> {
    /// Parses what is one level further down with `inner`.
    fn deeper(&mut self, inner: impl FnOnce(&mut Self) -> Result<Node, String>) -> Result<Node, String> {
        self.depth_left = self.depth_left.checked_sub(1).ok_or_else(|| {
            format!(
                "the filter has more than {} parentheses and nots inside each other",
                self.limits.filter_depth
            )
        })?;
        let node = inner(self)?;
        self.depth_left += 1;
        Ok(node)
    }

    /// Counts one more condition.
    fn count_term(&mut self) -> Result<(), String> {
        self.terms_left = self
            .terms_left
            .checked_sub(1)
            .ok_or_else(|| format!("the filter has more than {} conditions", self.limits.filter_terms))?;
        Ok(())
    }

    fn at_end(&self) -> bool {
        self.position >= self.tokens.len()
    }

    /// Returns whether the next tokens start a stage: a stage name and an opening parenthesis.
    fn at_stage(&self) -> bool {
        let named = matches!(self.tokens.get(self.position), Some(Token::Word(word))
            if ["select", "limit", "count"].contains(&word.to_ascii_lowercase().as_str()));
        named && self.tokens.get(self.position + 1) == Some(&Token::Symbol("("))
    }

    fn peek_is(&self, token: &Token) -> bool {
        self.tokens.get(self.position) == Some(token)
    }

    fn take(&mut self, token: &Token) -> bool {
        let found = self.peek_is(token);
        if found {
            self.position += 1;
        }
        found
    }

    fn take_word(&mut self, word: &str) -> bool {
        let found =
            matches!(self.tokens.get(self.position), Some(Token::Word(found)) if found.eq_ignore_ascii_case(word));
        if found {
            self.position += 1;
        }
        found
    }

    fn expect(&mut self, symbol: &'static str) -> Result<(), String> {
        if self.take(&Token::Symbol(symbol)) {
            Ok(())
        } else {
            Err(format!("expected {symbol:?}, found {}", self.describe()))
        }
    }

    fn describe(&self) -> String {
        match self.tokens.get(self.position) {
            None => "the end of the expression".to_owned(),
            Some(Token::Word(word)) => format!("{word:?}"),
            Some(Token::Text(text)) => format!("text {text:?}"),
            Some(Token::Number(number)) => format!("number {number}"),
            Some(Token::Symbol(symbol)) => format!("{symbol:?}"),
            Some(Token::Pipe) => "\"|\"".to_owned(),
        }
    }

    fn or(&mut self) -> Result<Node, String> {
        let first = self.and()?;
        self.chain(first, "or", Self::and, Node::Any)
    }

    /// Parses the rest of a chain that `first` starts and `word` links. A chain of one is itself.
    fn chain(
        &mut self,
        first: Node,
        word: &str,
        next: impl Fn(&mut Self) -> Result<Node, String>,
        chained: impl FnOnce(Vec<Node>) -> Node,
    ) -> Result<Node, String> {
        if !self.take_word(word) {
            return Ok(first);
        }
        let mut nodes = vec![first, next(self)?];
        while self.take_word(word) {
            nodes.push(next(self)?);
        }
        Ok(chained(nodes))
    }

    fn and(&mut self) -> Result<Node, String> {
        let first = self.unary()?;
        self.chain(first, "and", Self::unary, Node::All)
    }

    fn unary(&mut self) -> Result<Node, String> {
        if self.take_word("not") {
            return self.deeper(|inner| Ok(Node::Not(Box::new(inner.unary()?))));
        }
        if self.take(&Token::Symbol("(")) {
            return self.deeper(|inner| {
                let node = inner.or()?;
                inner.expect(")")?;
                Ok(node)
            });
        }
        let left = self.operand()?;
        if self.take_word("contains") {
            self.count_term()?;
            return Ok(Node::Compare(left, Comparison::Contains, self.operand()?));
        }
        if self.take_word("in") {
            self.count_term()?;
            self.expect("[")?;
            let mut options = Vec::new();
            while !self.take(&Token::Symbol("]")) {
                // The first value is the condition's own term, counted above.
                if !options.is_empty() {
                    self.count_term()?;
                }
                options.push(self.operand()?);
                if !self.take(&Token::Symbol(",")) {
                    self.expect("]")?;
                    break;
                }
            }
            return Ok(Node::In(left, options));
        }
        self.count_term()?;
        let comparisons = [
            ("=", Comparison::Equal),
            ("!=", Comparison::NotEqual),
            ("<>", Comparison::NotEqual),
            ("<=", Comparison::LessOrEqual),
            (">=", Comparison::GreaterOrEqual),
            ("<", Comparison::Less),
            (">", Comparison::Greater),
        ];
        for (symbol, comparison) in comparisons {
            if self.take(&Token::Symbol(symbol)) {
                return Ok(Node::Compare(left, comparison, self.operand()?));
            }
        }
        Ok(Node::Truthy(left))
    }

    fn operand(&mut self) -> Result<Operand, String> {
        let token = self.tokens.get(self.position).cloned();
        self.position += 1;
        match token {
            Some(Token::Text(text)) => Ok(Operand::Literal(Value::Text(text))),
            Some(Token::Number(number)) => Ok(Operand::Literal(Value::Number(number))),
            Some(Token::Word(word)) if word.eq_ignore_ascii_case("true") => Ok(Operand::Literal(Value::Boolean(true))),
            Some(Token::Word(word)) if word.eq_ignore_ascii_case("false") => {
                Ok(Operand::Literal(Value::Boolean(false)))
            }
            Some(Token::Word(word)) => {
                let schema = self.schema;
                if let Some((column, key)) = word.split_once('.')
                    && schema.maps.contains(&column)
                {
                    Ok(Operand::Entry(column.to_owned(), key.to_owned()))
                } else if schema.columns.contains(&word.as_str()) && !schema.maps.contains(&word.as_str()) {
                    Ok(Operand::Field(word))
                } else {
                    Err(format!("{INVALID_IDENTIFIER}{word}"))
                }
            }
            _ => {
                self.position -= 1;
                Err(format!("expected a field or a literal, found {}", self.describe()))
            }
        }
    }

    fn stage(&mut self) -> Result<Stage, String> {
        let Some(Token::Word(name)) = self.tokens.get(self.position).cloned() else {
            return Err(format!("expected a stage, found {}", self.describe()));
        };
        self.position += 1;
        self.expect("(")?;
        let stage = match name.to_ascii_lowercase().as_str() {
            "count" => Stage::Count,
            "limit" => match self.tokens.get(self.position) {
                #[allow(
                    clippy::cast_possible_truncation,
                    clippy::cast_sign_loss,
                    reason = "checked to be a whole, non-negative number"
                )]
                Some(Token::Number(number)) if *number >= 0.0 && number.fract() == 0.0 => {
                    self.position += 1;
                    Stage::Limit(*number as u64)
                }
                _ => return Err(format!("limit takes a whole number, found {}", self.describe())),
            },
            "select" => {
                let mut columns = Vec::new();
                while let Some(Token::Word(column)) = self.tokens.get(self.position).cloned() {
                    if !self.schema.columns.contains(&column.as_str()) {
                        return Err(format!("{INVALID_IDENTIFIER}{column}"));
                    }
                    columns.push(column);
                    self.position += 1;
                    if !self.take(&Token::Symbol(",")) {
                        break;
                    }
                }
                if columns.is_empty() {
                    return Err("select takes at least one field".to_owned());
                }
                Stage::Select(columns)
            }
            _ => return Err(format!("unknown stage {name:?}")),
        };
        self.expect(")")?;
        Ok(stage)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use crate::proto::grpc::event::Event;
    use crate::proto::grpc::meta_data_value::Data;
    use crate::proto::grpc::{MetaDataValue, SerializedObject};

    use super::{DELIVERED_EVENT, Delivered, EVENTS, Expression, MAX_FILTER_DEPTH, Query, Stage};
    use crate::limits::Limits;

    fn order_event() -> Event {
        Event {
            message_identifier: "m-1".to_owned(),
            aggregate_identifier: "order-7".to_owned(),
            aggregate_sequence_number: 3,
            aggregate_type: "Order".to_owned(),
            timestamp: 1_000,
            payload: Some(SerializedObject {
                r#type: "OrderPaid".to_owned(),
                revision: "2".to_owned(),
                data: br#"{"amount":42}"#.to_vec(),
            }),
            meta_data: HashMap::from([
                (
                    "tenant".to_owned(),
                    MetaDataValue {
                        data: Some(Data::TextValue("acme".to_owned())),
                    },
                ),
                (
                    "retries".to_owned(),
                    MetaDataValue {
                        data: Some(Data::NumberValue(2)),
                    },
                ),
            ]),
            snapshot: false,
        }
    }

    fn passes(filter: &str) -> bool {
        Expression::parse(filter, DELIVERED_EVENT, &Limits::default())
            .unwrap_or_else(|error| panic!("{filter:?} parses: {error}"))
            .matches(&Delivered {
                token: 12,
                event: &order_event(),
            })
    }

    #[test]
    fn an_empty_filter_selects_everything() {
        assert!(passes(""));
        assert!(passes("   "));
    }

    #[test]
    fn comparisons_use_numbers_for_numbers_and_text_for_text() {
        assert!(passes(r#"aggregateType = "Order""#));
        assert!(passes("aggregateType = 'Order'"));
        assert!(!passes(r#"aggregateType != "Order""#));
        assert!(passes("aggregateSequenceNumber >= 3"));
        assert!(passes("aggregateSequenceNumber < 10"));
        assert!(!passes("aggregateSequenceNumber > 3"));
        assert!(passes("token = 12"));
        assert!(passes("timestamp <= 1000"));
        assert!(passes("payloadRevision = 2"));
        assert!(passes(r#"payloadData contains "amount""#));
        assert!(!passes(r#"payloadData contains "refund""#));
        assert!(passes(r#"payloadType in ["OrderPlaced", "OrderPaid"]"#));
        assert!(!passes(r#"payloadType in ["OrderPlaced"]"#));
    }

    #[test]
    fn metadata_is_addressed_by_key() {
        assert!(passes(r#"metaData.tenant = "acme""#));
        assert!(passes("metaData.retries > 1"));
        assert!(!passes(r#"metaData.missing = "x""#));
        assert!(passes(r#"metaData.missing != "x""#));
    }

    #[test]
    fn conditions_combine_with_and_or_not_and_parentheses() {
        assert!(passes(r#"aggregateType = "Order" and token > 5"#));
        assert!(!passes(r#"aggregateType = "Order" and token > 50"#));
        assert!(passes(r#"aggregateType = "Other" or token > 5"#));
        assert!(passes(r#"not aggregateType = "Other""#));
        assert!(!passes(r#"aggregateType = "Other" and (token > 5 or token < 50)"#));
        assert!(passes(r#"aggregateType = "Other" and token > 50 or token = 12"#));
    }

    #[test]
    fn stages_follow_the_filter() {
        let query = Query::parse(
            r#"aggregateType = "Order" | select(token, payloadType) | limit(5)"#,
            DELIVERED_EVENT,
            &Limits::default(),
        )
        .unwrap();
        assert_eq!(
            query.stages,
            [
                Stage::Select(vec!["token".to_owned(), "payloadType".to_owned()]),
                Stage::Limit(5)
            ]
        );
        assert_eq!(query.columns(), ["token", "payloadType"]);
        assert_eq!(query.limit(), Some(5));
        assert!(!query.counts());

        assert_eq!(
            Query::parse("count()", EVENTS, &Limits::default()).unwrap().stages,
            [Stage::Count]
        );
        assert_eq!(
            Query::parse("select(token) | limit(1)", EVENTS, &Limits::default())
                .unwrap()
                .limit(),
            Some(1)
        );
        let counting = Query::parse("| count()", DELIVERED_EVENT, &Limits::default()).unwrap();
        assert!(counting.counts());
        assert_eq!(counting.columns(), ["count"]);
        assert_eq!(Query::parse("", EVENTS, &Limits::default()).unwrap().columns().len(), 8);
    }

    #[test]
    fn malformed_expressions_are_rejected_with_a_reason() {
        for (text, reason) in [
            ("nonsense = 1", "unknown field: nonsense"),
            (r#"aggregateType = "open"#, "not closed"),
            ("token >", "expected a field or a literal"),
            ("(token > 1", "expected \")\""),
            ("token > 1 | explode()", "unknown stage"),
            ("token > 1 | limit(x)", "limit takes a whole number"),
            ("token > 1 token", "unexpected"),
            ("token # 1", "unexpected character"),
        ] {
            let error = Query::parse(text, DELIVERED_EVENT, &Limits::default()).expect_err(text);
            assert!(error.contains(reason), "{text:?} gave {error:?}");
        }
        assert!(
            Expression::parse("token > 1 | limit(2)", DELIVERED_EVENT, &Limits::default()).is_err(),
            "a stream filter takes no stages"
        );
    }

    #[test]
    fn a_filter_at_the_highest_depth_fits_the_stack_of_a_worker_thread() {
        let brackets = format!(
            "{}token = 12{}",
            "(".repeat(MAX_FILTER_DEPTH),
            ")".repeat(MAX_FILTER_DEPTH)
        );
        let nots = format!("{}token = 12", "not ".repeat(MAX_FILTER_DEPTH));
        // Each level a chain of its own, so that matching goes down through every kind of node.
        let half = MAX_FILTER_DEPTH / 2;
        let chains = format!(
            "{}token = 12{}",
            "token = 12 and not (token = 1 or ".repeat(half),
            ")".repeat(half)
        );
        let held = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || (passes_stored(&brackets), passes_stored(&nots), passes_stored(&chains)))
            .unwrap()
            .join();
        assert_eq!(held.expect("the stack holds them"), (true, true, true));
    }

    fn passes_stored(filter: &str) -> bool {
        Expression::stored(filter, DELIVERED_EVENT)
            .unwrap()
            .matches(&Delivered {
                token: 12,
                event: &order_event(),
            })
    }

    #[test]
    fn a_stored_filter_is_read_whatever_the_limits_but_never_deeper_than_the_highest() {
        let long = vec!["token = 12"; 10_000].join(" or ");
        assert!(passes_stored(&long));
        let error = Query::parse(&long, DELIVERED_EVENT, &Limits::default()).unwrap_err();
        assert!(error.contains("bytes"), "{error}");
        let deeper = "not ".repeat(MAX_FILTER_DEPTH + 1) + "token = 12";
        let error = Expression::stored(&deeper, DELIVERED_EVENT).unwrap_err();
        assert!(error.contains("inside each other"), "{error}");
    }

    #[test]
    fn what_a_filter_closed_again_does_not_count_as_depth() {
        let limits = Limits {
            filter_depth: 1,
            filter_terms: 3,
            ..Limits::default()
        };
        let parsed = |text| Expression::parse(text, DELIVERED_EVENT, &limits);
        parsed("(token > 1) and (token > 2) or not token > 3").unwrap();
        parsed("((token > 1))").unwrap_err();
        parsed("token in [1, 2, 3]").unwrap();
        parsed("token in [1, 2, 3] or token = 4").unwrap_err();
        parsed("token in [] or token in [] or token in []").unwrap();
        parsed("token in [] or token in [] or token in [] or token in []").unwrap_err();
        parsed("metaData.a contains \"x\" and metaData.b and token > 1 and token < 9").unwrap_err();
    }
}
