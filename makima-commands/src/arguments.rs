use std::{
    fmt,
    path::{Path, PathBuf},
    sync::Arc,
};

use thiserror::Error;

use makima_domain::{ModelOption, ModelSelectionError};

use crate::dispatch::CommandError;
use crate::spec::{ModelQuery, parse_model_selection, parse_model_selections};

const MODEL_OPTION_FREE_VALUE: &str = "value";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaticArgumentKind {
    String,
    Integer,
    Model,
    Enum(&'static [&'static str]),
    File,
    Directory,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StaticPositionalArgument {
    pub name: &'static str,
    pub kind: StaticArgumentKind,
    pub optional: bool,
    pub variadic: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaticCommandArguments {
    Positional(&'static [StaticPositionalArgument]),
    Raw {
        required: bool,
        name: Option<&'static str>,
    },
}

impl StaticPositionalArgument {
    pub const fn optional(name: &'static str, kind: StaticArgumentKind) -> Self {
        Self {
            name,
            kind,
            optional: true,
            variadic: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArgumentKind {
    String,
    Integer,
    Enum(Arc<[Arc<str>]>),
    EnumWithDefault {
        choices: Arc<[Arc<str>]>,
        default: Arc<str>,
    },
    File,
    Directory,
    Model,
}

impl From<StaticArgumentKind> for ArgumentKind {
    fn from(kind: StaticArgumentKind) -> Self {
        match kind {
            StaticArgumentKind::String => Self::String,
            StaticArgumentKind::Integer => Self::Integer,
            StaticArgumentKind::Model => Self::Model,
            StaticArgumentKind::Enum(choices) => {
                Self::Enum(choices.iter().copied().map(Arc::from).collect())
            }
            StaticArgumentKind::File => Self::File,
            StaticArgumentKind::Directory => Self::Directory,
        }
    }
}

impl From<StaticPositionalArgument> for PositionalArgument {
    fn from(argument: StaticPositionalArgument) -> Self {
        Self {
            name: Arc::from(argument.name),
            kind: argument.kind.into(),
            optional: argument.optional,
            variadic: argument.variadic,
            completion: CompletionPolicy::Default,
        }
    }
}

impl ArgumentKind {
    pub fn enum_with_default(
        choices: impl Into<Arc<[Arc<str>]>>,
        default: impl Into<Arc<str>>,
    ) -> Self {
        Self::EnumWithDefault {
            choices: choices.into(),
            default: default.into(),
        }
    }

    pub fn enum_choices(&self) -> Option<&[Arc<str>]> {
        match self {
            Self::Enum(choices) | Self::EnumWithDefault { choices, .. } => Some(choices),
            _ => None,
        }
    }

    pub fn default_value(&self) -> Option<&str> {
        match self {
            Self::EnumWithDefault { default, .. } => Some(default),
            _ => None,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Integer => "integer",
            Self::Enum(_) | Self::EnumWithDefault { .. } => "enum",
            Self::File => "file",
            Self::Directory => "directory",
            Self::Model => "model",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompletionPolicy {
    #[default]
    Default,
    Disabled,
    Replace,
    Extend,
}

impl CompletionPolicy {
    pub fn compose<T>(self, defaults: Vec<T>, provider: Vec<T>) -> Vec<T>
    where
        T: Eq + std::hash::Hash + Clone,
    {
        match self {
            Self::Disabled => Vec::new(),
            Self::Replace => provider,
            Self::Default => {
                if provider.is_empty() {
                    defaults
                } else {
                    provider
                }
            }
            Self::Extend => {
                let provider_values: std::collections::HashSet<_> =
                    provider.iter().cloned().collect();
                defaults
                    .into_iter()
                    .filter(|item| !provider_values.contains(item))
                    .chain(provider)
                    .collect()
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionalArgument {
    pub name: Arc<str>,
    pub kind: ArgumentKind,
    pub optional: bool,
    pub variadic: bool,
    pub completion: CompletionPolicy,
}

impl PositionalArgument {
    pub fn required(name: impl Into<Arc<str>>, kind: ArgumentKind) -> Self {
        Self {
            name: name.into(),
            kind,
            optional: false,
            variadic: false,
            completion: CompletionPolicy::Default,
        }
    }

    pub fn optional(name: impl Into<Arc<str>>, kind: ArgumentKind) -> Self {
        Self {
            name: name.into(),
            kind,
            optional: true,
            variadic: false,
            completion: CompletionPolicy::Default,
        }
    }

    pub fn with_completion(mut self, completion: CompletionPolicy) -> Self {
        self.completion = completion;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandArguments {
    Positional(Arc<[PositionalArgument]>),
    /// Unparsed text; `name` describes it in usage hints.
    Raw {
        required: bool,
        name: Option<Arc<str>>,
    },
}

impl CommandArguments {
    pub fn raw(required: bool) -> Self {
        Self::Raw {
            required,
            name: None,
        }
    }

    pub fn named_raw(required: bool, name: impl Into<Arc<str>>) -> Self {
        Self::Raw {
            required,
            name: Some(name.into()),
        }
    }

    pub fn positional(&self) -> Option<&[PositionalArgument]> {
        match self {
            Self::Positional(arguments) => Some(arguments),
            Self::Raw { .. } => None,
        }
    }

    pub fn parse_invocation(
        &self,
        input: &str,
    ) -> Result<Option<ParsedArguments>, ArgumentParseError> {
        match self {
            Self::Positional(schema) => parse_positional(input, Arc::clone(schema)).map(Some),
            Self::Raw { required, .. } => {
                if *required && input.trim().is_empty() {
                    return Err(ArgumentParseError::MissingRaw);
                }
                Ok(None)
            }
        }
    }

    pub fn usage_hint(&self) -> Option<Arc<str>> {
        let mut hint = String::new();
        match self {
            Self::Raw { required, name } => push_usage(&mut hint, name.as_deref()?, !required),
            Self::Positional(arguments) => push_arguments(&mut hint, arguments, 0),
        }
        (!hint.is_empty()).then(|| Arc::from(hint))
    }

    /// The usage hint for what `input` has not reached yet: the arguments
    /// after the last one begun, preceded by the options a model argument
    /// still lacks.
    pub fn pending_hint(&self, input: &str) -> Option<Arc<str>> {
        let schema = match self {
            Self::Raw { .. } => return self.usage_hint().filter(|_| input.trim().is_empty()),
            Self::Positional(schema) => schema,
        };
        let tokens = lex_tolerant(input).ok()?;
        let groups = group_tokens(schema, input, &tokens);
        let last = match groups.last() {
            Some((Some(index), tokens)) => Some((*index, *tokens)),
            Some((None, _)) => return None,
            None => None,
        };
        if open_model_brace(schema, input, input.len()).is_some() {
            return None;
        }
        let mut hint = String::new();
        if let Some((index, tokens)) = last
            && lists_model_options(schema, index)
            && let Ok(selections) = parse_model_selections(
                &input[tokens[0].range.start..tokens[tokens.len() - 1].range.end],
            )
            && let Some(selection) = selections.last()
        {
            ModelOption::ALL
                .into_iter()
                .filter(|option| option.get(&selection.settings).is_none())
                .for_each(|option| push_model_option(&mut hint, option));
        }
        let next = last.map_or(0, |(index, _)| index + 1);
        if last.is_none_or(|(index, _)| !schema[index].variadic) {
            push_arguments(&mut hint, schema, next);
        }
        (!hint.is_empty()).then(|| Arc::from(hint))
    }
}

fn push_usage(hint: &mut String, name: &str, optional: bool) {
    let (open, close) = if optional { ('[', ']') } else { ('<', '>') };
    hint.push(open);
    hint.push_str(name);
    hint.push(close);
}

/// Trailing options read as positional slots unless nothing follows them, so
/// only a single model argument in last place lists its options.
fn lists_model_options(schema: &[PositionalArgument], index: usize) -> bool {
    let argument = &schema[index];
    argument.kind == ArgumentKind::Model && !argument.variadic && index + 1 == schema.len()
}

fn push_arguments(hint: &mut String, schema: &[PositionalArgument], from: usize) {
    for (index, argument) in schema.iter().enumerate().skip(from) {
        push_separator(hint);
        push_usage(hint, &argument.name, argument.optional);
        if argument.variadic {
            hint.push_str("...");
        } else if lists_model_options(schema, index) {
            ModelOption::ALL
                .into_iter()
                .for_each(|option| push_model_option(hint, option));
        }
    }
}

fn push_model_option(hint: &mut String, option: ModelOption) {
    let value = if option.accepts_free_input() {
        MODEL_OPTION_FREE_VALUE.to_owned()
    } else {
        option.presets().join("|")
    };
    push_separator(hint);
    push_usage(hint, &format!("{}={value}", option.key()), true);
}

fn push_separator(hint: &mut String) {
    if !hint.is_empty() {
        hint.push(' ');
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedToken {
    pub value: Arc<str>,
    pub range: std::ops::Range<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArgumentValue {
    String(Arc<str>),
    Model(ModelQuery),
    Integer(i64),
    Enum(Arc<str>),
    File(PathBuf),
    Directory(PathBuf),
}

impl ArgumentValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(value) | Self::Enum(value) => Some(value),
            Self::File(value) | Self::Directory(value) => value.to_str(),
            Self::Integer(_) | Self::Model(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedArgument {
    pub name: Arc<str>,
    pub values: Arc<[ArgumentValue]>,
    pub variadic: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedArguments {
    tokens: Arc<[ParsedToken]>,
    arguments: Arc<[ParsedArgument]>,
}

impl ParsedArguments {
    pub fn tokens(&self) -> &[ParsedToken] {
        &self.tokens
    }

    pub fn arguments(&self) -> &[ParsedArgument] {
        &self.arguments
    }

    pub fn get(&self, name: &str) -> Option<&ArgumentValue> {
        self.arguments
            .iter()
            .find(|argument| argument.name.as_ref() == name)?
            .values
            .first()
    }

    pub fn variadic(&self, name: &str) -> Option<&[ArgumentValue]> {
        self.arguments
            .iter()
            .find(|argument| argument.name.as_ref() == name)
            .map(|argument| argument.values.as_ref())
    }

    pub(crate) fn new(tokens: Vec<ParsedToken>, arguments: Vec<ParsedArgument>) -> Self {
        Self {
            tokens: tokens.into(),
            arguments: arguments.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LexError {
    pub message: Arc<str>,
    pub span: std::ops::Range<usize>,
}

impl fmt::Display for LexError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} at bytes {}..{}",
            self.message, self.span.start, self.span.end
        )
    }
}

impl std::error::Error for LexError {}

pub fn lex_strict(input: &str) -> Result<Vec<ParsedToken>, LexError> {
    lex(input, false)
}

pub fn lex_tolerant(input: &str) -> Result<Vec<ParsedToken>, LexError> {
    lex(input, true)
}

fn lex(input: &str, tolerant: bool) -> Result<Vec<ParsedToken>, LexError> {
    let mut tokens = Vec::new();
    let mut index = 0;
    while index < input.len() {
        while index < input.len() {
            let character = input[index..].chars().next().unwrap();
            if !character.is_whitespace() {
                break;
            }
            index += character.len_utf8();
        }
        if index == input.len() {
            break;
        }
        let start = index;
        let mut value = String::new();
        let mut quote = None;
        while index < input.len() {
            let character = input[index..].chars().next().unwrap();
            match quote {
                Some('"') => {
                    if character == '"' {
                        quote = None;
                        index += 1;
                        continue;
                    }
                    if character == '\\' {
                        let slash = index;
                        index += 1;
                        if index == input.len() {
                            value.push('\\');
                            if !tolerant {
                                return Err(LexError {
                                    message: Arc::from("unterminated double quote"),
                                    span: slash..index,
                                });
                            }
                            break;
                        }
                        let escaped = input[index..].chars().next().unwrap();
                        if matches!(escaped, '"' | '\\') {
                            value.push(escaped);
                            index += escaped.len_utf8();
                        } else {
                            value.push('\\');
                            value.push(escaped);
                            index += escaped.len_utf8();
                        }
                    } else {
                        value.push(character);
                        index += character.len_utf8();
                    }
                }
                Some('\'') => {
                    if character == '\'' {
                        quote = None;
                        index += 1;
                        continue;
                    }
                    value.push(character);
                    index += character.len_utf8();
                }
                None => {
                    if character.is_whitespace() {
                        break;
                    }
                    if matches!(character, '\'' | '"') {
                        quote = Some(character);
                        index += 1;
                        continue;
                    }
                    value.push(character);
                    index += character.len_utf8();
                }
                _ => unreachable!(),
            }
        }
        if quote.is_some() && !tolerant {
            return Err(LexError {
                message: Arc::from("unterminated quote"),
                span: start..index,
            });
        }
        if value.as_bytes().contains(&0) {
            return Err(LexError {
                message: Arc::from("NUL is not allowed in arguments"),
                span: start..index,
            });
        }
        tokens.push(ParsedToken {
            value: Arc::from(value),
            range: start..index,
        });
    }
    Ok(tokens)
}

pub const MAX_EXACT_INTEGER: i64 = 9_007_199_254_740_991;

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum ArgumentParseError {
    #[error("argument {index} ({name}) expected {expected} at bytes {span:?}: {message}")]
    Invalid {
        index: usize,
        name: Arc<str>,
        expected: Arc<str>,
        message: Arc<str>,
        span: std::ops::Range<usize>,
    },
    #[error("expected {expected} arguments, got {actual}")]
    Count {
        expected: CountExpectation,
        actual: usize,
    },
    #[error("raw arguments are required")]
    MissingRaw,
    #[error("{0}")]
    Lex(#[from] LexError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CountExpectation {
    pub min: usize,
    pub max: Option<usize>,
}

impl fmt::Display for CountExpectation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.max {
            Some(max) if max == self.min => write!(formatter, "{}", self.min),
            Some(max) => write!(formatter, "{}..={max}", self.min),
            None => write!(formatter, "{} or more", self.min),
        }
    }
}

/// Walks tokens in order and names the schema argument each one belongs to.
/// A model argument takes its first token, then the option tokens and open
/// brace groups that follow it; as the last argument it takes every token left.
#[derive(Default)]
struct ArgumentCursor {
    next: usize,
    current: Option<usize>,
    open_brace: bool,
}

impl ArgumentCursor {
    fn advance(&mut self, schema: &[PositionalArgument], raw: &str) -> Option<usize> {
        let continues = self
            .current
            .and_then(|index| schema.get(index).map(|argument| (index, argument)))
            .is_some_and(|(index, argument)| {
                argument.variadic
                    || (argument.kind == ArgumentKind::Model
                        && (self.open_brace || index + 1 == schema.len() || is_model_option(raw)))
            });
        if !continues {
            self.current = (self.next < schema.len()).then_some(self.next);
            self.next += 1;
            self.open_brace = false;
        }
        let index = self.current?;
        if schema[index].kind == ArgumentKind::Model && !raw.starts_with(['\'', '"', '\\']) {
            if let Some(open) = raw.rfind('{') {
                self.open_brace = !raw[open..].contains('}');
            } else if raw.contains('}') {
                self.open_brace = false;
            }
        }
        Some(index)
    }
}

fn is_model_option(raw: &str) -> bool {
    raw.split_once('=')
        .is_some_and(|(key, _)| ModelOption::from_key(key).is_some())
}

/// The schema argument that owns the token at `token_index` of `input`; an
/// index past the last token stands for a new token at the end.
pub fn argument_for_token<'a>(
    schema: &'a [PositionalArgument],
    input: &str,
    token_index: usize,
) -> Option<(usize, &'a PositionalArgument)> {
    let tokens = lex_tolerant(input).unwrap_or_default();
    let mut cursor = ArgumentCursor::default();
    let mut index = None;
    for position in 0..=token_index {
        let raw = tokens
            .get(position)
            .map_or("", |token| &input[token.range.clone()]);
        index = cursor.advance(schema, raw);
    }
    index.map(|index| (index, &schema[index]))
}

/// The open `{` of the model selection being written at `position`: the brace
/// must sit in a token of a model argument, outside quotes, and not be closed
/// before `position`.
pub fn open_model_brace(
    schema: &[PositionalArgument],
    arguments: &str,
    position: usize,
) -> Option<usize> {
    let prefix = arguments.get(..position)?;
    let tokens = lex_tolerant(prefix).ok()?;
    let (index, tokens) = group_tokens(schema, prefix, &tokens).pop()?;
    if schema[index?].kind != ArgumentKind::Model {
        return None;
    }
    let token = tokens
        .iter()
        .rev()
        .find(|token| prefix[token.range.clone()].contains(['{', '}']))?;
    let raw = &prefix[token.range.clone()];
    if raw.starts_with(['\'', '"', '\\']) {
        return None;
    }
    let open = raw.rfind('{')?;
    (!raw[open..].contains('}')).then_some(token.range.start + open)
}

/// Groups tokens by the schema argument that owns them; `None` collects the
/// tokens past the schema.
fn group_tokens<'t>(
    schema: &[PositionalArgument],
    input: &str,
    tokens: &'t [ParsedToken],
) -> Vec<(Option<usize>, &'t [ParsedToken])> {
    let mut cursor = ArgumentCursor::default();
    let mut groups: Vec<(Option<usize>, std::ops::Range<usize>)> = Vec::new();
    for (position, token) in tokens.iter().enumerate() {
        let index = cursor.advance(schema, &input[token.range.clone()]);
        match groups.last_mut() {
            Some((last, range)) if *last == index => range.end = position + 1,
            _ => groups.push((index, position..position + 1)),
        }
    }
    groups
        .into_iter()
        .map(|(index, range)| (index, &tokens[range]))
        .collect()
}

fn parse_group(
    index: usize,
    argument: &PositionalArgument,
    input: &str,
    tokens: &[ParsedToken],
) -> Result<Vec<ArgumentValue>, ArgumentParseError> {
    if argument.kind != ArgumentKind::Model {
        return tokens
            .iter()
            .map(|token| parse_value(index, argument, token))
            .collect();
    }
    let span = tokens[0].range.start..tokens[tokens.len() - 1].range.end;
    let invalid = |message: Arc<str>| ArgumentParseError::Invalid {
        index,
        name: Arc::clone(&argument.name),
        expected: Arc::from(argument.kind.type_name()),
        message,
        span: span.clone(),
    };
    let selections = parse_model_selections(&input[span.clone()]).map_err(|error| {
        invalid(match error {
            CommandError::Producer(message) => message,
            error => Arc::from(error.to_string()),
        })
    })?;
    if !argument.variadic && selections.len() > 1 {
        return Err(invalid(Arc::from(
            ModelSelectionError::MultipleModels.to_string(),
        )));
    }
    Ok(selections.into_iter().map(ArgumentValue::Model).collect())
}

pub fn parse_completion_prefix_arguments(
    input: &str,
    schema: &[PositionalArgument],
    argument_index: usize,
    argument_range: Option<&std::ops::Range<usize>>,
) -> Arc<[ParsedArgument]> {
    let Ok(tokens) = lex_tolerant(input) else {
        return Arc::from([]);
    };
    let preceding_count = argument_range.map_or_else(
        || {
            let active_is_last = !input.ends_with(char::is_whitespace) && !tokens.is_empty();
            let spans_tokens = schema
                .get(argument_index)
                .is_some_and(|argument| argument.variadic || argument.kind == ArgumentKind::Model);
            if spans_tokens {
                tokens.len().saturating_sub(usize::from(active_is_last))
            } else {
                argument_index.min(tokens.len())
            }
        },
        |range| tokens.partition_point(|token| token.range.end <= range.start),
    );
    group_tokens(schema, input, &tokens[..preceding_count])
        .into_iter()
        .map_while(|(index, tokens)| Some((index?, tokens)))
        .filter_map(|(index, tokens)| {
            let argument = &schema[index];
            let values = match parse_group(index, argument, input, tokens) {
                Ok(values) => values,
                Err(_) => tokens
                    .iter()
                    .filter_map(|token| parse_value(index, argument, token).ok())
                    .collect(),
            };
            (!values.is_empty()).then(|| ParsedArgument {
                name: Arc::clone(&argument.name),
                values: values.into(),
                variadic: argument.variadic,
            })
        })
        .collect()
}

pub fn parse_positional(
    input: &str,
    schema: Arc<[PositionalArgument]>,
) -> Result<ParsedArguments, ArgumentParseError> {
    let tokens = lex_strict(input)?;
    let groups = group_tokens(&schema, input, &tokens);
    let count_error = || ArgumentParseError::Count {
        expected: positional_count_expectation(&schema),
        actual: groups
            .iter()
            .map(|(owner, tokens)| match owner {
                Some(index) if schema[*index].kind == ArgumentKind::Model => 1,
                _ => tokens.len(),
            })
            .sum(),
    };
    let mut arguments = Vec::with_capacity(schema.len());
    let mut groups_iter = groups.iter().peekable();
    for (index, argument) in schema.iter().enumerate() {
        let values = match groups_iter.next_if(|(owner, _)| *owner == Some(index)) {
            Some((_, tokens)) => parse_group(index, argument, input, tokens)?,
            None if !argument.optional => return Err(count_error()),
            None => argument
                .kind
                .default_value()
                .map(|value| vec![ArgumentValue::Enum(Arc::from(value))])
                .unwrap_or_default(),
        };
        arguments.push(ParsedArgument {
            name: Arc::clone(&argument.name),
            values: values.into(),
            variadic: argument.variadic,
        });
    }
    if groups_iter.next().is_some() {
        return Err(count_error());
    }
    Ok(ParsedArguments::new(tokens, arguments))
}

fn positional_count_expectation(schema: &[PositionalArgument]) -> CountExpectation {
    let mut min = 0;
    let mut max = Some(0usize);
    for argument in schema {
        if !argument.optional {
            min += 1;
        }
        max = if argument.variadic {
            None
        } else {
            max.map(|value| value + 1)
        };
    }
    CountExpectation { min, max }
}

fn parse_value(
    index: usize,
    argument: &PositionalArgument,
    token: &ParsedToken,
) -> Result<ArgumentValue, ArgumentParseError> {
    let value = token.value.as_ref();
    let result = match &argument.kind {
        ArgumentKind::String => Ok(ArgumentValue::String(Arc::clone(&token.value))),
        ArgumentKind::Model => parse_model_selection(&token.value)
            .map(ArgumentValue::Model)
            .map_err(|error| Arc::from(error.to_string())),
        ArgumentKind::Integer => value
            .parse::<i64>()
            .ok()
            .filter(|number| (-MAX_EXACT_INTEGER..=MAX_EXACT_INTEGER).contains(number))
            .map(ArgumentValue::Integer)
            .ok_or_else(|| {
                Arc::from("must be a signed decimal in the exact portable integer range")
            }),
        ArgumentKind::Enum(choices) => choices
            .iter()
            .any(|choice| choice.as_ref() == value)
            .then(|| ArgumentValue::Enum(Arc::clone(&token.value)))
            .ok_or_else(|| Arc::from("is not a valid choice")),
        ArgumentKind::EnumWithDefault { choices, .. } => choices
            .iter()
            .any(|choice| choice.as_ref() == value)
            .then(|| ArgumentValue::Enum(Arc::clone(&token.value)))
            .ok_or_else(|| Arc::from("is not a valid choice")),
        ArgumentKind::File => path_value(value, false),
        ArgumentKind::Directory => path_value(value, true),
    };
    result.map_err(|message| ArgumentParseError::Invalid {
        index,
        name: Arc::clone(&argument.name),
        expected: Arc::from(argument.kind.type_name()),
        message,
        span: token.range.clone(),
    })
}

fn path_value(value: &str, directory: bool) -> Result<ArgumentValue, Arc<str>> {
    if value.is_empty() || value.as_bytes().contains(&0) {
        return Err(Arc::from("must be a nonempty NUL-free path spelling"));
    }
    let path = PathBuf::from(value);
    Ok(if directory {
        ArgumentValue::Directory(path)
    } else {
        ArgumentValue::File(path)
    })
}

#[derive(Debug, Clone, Error, PartialEq, Eq)]
pub enum PathResolutionError {
    #[error("path spelling is empty or contains NUL")]
    InvalidSpelling,
    #[error("home directory is unavailable for '~' path")]
    HomeUnavailable,
    #[error("unsupported home-directory spelling: {0}")]
    UnsupportedHomeUser(Arc<str>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuoteStyle {
    None,
    Single,
    Double,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionEdit {
    pub range: std::ops::Range<usize>,
    pub text: Arc<str>,
    pub cursor: usize,
}

pub fn encode_completion_value(
    value: &str,
    range: std::ops::Range<usize>,
    quote_style: QuoteStyle,
) -> CompletionEdit {
    let needs_quotes =
        value.is_empty() || value.chars().any(char::is_whitespace) || value.contains(['\'', '"']);
    let style = if quote_style != QuoteStyle::None
        && !value.contains(match quote_style {
            QuoteStyle::Single => '\'',
            QuoteStyle::Double => '"',
            QuoteStyle::None => '\0',
        }) {
        quote_style
    } else if needs_quotes {
        QuoteStyle::Double
    } else {
        QuoteStyle::None
    };
    let text = match style {
        QuoteStyle::None => value.to_owned(),
        QuoteStyle::Single => format!("'{value}'"),
        QuoteStyle::Double => {
            format!("\"{}\"", value.replace('\\', "\\\\").replace('"', "\\\""))
        }
    };
    let cursor = range.start + text.len();
    CompletionEdit {
        range,
        text: Arc::from(text),
        cursor,
    }
}

pub fn resolve_path(
    cwd: &Path,
    home: Option<&Path>,
    spelling: &str,
) -> Result<PathBuf, PathResolutionError> {
    if spelling.is_empty() || spelling.as_bytes().contains(&0) {
        return Err(PathResolutionError::InvalidSpelling);
    }
    if spelling == "~" || spelling.starts_with("~/") || spelling.starts_with("~\\") {
        let home = home.ok_or(PathResolutionError::HomeUnavailable)?;
        return Ok(if spelling == "~" {
            home.to_path_buf()
        } else {
            home.join(spelling[1..].trim_start_matches(['/', '\\']))
        });
    }
    if spelling.starts_with('~') {
        return Err(PathResolutionError::UnsupportedHomeUser(Arc::from(
            spelling,
        )));
    }
    let path = Path::new(spelling);
    Ok(if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::ModelName;
    use makima_domain::{Effort, ModelId, ModelSettingsPatch, ThinkingConfig};
    use test_case::test_case;

    #[test]
    fn lexer_decodes_quotes_and_fragments() {
        let tokens = lex_strict(r#"one "two three"'four'"#).unwrap();
        assert_eq!(tokens[0].value.as_ref(), "one");
    }

    #[test]
    fn lexer_preserves_unrecognized_double_quote_escapes() {
        for (input, expected) in [
            (r#""a\nb""#, r"a\nb"),
            (r#""my\ dir""#, r"my\ dir"),
            (r#""文\字""#, r"文\字"),
            (r#""a\"b""#, "a\"b"),
            (r#""a\\b""#, r"a\b"),
        ] {
            let strict = lex_strict(input).unwrap();
            let tolerant = lex_tolerant(input).unwrap();

            assert_eq!(strict, tolerant);
            assert_eq!(strict[0].value.as_ref(), expected);
        }
    }

    #[test]
    fn integer_range_is_checked() {
        let schema: Arc<[PositionalArgument]> =
            Arc::from([PositionalArgument::required("n", ArgumentKind::Integer)]);
        assert!(parse_positional("9007199254740991", schema.clone()).is_ok());
        assert!(parse_positional("9007199254740992", schema).is_err());
    }

    #[test]
    fn raw_invocation_checks_trimmed_presence() {
        let required = CommandArguments::raw(true);
        assert!(matches!(
            required.parse_invocation(" \t\n"),
            Err(ArgumentParseError::MissingRaw)
        ));
        assert_eq!(required.parse_invocation("  hello  ").unwrap(), None);

        let optional = CommandArguments::raw(false);
        assert_eq!(optional.parse_invocation(" \t\n").unwrap(), None);
    }

    #[test]
    fn quoted_input_parses_multiple_arguments() {
        let schema: Arc<[PositionalArgument]> = Arc::from([
            PositionalArgument::required("message", ArgumentKind::String),
            PositionalArgument::required("suffix", ArgumentKind::String),
        ]);

        let parsed = parse_positional(r#""hello world" tail"#, schema).unwrap();

        assert_eq!(parsed.tokens().len(), 2);
        assert_eq!(
            parsed.get("message"),
            Some(&ArgumentValue::String(Arc::from("hello world")))
        );
        assert_eq!(
            parsed.get("suffix"),
            Some(&ArgumentValue::String(Arc::from("tail")))
        );
    }

    #[test]
    fn typed_values_parse_enum_integer_and_paths() {
        let schema: Arc<[PositionalArgument]> = Arc::from([
            PositionalArgument::required(
                "mode",
                ArgumentKind::Enum(Arc::from([Arc::from("fast"), Arc::from("safe")])),
            ),
            PositionalArgument::required("count", ArgumentKind::Integer),
            PositionalArgument::required("file", ArgumentKind::File),
            PositionalArgument::required("directory", ArgumentKind::Directory),
        ]);

        let parsed = parse_positional("fast 42 src/main.rs target", schema).unwrap();

        assert_eq!(
            parsed.get("mode"),
            Some(&ArgumentValue::Enum(Arc::from("fast")))
        );
        assert_eq!(parsed.get("count"), Some(&ArgumentValue::Integer(42)));
        assert_eq!(
            parsed.get("file"),
            Some(&ArgumentValue::File(PathBuf::from("src/main.rs")))
        );
        assert_eq!(
            parsed.get("directory"),
            Some(&ArgumentValue::Directory(PathBuf::from("target")))
        );
    }

    type Selection<'a> = (&'a str, Option<Effort>, Option<bool>);

    fn models(entries: &[Selection]) -> Vec<(Option<ModelName>, ModelSettingsPatch)> {
        entries
            .iter()
            .map(|(model, effort, fast)| {
                let (provider, id) = model.split_once('/').unwrap();
                (
                    Some(ModelName::Id(ModelId::new(provider, id))),
                    ModelSettingsPatch {
                        thinking: effort.map(ThinkingConfig::Effort),
                        fast: *fast,
                    },
                )
            })
            .collect()
    }

    fn model_values(values: &[ArgumentValue]) -> Vec<(Option<ModelName>, ModelSettingsPatch)> {
        values
            .iter()
            .map(|value| match value {
                ArgumentValue::Model(query) => (query.model.clone(), query.settings),
                _ => panic!("model argument must parse as model values"),
            })
            .collect()
    }

    #[test_case("a/x", &[("a/x", None, None)] ; "bare")]
    #[test_case("a/x thinking=high", &[("a/x", Some(Effort::High), None)] ; "trailing_option")]
    #[test_case("a/x{thinking=high} b/y", &[("a/x", Some(Effort::High), None), ("b/y", None, None)] ; "braces")]
    #[test_case("a/x b/y thinking=high c/z", &[("a/x", None, None), ("b/y", Some(Effort::High), None), ("c/z", None, None)] ; "option_attaches_to_previous")]
    #[test_case("a/x{fast=false, thinking=high}", &[("a/x", Some(Effort::High), Some(false))] ; "spaced_braces")]
    fn variadic_model_argument_groups_selections(input: &str, expected: &[Selection]) {
        let mut model = PositionalArgument::optional("model", ArgumentKind::Model);
        model.variadic = true;
        let parsed = parse_positional(input, Arc::from([model])).unwrap();
        assert_eq!(
            model_values(parsed.variadic("model").unwrap()),
            models(expected)
        );
    }

    #[test_case("a/x thinking=high rest", true ; "option_then_string")]
    #[test_case("a/x rest", true ; "string_after_model")]
    #[test_case("a/x b/y rest", false ; "second_model_is_extra")]
    fn single_model_argument_hands_off_after_its_options(input: &str, ok: bool) {
        let schema: Arc<[PositionalArgument]> = Arc::from([
            PositionalArgument::required("model", ArgumentKind::Model),
            PositionalArgument::required("rest", ArgumentKind::String),
        ]);
        let parsed = parse_positional(input, schema);
        assert_eq!(parsed.is_ok(), ok, "{parsed:?}");
        if let Ok(parsed) = parsed {
            assert_eq!(
                parsed.get("rest"),
                Some(&ArgumentValue::String(Arc::from("rest")))
            );
        }
    }

    #[test_case("a/x b/y" ; "two_models")]
    #[test_case("/no-provider" ; "malformed_model")]
    fn last_single_model_argument_rejects(input: &str) {
        let schema: Arc<[PositionalArgument]> =
            Arc::from([PositionalArgument::optional("model", ArgumentKind::Model)]);
        assert!(parse_positional(input, schema).is_err());
    }

    #[test]
    fn resolve_path_normalizes_home_separators() {
        let cwd = Path::new("/cwd");
        let home = Path::new("/home/tester");

        assert_eq!(resolve_path(cwd, Some(home), "~").unwrap(), home);
        assert_eq!(
            resolve_path(cwd, Some(home), "~//projects").unwrap(),
            home.join("projects")
        );
        assert_eq!(
            resolve_path(cwd, Some(home), r"~\projects").unwrap(),
            home.join("projects")
        );
    }

    #[test]
    fn encoded_completion_values_roundtrip_through_lexer() {
        for value in ["plain", "two words", r#"a\\b\"c"#] {
            let edit = encode_completion_value(value, 3..3, QuoteStyle::None);
            let tokens = lex_strict(&edit.text).unwrap();

            assert_eq!(tokens.len(), 1);
            assert_eq!(tokens[0].value.as_ref(), value);
            assert_eq!(edit.cursor, 3 + edit.text.len());
        }
    }

    #[test]
    fn variadic_completion_prefix_uses_active_range() {
        let mut schema = vec![PositionalArgument::required("items", ArgumentKind::String)];
        schema[0].variadic = true;

        for (input, active_range, expected) in [
            ("one two three", 0..3, Vec::<&str>::new()),
            ("one two three", 4..7, vec!["one"]),
            ("one two three ", 0..3, Vec::new()),
            ("one two three ", 4..7, vec!["one"]),
        ] {
            let parsed = parse_completion_prefix_arguments(input, &schema, 0, Some(&active_range));
            let values = parsed
                .first()
                .map(|argument| {
                    argument
                        .values
                        .iter()
                        .map(|value| match value {
                            ArgumentValue::String(value) => value.as_ref(),
                            _ => unreachable!(),
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();

            assert_eq!(values, expected);
        }
    }

    #[test]
    fn variadic_completion_prefix_includes_earlier_variadic_values() {
        let mut schema: Vec<PositionalArgument> = vec![
            PositionalArgument::required(
                "mode",
                ArgumentKind::Enum(Arc::from([Arc::from("fast"), Arc::from("safe")])),
            ),
            PositionalArgument::required("paths", ArgumentKind::Directory)
                .with_completion(CompletionPolicy::Default),
        ];
        schema[1].variadic = true;

        let parsed = parse_completion_prefix_arguments("fast one ", &schema, 1, None);
        assert_eq!(parsed.len(), 2);
        assert_eq!(
            parsed[0].name.as_ref(),
            "mode",
            "fixed slot must be exposed as a value"
        );
        assert_eq!(
            parsed[1].name.as_ref(),
            "paths",
            "the second path value must be exposed, not dropped"
        );
        assert_eq!(parsed[1].values.len(), 1);
        assert!(
            matches!(parsed[1].values[0], ArgumentValue::Directory(ref path) if path.as_os_str() == "one")
        );
    }
}
