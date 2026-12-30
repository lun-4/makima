//! `@project:` and `@node:` in a message. They choose where it goes, and the model never sees them.

const PROJECT: &str = "@project:";
const NODE: &str = "@node:";
const QUOTE: char = '"';

/// A message without its mentions. Of two for the same thing the last counts.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Mentions {
    pub text: String,
    /// As written: an id or a name.
    pub project: Option<String>,
    pub node: Option<String>,
}

/// Takes the mentions out of `text`. One starts a word, and its value is one word or in quotes, as
/// in `@project:"my app"`.
#[must_use]
pub fn take(text: &str) -> Mentions {
    let mut taken = Mentions::default();
    let mut rest = text;
    while !rest.is_empty() {
        let starts_word = taken.text.is_empty() || taken.text.ends_with(char::is_whitespace);
        let found = starts_word.then(|| mention(rest)).flatten();
        if let Some((prefix, value, after)) = found {
            let place = if prefix == PROJECT {
                &mut taken.project
            } else {
                &mut taken.node
            };
            *place = Some(value.to_owned());
            // One of the two blanks around it goes too.
            rest = match after.strip_prefix([' ', '\t']) {
                Some(after) => after,
                None => {
                    if after.is_empty() {
                        taken.text.truncate(taken.text.trim_end().len());
                    }
                    after
                }
            };
            continue;
        }
        let mut letters = rest.chars();
        taken.text.extend(letters.next());
        rest = letters.as_str();
    }
    taken
}

/// The mention at the start of `text`: its prefix, its value and what follows.
fn mention(text: &str) -> Option<(&'static str, &str, &str)> {
    let prefix = [PROJECT, NODE]
        .into_iter()
        .find(|prefix| text.starts_with(prefix))?;
    let rest = &text[prefix.len()..];
    let (value, after) = match rest.strip_prefix(QUOTE) {
        Some(quoted) => quoted.split_once(QUOTE)?,
        None => rest.split_at(rest.find(char::is_whitespace).unwrap_or(rest.len())),
    };
    (!value.is_empty()).then_some((prefix, value, after))
}

/// A mention that [`take`] understands.
#[must_use]
pub fn project(name: &str) -> String {
    write(PROJECT, name)
}

/// As [`project`], for a machine.
#[must_use]
pub fn node(name: &str) -> String {
    write(NODE, name)
}

fn write(prefix: &str, name: &str) -> String {
    if name.contains(char::is_whitespace) {
        format!("{prefix}{QUOTE}{name}{QUOTE}")
    } else {
        format!("{prefix}{name}")
    }
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case("fix it", "fix it", None, None ; "none")]
    #[test_case("@project:app fix it", "fix it", Some("app"), None ; "first")]
    #[test_case("fix @node:desk it", "fix it", None, Some("desk") ; "in_the_middle")]
    #[test_case("fix it @project:app", "fix it", Some("app"), None ; "last")]
    #[test_case("@project:app @node:desk", "", Some("app"), Some("desk") ; "nothing_else")]
    #[test_case("@project:a @project:b x", "x", Some("b"), None ; "twice")]
    #[test_case("@project:\"my app\" x", "x", Some("my app"), None ; "quoted")]
    #[test_case("mail me@node:desk", "mail me@node:desk", None, None ; "inside_a_word")]
    #[test_case("what is @project: for", "what is @project: for", None, None ; "without_a_value")]
    #[test_case("say @project:\"open", "say @project:\"open", None, None ; "open_quote")]
    #[test_case("one\n@node:desk\ntwo", "one\n\ntwo", None, Some("desk") ; "a_line_of_its_own")]
    #[test_case("  indented @node:é ü", "  indented ü", None, Some("é") ; "blanks_and_accents_stay")]
    fn mentions_are_taken_out(text: &str, rest: &str, of: Option<&str>, on: Option<&str>) {
        let taken = take(text);
        assert_eq!(taken.text, rest);
        assert_eq!((taken.project.as_deref(), taken.node.as_deref()), (of, on));
    }

    #[test_case("app" ; "a_word")]
    #[test_case("my app" ; "two_words")]
    fn what_is_written_is_understood(name: &str) {
        assert_eq!(take(&project(name)).project.as_deref(), Some(name));
        assert_eq!(take(&node(name)).node.as_deref(), Some(name));
    }
}
