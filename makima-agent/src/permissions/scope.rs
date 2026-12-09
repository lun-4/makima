//! How a permission scope is matched against a rule, and how an "allow
//! always" answer widens the scope it remembers.

use std::borrow::Cow;
use std::collections::HashSet;
use std::path::{Path, PathBuf};

use makima_config::{PermissionRule, ToolKey};

use crate::paths::resolve_path;
use crate::tools::{BASH_TOOL_NAME, is_file_write_tool};

/// Words that open a block the bash plugin keeps as one scope. Their first
/// token names no program, so wildcarding it would cover every command the
/// block can hold. See [`generalize_bash_segment`].
const SHELL_KEYWORDS: [&str; 15] = [
    "if", "then", "elif", "else", "fi", "for", "while", "until", "do", "done", "case", "esac",
    "select", "function", "time",
];

pub(super) fn rule_matches_scope(
    rule: &PermissionRule,
    scope: &str,
    folded_scope: Option<&str>,
) -> bool {
    let Some(pattern) = &rule.scope else {
        return true;
    };
    if let Some(folded) = folded_scope
        && !pattern.ends_with("/**")
    {
        return scope_matches(&fold_command_head(pattern), folded);
    }
    scope_matches(pattern, scope)
}

pub(super) fn fold_command_head(command: &str) -> Cow<'_, str> {
    let head_end = command
        .find(|c: char| c.is_ascii_whitespace())
        .unwrap_or(command.len());
    if command[..head_end].bytes().any(|b| b.is_ascii_uppercase()) {
        let mut folded = command.to_owned();
        folded[..head_end].make_ascii_lowercase();
        Cow::Owned(folded)
    } else {
        Cow::Borrowed(command)
    }
}

/// Absolutize first, then resolve symlinks in the leading components that
/// exist and append the rest as written. The order matters: a relative rule
/// like `dist/**` has to match before the dir exists, and
/// `incremental_canonicalize` leaves a relative path relative when the leading
/// component is missing.
pub(super) fn normalize_scope_prefix(path: &str) -> PathBuf {
    let abs = std::path::absolute(path).unwrap_or_else(|_| PathBuf::from(path));
    makima_storage::paths::incremental_canonicalize(&abs)
        .unwrap_or_else(|| makima_storage::paths::normalize_path(&abs))
}

/// A pattern with nothing left once its trailing glob is taken off covers
/// every scope: `*` and `**`, but also `/*` and `/**`, which reduce to a
/// prefix every absolute path starts with. [`scope_matches`] short-circuits on
/// these and a plugin allow is refused for them, off the same answer.
///
/// A `/**` prefix is normalized before the answer, the way the matcher reads
/// it, not compared as text. `//**`, `/./**` and `/tmp/../**` all name the
/// root once normalized, and going by their spelling would let a plugin
/// smuggle in the everything rule this refuses.
pub fn is_universal_scope(pattern: &str) -> bool {
    match pattern.strip_suffix("/**") {
        Some(prefix) => is_root(&normalize_scope_prefix(prefix)),
        None => {
            let stem = pattern.trim_end_matches('*');
            stem.len() < pattern.len() && matches!(stem, "" | "/")
        }
    }
}

pub(super) fn is_root(path: &Path) -> bool {
    path.parent().is_none()
}

/// Glob matcher for permission scopes. The boundary suffixes (`/**`, `" *"`)
/// must be tried before the bare `*`, otherwise a plain prefix would swallow
/// them. `" *"` is the bash form `<command> *`: it has to match the bare
/// command too (`pwd *` covers `pwd` and `pwd -L`, but not `pwdx`).
///
/// For the `/**` path pattern, `Path::starts_with` is used to compare
/// components rather than characters, which handles both `/` and `\`
/// transparently on all platforms.
pub fn scope_matches(pattern: &str, value: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix("/**") {
        let norm_prefix = normalize_scope_prefix(prefix);
        // A root prefix covers every scope, bash commands included. Those are
        // not paths, so a plain prefix test would miss them.
        if is_root(&norm_prefix) {
            return true;
        }
        let norm_value = normalize_scope_prefix(value);
        return norm_value == norm_prefix || norm_value.starts_with(&norm_prefix);
    }
    if is_universal_scope(pattern) {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix(" *") {
        return value == prefix || value.starts_with(&format!("{prefix} "));
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return value.starts_with(prefix);
    }
    pattern == value
}

/// Lexical normalization for scope paths. Resolves `..` and `.` without
/// hitting the filesystem and without producing `\\?\` prefixes on Windows.
/// Use this for display, logging, and scope matching.
///
/// For symlink-aware security checks, use [`physical_boundary_check`].
pub fn normalize_scope_path(path: &str, cwd: &Path) -> String {
    let resolved = resolve_path(path, cwd).unwrap_or_else(|_| path.to_string());
    makima_storage::paths::normalize_path(Path::new(&resolved))
        .to_string_lossy()
        .into_owned()
}

/// Check whether `child` is physically inside `parent`, following symlinks.
///
/// Uses incremental left-to-right canonicalization: each component is
/// resolved through the filesystem (including symlinks) *before* any
/// subsequent `..` component can act on it. This prevents symlink-based
/// boundary escapes where a symlink followed by `..` resolves to a
/// location outside the parent.
///
/// Returns `true` only when the resolved filesystem location of `child`
/// is under `parent`. Returns `None` if the parent itself cannot be resolved.
pub fn physical_boundary_check(parent: &Path, child: &Path) -> Option<bool> {
    let parent_canon = makima_storage::paths::incremental_canonicalize(parent)?;
    let child_canon = makima_storage::paths::incremental_canonicalize(child)
        .unwrap_or_else(|| child.to_path_buf());
    Some(child_canon.starts_with(&parent_canon))
}

/// A `<cmd> *` rule is only safe when `<cmd>` names one program. The bash
/// plugin keeps block forms whole on purpose, so `for f in *.rs; do wc -l $f;
/// done` arrives as one scope and its first token is `for`; wildcarding that
/// hands out every loop the model can write. Same for a bodiless `> log`,
/// whose first token is the redirect. Those scopes stay literal: remembering
/// one exact command is worth little, but it is never a blank cheque.
pub(super) fn generalize_bash_segment(segment: &str) -> String {
    let first_token = segment.split_whitespace().next().unwrap_or(segment);
    let is_command_word = !first_token.is_empty()
        && first_token
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_.:/@+-".contains(c))
        && !SHELL_KEYWORDS.contains(&first_token);
    if is_command_word {
        format!("{first_token} *")
    } else {
        segment.to_string()
    }
}

pub fn generalized_scopes(tool: &ToolKey, scopes: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    scopes
        .iter()
        .map(|s| generalize_scope(tool, s))
        .filter(|g| seen.insert(g.clone()))
        .collect()
}

pub(super) fn generalize_scope(tool: &ToolKey, scope: &str) -> String {
    match tool {
        ToolKey::Native(name) if name.as_ref() == BASH_TOOL_NAME => generalize_bash_segment(scope),
        ToolKey::Native(name) if is_file_write_tool(name) => {
            let p = Path::new(scope);
            match p.parent() {
                Some(parent) if !parent.as_os_str().is_empty() => {
                    format!("{}/**", parent.display())
                }
                _ => "**".to_string(),
            }
        }
        // MCP tool calls have a scope equal to the JSON-stringified input.
        // "Allow always" should whitelist the tool regardless of its arguments,
        // so generalize the scope to `*`. The rule's `tool` field still gates
        // which MCP tool it applies to, keeping distinct tools distinct.
        ToolKey::McpTool { .. } | ToolKey::McpServer { .. } => "*".to_string(),
        _ => scope.to_string(),
    }
}
