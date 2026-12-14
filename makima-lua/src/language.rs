use tree_sitter::Language as TsLanguage;

/// The tree-sitter grammars bundled with makima, by the names a plugin may
/// ask for. Adding one means one entry here and its crate in Cargo.toml.
const LANGUAGES: &[LanguageEntry] = &[
    LanguageEntry {
        names: &["rust"],
        grammar: || tree_sitter_rust::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["python"],
        grammar: || tree_sitter_python::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["typescript"],
        grammar: || tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
    },
    LanguageEntry {
        names: &["tsx"],
        grammar: || tree_sitter_typescript::LANGUAGE_TSX.into(),
    },
    LanguageEntry {
        names: &["javascript"],
        grammar: || tree_sitter_javascript::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["gleam"],
        grammar: || tree_sitter_gleam::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["go"],
        grammar: || tree_sitter_go::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["html"],
        grammar: || tree_sitter_html::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["java"],
        grammar: || tree_sitter_java::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["c"],
        grammar: || tree_sitter_c::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["cpp"],
        grammar: || tree_sitter_cpp::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["c_sharp"],
        grammar: || tree_sitter_c_sharp::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["ruby"],
        grammar: || tree_sitter_ruby::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["php"],
        grammar: || tree_sitter_php::LANGUAGE_PHP.into(),
    },
    LanguageEntry {
        names: &["swift"],
        grammar: || tree_sitter_swift::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["kotlin"],
        grammar: || tree_sitter_kotlin_ng::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["scala"],
        grammar: || tree_sitter_scala::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["bash"],
        grammar: || tree_sitter_bash::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["lua"],
        grammar: || tree_sitter_lua::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["elixir"],
        grammar: || tree_sitter_elixir::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["markdown"],
        grammar: || tree_sitter_md::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["starlark"],
        grammar: || tree_sitter_starlark::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["v"],
        grammar: || tree_sitter_vlang::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["zig"],
        grammar: || tree_sitter_zig::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["nix"],
        grammar: || tree_sitter_nix::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["dart"],
        grammar: || tree_sitter_dart::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["sql"],
        grammar: || tree_sitter_sequel::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["toml"],
        grammar: || tree_sitter_toml_ng::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["yaml"],
        grammar: || tree_sitter_yaml::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["containerfile", "dockerfile"],
        grammar: || tree_sitter_containerfile::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["css"],
        grammar: || tree_sitter_css::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["hcl"],
        grammar: || tree_sitter_hcl::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["json"],
        grammar: || tree_sitter_json::LANGUAGE.into(),
    },
    LanguageEntry {
        names: &["make"],
        grammar: || tree_sitter_make::LANGUAGE.into(),
    },
];

#[derive(Debug)]
struct LanguageEntry {
    names: &'static [&'static str],
    grammar: fn() -> TsLanguage,
}

#[derive(Debug, Clone, Copy)]
pub struct Language(&'static LanguageEntry);

impl Language {
    pub fn from_name(name: &str) -> Option<Self> {
        LANGUAGES
            .iter()
            .find(|entry| entry.names.contains(&name))
            .map(Self)
    }

    pub fn ts_language(&self) -> TsLanguage {
        (self.0.grammar)()
    }
}
