use std::process::ExitCode;

mod gen_commands;
mod gen_config;
mod gen_folder_trust;
mod gen_keybindings;
mod gen_lua_api;
mod gen_plugins;
mod gen_providers;
mod gen_tools;
mod lua_util;

use makima_docgen::Page;
use makima_lua::Bundle;

static BUNDLE: Bundle = Bundle::new(&makima_plugins::PLUGINS);

macro_rules! page {
    ($section:literal) => {
        concat!("site/docs/content/", $section, "/_index.md")
    };
}

const PAGES: [Page; 8] = [
    (page!("tools"), || Ok(gen_tools::generate())),
    (page!("plugins"), || Ok(gen_plugins::generate())),
    (page!("providers"), || Ok(gen_providers::generate())),
    (page!("configuration"), || Ok(gen_config::generate())),
    (page!("lua-api"), || Ok(gen_lua_api::generate())),
    (page!("keybindings"), || Ok(gen_keybindings::generate())),
    (page!("commands"), gen_commands::generate),
    (page!("folder-trust"), || Ok(gen_folder_trust::generate())),
];

fn main() -> ExitCode {
    makima_docgen::run(&PAGES)
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::process::ExitCode;

    use super::PAGES;

    #[test]
    fn committed_docs_match_sources() {
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let checked = makima_docgen::check(&workspace, &PAGES);
        assert_eq!(checked.expect("generated docs check"), ExitCode::SUCCESS);
    }
}
