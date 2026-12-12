use makima_lua::docs_render;

use crate::BUNDLE;

const FRONTMATTER: &str = r#"+++
title = "Plugins"
weight = 23
[extra]
group = "Guides"
+++

"#;

pub fn generate() -> String {
    format!("{FRONTMATTER}{}", docs_render::guide_page(BUNDLE))
}
