//! What of ukai comes from its sources: the reference of its contracts, and what its web client takes
//! from the Rust side.

mod contracts;
mod samples;
mod web;

use std::process::ExitCode;

use makima_docgen::Page;

macro_rules! web {
    ($file:literal) => {
        concat!("ukai-web/app/src/generated/", $file)
    };
}

const PAGES: [Page; 7] = [
    ("site/docs/content/ukai-contracts/_index.md", || {
        Ok(contracts::generate())
    }),
    (web!("makima.ts"), web::worker_protocol),
    (web!("ukai.ts"), web::ukai_protocol),
    (web!("records.ts"), web::records),
    (web!("look.ts"), web::look),
    (web!("core.ts"), web::core),
    (web!("core.samples.ts"), web::core_samples),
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
    fn committed_files_match_sources() {
        let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        let checked = makima_docgen::check(&workspace, &PAGES);
        assert_eq!(checked.expect("generated files check"), ExitCode::SUCCESS);
    }
}
