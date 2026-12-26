use std::fs;
use std::path::Path;

/// Everything that a thread holds was written by somebody else.
#[test]
fn the_page_never_makes_html() {
    check(&Path::new(env!("CARGO_MANIFEST_DIR")).join("app/src"));
}

fn check(folder: &Path) {
    for entry in fs::read_dir(folder).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            check(&path);
            continue;
        }
        let text = fs::read_to_string(&path).unwrap();
        for way in [
            "innerHTML",
            "outerHTML",
            "insertAdjacentHTML",
            "dangerouslySet",
            "document.write",
            "eval(",
        ] {
            assert!(!text.contains(way), "{} has {way}", path.display());
        }
    }
}
