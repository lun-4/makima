//! Writes `luau/contracts/`. A test fails when that was forgotten.

use std::{fs, io, path::Path};

use ukai_plugins::contracts::all;

fn main() -> io::Result<()> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("luau/contracts");
    fs::create_dir_all(&dir)?;
    for contract in all() {
        fs::write(
            dir.join(format!("{}.luau", contract.name)),
            contract.render(),
        )?;
    }
    Ok(())
}
