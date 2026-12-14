use std::iter;

const FRAGMENTS: &[&str] = &[
    "- ",
    "* ",
    "1. ",
    "-",
    "> ",
    ">",
    "  ",
    "    ",
    "\t",
    "\n",
    "\n",
    "\n\n",
    "\r\n",
    "\r",
    "```",
    "~~~",
    "`",
    "``",
    "|",
    "\\|",
    "\n|a|\n|-|\n|",
    "|---|---|\n",
    "---",
    "--",
    "===",
    "***",
    "**",
    "*",
    "_",
    "__",
    "~",
    "~~",
    "# ",
    "<br>",
    "<b>",
    "</b>",
    "<",
    "<!--",
    "[",
    "]",
    "](u)",
    "](https://u)",
    "https://u/_u_",
    "<https://u>",
    "[x]: ",
    "[x]: /u\n",
    "![",
    "[ ] ",
    "[x] ",
    "\\",
    "&amp;",
    "é",
    "：",
    "\u{a0}",
    "\0",
    " ",
];

/// Random mixes of markup and numbered words, the words all different.
pub(crate) fn random_documents() -> impl Iterator<Item = (String, Vec<String>)> {
    let mut rng = fastrand::Rng::with_seed(0xC0FFEE);
    iter::repeat_with(move || {
        let mut text = String::new();
        let mut words = Vec::new();
        for _ in 0..rng.usize(1..25) {
            if rng.u8(..3) == 0 {
                let word = format!("w{}w", words.len());
                text.push_str(&word);
                words.push(word);
            } else {
                text.push_str(rng.choice(FRAGMENTS).unwrap());
            }
        }
        (text, words)
    })
    .take(2_000)
}
