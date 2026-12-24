//! Slash commands, and candidates for commands, their arguments and files.
//!
//! A text that begins with `/` goes to the worker as a command, known or not, and never to the
//! model. An error about a name that is not in the list is a refusal, and the text is back in the
//! field. Any other error is of a command that ran, and only a notice. The worker takes the first
//! slash off a text that begins with `//`, and prompts with the rest.
