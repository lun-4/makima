/// How the message starts that tells the model about a `!` {command}. Whoever ran it knows that
/// already, and finds the message by this.
pub fn shell_message_start(command: &str) -> String {
    format!("I ran: $ {command}\n")
}
