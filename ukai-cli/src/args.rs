//! The command line of ukai.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use makima_cli::DEFAULT_LISTEN;
use makima_cli::storage_setup::{StorageServer, parse_advertise, parse_storage_server};

pub const DEFAULT_WEB: &str = "127.0.0.1:7745";

/// The threads of all your machines, in one place (experimental). Without a command, opens the TUI
#[derive(Parser)]
#[command(name = "ukai", version)]
pub struct Cli {
    /// Where the TUI finds its settings, as in makima
    #[arg(long, value_name = "auto|off|ws://...", value_parser = parse_storage_server)]
    pub storage_server: Option<StorageServer>,
    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Args)]
pub struct DaemonArgs {
    /// Address the session store listens on
    #[arg(long, default_value = DEFAULT_LISTEN)]
    pub listen: SocketAddr,
    /// The ws:// url clients connect to, when it differs from the listen address (required to listen on 0.0.0.0 or ::)
    #[arg(long, value_name = "WS_URL", value_parser = parse_advertise)]
    pub advertise: Option<String>,
    /// Reach other machines through your own iroh relay, or `off` for direct connections only
    #[arg(long, value_name = "URL|off")]
    pub relay: Option<String>,
    /// Do not publish this machine's address or look others up by id
    #[arg(long)]
    pub no_discovery: bool,
    /// Do not look for your other machines on the local network, or answer them there
    #[arg(long)]
    pub no_local_discovery: bool,
    /// Where browsers of this machine find the web client, on 127.0.0.1, or `off`
    #[arg(long, value_name = "ADDR|off", default_value = DEFAULT_WEB, value_parser = parse_web)]
    pub web: WebAddress,
    /// Where phones find the web client: the https:// address of the files that `makima ukai web --export` wrote
    #[arg(long, value_name = "URL", value_parser = parse_phone_page)]
    pub phone_page: Option<String>,
    /// Where copies of projects land on this machine (default: `projects` in ukai's data directory)
    #[arg(long, value_name = "DIR")]
    pub projects_dir: Option<PathBuf>,
    /// Skip the `init.lua` files of makima, which say how much is logged
    #[arg(long)]
    pub no_plugins: bool,
    /// Read them without native code
    #[arg(long)]
    pub no_jit: bool,
}

#[derive(Subcommand)]
pub enum Command {
    /// Run this machine's ukai daemon
    Daemon(DaemonArgs),
    /// Join the machines of whoever printed the ticket
    Enroll {
        #[arg(
            required_unless_present = "print_ticket",
            conflicts_with = "print_ticket"
        )]
        ticket: Option<String>,
        /// Print a ticket for another machine; it works once, for 10 minutes
        #[arg(long)]
        print_ticket: bool,
    },
    /// Shut a machine out for good, for example a stolen one
    Revoke {
        /// Node ID, as `makima ukai nodes` prints it
        node: String,
        /// Keep a machine that the revoked one had introduced
        #[arg(long, value_name = "NODE")]
        keep: Vec<String>,
        /// Undo a revocation that the revoked machine had made
        #[arg(long, value_name = "NODE")]
        decline: Vec<String>,
        /// Skip the confirmation prompt
        #[arg(short = 'y', long)]
        yes: bool,
    },
    /// Manage the projects your machines share
    Project {
        #[command(subcommand)]
        action: ProjectAction,
    },
    /// List your machines
    Nodes,
    /// Print an address that opens the web client in a browser of this machine; it works once
    Web {
        /// End every browser session of this machine instead, or only the one of LOGIN
        #[arg(long, value_name = "LOGIN", num_args = 0..=1)]
        log_out: Option<Option<String>>,
        /// List the browsers of this machine that are logged in, with their LOGIN
        #[arg(long, conflicts_with_all = ["log_out", "export"])]
        logins: bool,
        /// Write the web client's files to a folder, to put on a web server for your phone
        #[arg(long, value_name = "DIR", conflicts_with = "log_out")]
        export: Option<PathBuf>,
    },
    /// Show a QR code and a command that add a phone or a machine; they work once, for 10 minutes
    #[command(alias = "phone")]
    Invite,
    /// Start and use threads on any of your machines
    Thread {
        #[command(subcommand)]
        action: ThreadAction,
    },
    /// List the models that a machine's providers offer
    Models {
        /// The machine, this one by default
        #[arg(long, value_name = "NODE")]
        on: Option<String>,
        /// Ask the providers again instead of using a list that is up to an hour old
        #[arg(long)]
        refresh: bool,
    },
    /// List the entries of the daemon's composition, with what is wrong with them
    Plugins,
    /// Run a command of a plugin, or list them all
    #[command(name = "command")]
    Run {
        name: Option<String>,
        /// Passed on as they are, with a space between them
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        arguments: Vec<String>,
    },
    /// Check ukai.luau and your plugins without running them; needs no daemon
    Check,
    /// Let go of an entry that could not clean up. It stays off until its source or ukai.luau changes,
    /// and no other spawner stands in for one of yours
    ForceRelease {
        /// As `makima ukai plugins` shows it, for example group/child
        entry: String,
    },
    /// Read ukai.luau and your plugins again
    ReloadPlugins {
        /// Go on, and reload whenever a file changes
        #[arg(long)]
        watch: bool,
        /// Go on without a ukai.luau that is gone. Workers then start without a sandbox of yours,
        /// and copies without your transfer policy
        #[arg(long, conflicts_with = "watch")]
        use_defaults: bool,
    },
}

#[derive(Subcommand)]
pub enum ThreadAction {
    /// List the threads of all your machines
    List,
    /// Start a thread. `@project:<NAME>` and `@node:<NAME>` in the message choose where
    Start {
        message: String,
        /// Its id; without one the thread gets an empty folder of its own
        #[arg(long, value_name = "ID")]
        project: Option<String>,
        /// The machine, the project's primary by default
        #[arg(long, value_name = "NODE")]
        on: Option<String>,
        /// As in provider/model
        #[arg(long)]
        model: Option<String>,
        /// Copy the project from this machine when its primary is offline
        #[arg(long, value_name = "NODE")]
        from: Option<String>,
        /// Do not ask before a big copy
        #[arg(long)]
        yes: bool,
    },
    /// Send a message to a thread
    Send { thread: String, message: String },
    /// Print what was said in a thread, also when its folder is gone
    Show { thread: String },
    /// End the worker of a thread; the next message starts another one
    Stop { thread: String },
    /// Delete a thread and everything said in it
    Delete { thread: String },
}

#[derive(Subcommand)]
pub enum ProjectAction {
    /// Make a folder of this machine a project
    Add {
        /// Defaults to the current directory
        path: Option<PathBuf>,
        /// Defaults to the folder's name
        #[arg(long)]
        name: Option<String>,
    },
    /// List projects with their primary and copies
    List,
    /// Forget a project; its folders stay
    Remove {
        /// Project ID
        project: String,
    },
    /// Point a project at its primary folder after you moved it
    Relocate {
        /// Project ID
        project: String,
        path: PathBuf,
    },
    /// Copy a project to another machine, straight from its primary
    Copy {
        /// Project ID
        project: String,
        /// Node ID of the machine that gets the copy
        #[arg(long, value_name = "NODE")]
        to: String,
        /// Copy from this machine's copy instead, for example while the primary is offline
        #[arg(long, value_name = "NODE")]
        from: Option<String>,
        /// Copy more than 1 GiB without asking
        #[arg(short = 'y', long)]
        yes: bool,
    },
    /// Make a copy the primary; the old primary becomes a copy, and both folders stay
    MakePrimary {
        /// Project ID
        project: String,
        /// Node ID of the machine that has the copy
        #[arg(long, value_name = "NODE")]
        on: String,
    },
    /// Remove a copy; its folder is deleted if ukai made it
    RemoveCopy {
        /// Project ID
        project: String,
        /// Node ID of the machine that has the copy
        #[arg(long, value_name = "NODE")]
        on: String,
    },
}

/// `None` serves no web client.
#[derive(Clone, Copy, Debug)]
pub struct WebAddress(pub Option<SocketAddr>);

fn parse_web(value: &str) -> Result<WebAddress, String> {
    if value == "off" {
        return Ok(WebAddress(None));
    }
    let address: SocketAddr = value
        .parse()
        .map_err(|_| format!("expected an address like {DEFAULT_WEB} or off, got '{value}'"))?;
    if address.ip() != Ipv4Addr::LOCALHOST {
        return Err("the web client is served on 127.0.0.1 only".to_owned());
    }
    Ok(WebAddress(Some(address)))
}

const LOCAL_HOSTS: [&str; 2] = ["127.0.0.1", "localhost"];

/// A browser gives a page the keys and the network that this needs on https alone, and on the
/// machine itself.
fn parse_phone_page(value: &str) -> Result<String, String> {
    let is_safe = match value.split_once("://") {
        Some(("https", rest)) => !rest.is_empty(),
        Some(("http", rest)) => {
            let authority = rest.split('/').next().unwrap_or_default();
            let (host, port) = authority.split_once(':').unwrap_or((authority, "80"));
            LOCAL_HOSTS.contains(&host) && port.parse::<u16>().is_ok()
        }
        _ => false,
    };
    if is_safe && !value.contains(['#', '?']) {
        return Ok(value.to_owned());
    }
    Err(format!(
        "expected an https:// address without ? and #, got '{value}'"
    ))
}

#[cfg(test)]
mod tests {
    use test_case::test_case;

    use super::*;

    #[test_case("https://phone.example/ukai/", true)]
    #[test_case("http://127.0.0.1:8080/ukai", true)]
    #[test_case("http://localhost", true)]
    #[test_case("http://127.0.0.1.evil.example/", false)]
    #[test_case("http://localhost.evil.example", false)]
    #[test_case("http://localhost:80@evil.example/", false)]
    #[test_case("http://phone.example/", false)]
    #[test_case("https://phone.example/?a", false)]
    #[test_case("https://", false)]
    fn the_phone_page_is_on_https_or_on_this_machine(page: &str, accepted: bool) {
        assert_eq!(parse_phone_page(page).is_ok(), accepted);
    }

    #[test_case("invite")]
    #[test_case("phone")]
    fn a_device_is_invited_by_either_name(name: &str) {
        let cli = Cli::parse_from(["ukai", name]);
        assert!(matches!(cli.command, Some(Command::Invite)));
    }
}
