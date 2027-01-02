use std::convert::Infallible;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use makima_agent::agent::PromptSlotSource;
use makima_agent::command::CustomCommand;
use makima_agent::mcp::McpHandle;
use makima_agent::permissions::PluginRuleStore;
use makima_agent::session::coordinator::SessionOptionCatalog;
use makima_agent::stop::StopRequest;
use makima_agent::tools::ToolRegistry;
use makima_agent::{AgentConfig, PermissionsConfig};
use makima_commands::CommandRegistry;
use makima_config::{ProjectConfig, SessionDefaults};
use makima_domain::ModelPolicy;
use makima_domain::Timeouts;
use makima_lua::{EventHandle, SessionsElsewhere};
use makima_providers::ProviderRegistry;
use makima_providers::model::Model;
use tracing::{debug, warn};

use crate::cli::Cli;

/// How long the client has to read what was sent, once a stop request came.
const WRITER_LIMIT: Duration = Duration::from_secs(3);

/// What print and SDK mode run with, as the startup bootstrap resolved it.
pub struct HeadlessParams {
    pub cli: Cli,
    pub cwd: PathBuf,
    pub model: Model,
    pub explicit_model: bool,
    pub config: AgentConfig,
    pub permissions_config: PermissionsConfig,
    pub timeouts: Timeouts,
    pub prompt_slots: PromptSlotSource,
    pub defaults: SessionDefaults,
    pub model_policy: Arc<ModelPolicy>,
    pub providers: Arc<ProviderRegistry>,
    pub plugin_rules: Arc<PluginRuleStore>,
    pub project_config: ProjectConfig,
    pub commands: Vec<CustomCommand>,
    pub command_registry: CommandRegistry,
    /// Plugin-registered session options, so a tool's options resolve here the
    /// same way they do in the TUI.
    pub session_options: SessionOptionCatalog,
    pub lua_handle: EventHandle,
    /// May have a session that cannot be opened here.
    pub elsewhere: Option<Arc<dyn SessionsElsewhere>>,
}

/// Starts the project's MCP servers and waits until their tools are listed.
/// Warns on stderr about the names in `blocked` (the config's
/// `disabled_tools`) that a server turned out not to publish.
pub(crate) async fn start_mcp(
    cwd: &Path,
    project_config: ProjectConfig,
    commands: CommandRegistry,
    blocked: &[String],
) -> Option<McpHandle> {
    let (handle, errors) = makima_agent::mcp::start(cwd, project_config, commands).await;
    if let Some(handle) = &handle
        && let Some(warning) = handle
            .blocked_tools_warning(blocked, ToolRegistry::global())
            .await
    {
        eprintln!("warning: {warning}");
    }
    if !errors.is_empty() {
        eprintln!("MCP config error: {errors}");
    }
    handle
}

/// Writes what its senders send to the client on a thread of its own, so that
/// a client that keeps its end open and reads nothing holds up only the output.
pub(crate) struct ClientOutput {
    /// Closed once the thread wrote all there is.
    written: flume::Receiver<Infallible>,
    writer: JoinHandle<()>,
}

impl ClientOutput {
    /// Writes to {out} each text as it is. A client that stopped reading ends
    /// the output and nothing else, as a stop request follows.
    pub(crate) fn spawn(mut out: impl Write + Send + 'static) -> (flume::Sender<String>, Self) {
        let (texts, queued) = flume::unbounded::<String>();
        let (done, written) = flume::bounded::<Infallible>(0);
        let writer = thread::spawn(move || {
            let _done = done;
            while let Ok(text) = queued.recv() {
                if let Err(error) = out.write_all(text.as_bytes()).and_then(|()| out.flush()) {
                    debug!(%error, "client output dropped");
                    break;
                }
            }
        });
        (texts, Self { written, writer })
    }

    /// Waits until the thread wrote everything, once every sender is gone.
    /// After a stop request a client that does not read gets {WRITER_LIMIT},
    /// and then nothing more.
    pub(crate) fn finish(self, stop: &StopRequest) {
        self.finish_within(stop, WRITER_LIMIT);
    }

    fn finish_within(self, stop: &StopRequest, limit: Duration) {
        let ended = smol::block_on(futures_lite::future::or(
            async {
                let _ = self.written.recv_async().await;
                true
            },
            async {
                stop.requested().await;
                smol::Timer::after(limit).await;
                false
            },
        ));
        if !ended {
            warn!(
                ?limit,
                "the client stopped reading, leaving its output behind"
            );
        } else if self.writer.join().is_err() {
            warn!("client output writer panicked");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Mutex;

    use super::*;

    const LINE: &str = "a line for the client\n";

    /// Takes every write until the test lets go of {release}.
    struct NeverReads {
        release: flume::Receiver<()>,
    }

    impl Write for NeverReads {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            let _ = self.release.recv();
            Err(io::ErrorKind::BrokenPipe.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    struct Recorded(Arc<Mutex<Vec<u8>>>);

    impl Write for Recorded {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_client_that_does_not_read_holds_up_no_stop() {
        let (release, never) = flume::bounded(1);
        let (texts, output) = ClientOutput::spawn(NeverReads { release: never });
        texts.send(LINE.into()).unwrap();
        drop(texts);
        let stop = StopRequest::default();
        stop.request_for_test();
        output.finish_within(&stop, Duration::ZERO);
        drop(release);
    }

    #[test]
    fn everything_sent_is_written_before_the_end() {
        let written = Arc::new(Mutex::new(Vec::new()));
        let (texts, output) = ClientOutput::spawn(Recorded(Arc::clone(&written)));
        texts.send(LINE.into()).unwrap();
        texts.send(LINE.into()).unwrap();
        drop(texts);
        output.finish(&StopRequest::default());
        assert_eq!(*written.lock().unwrap(), LINE.repeat(2).into_bytes());
    }
}
