use std::collections::HashMap;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_lock::Mutex as AsyncMutex;

use futures_lite::io::BufReader;
use futures_lite::{AsyncBufReadExt, AsyncWriteExt};
use makima_domain::LockExt;
use serde_json::Value;
use smol::channel;
use tracing::{debug, info, warn};

use super::error::McpError;
use super::protocol::{JsonRpcNotification, JsonRpcRequest, JsonRpcResponse};
use super::transport::{BoxFuture, McpTransport};

type PendingMap = HashMap<u64, channel::Sender<Result<Value, McpError>>>;

/// Forgets a request once nobody waits for its answer.
struct PendingRequest<'a> {
    pending: &'a Mutex<PendingMap>,
    id: u64,
}

impl Drop for PendingRequest<'_> {
    fn drop(&mut self) {
        self.pending.lock_unpoisoned().remove(&self.id);
    }
}

const LINE_DELIMITER: u8 = b'\n';

use crate::ChildGuard;

pub struct StdioTransport {
    name: Arc<str>,
    stdin: Arc<AsyncMutex<async_process::ChildStdin>>,
    pending: Arc<Mutex<PendingMap>>,
    next_id: AtomicU64,
    timeout: Duration,
    alive: Arc<AtomicBool>,
    _reader_task: smol::Task<()>,
    _stderr_task: smol::Task<()>,
    _child: ChildGuard,
}

impl StdioTransport {
    pub fn spawn(
        name: &str,
        program: &str,
        args: &[String],
        environment: &HashMap<String, String>,
        timeout: Duration,
    ) -> Result<Self, McpError> {
        let mut std_cmd = std::process::Command::new(program);
        std_cmd.args(args).envs(environment);

        #[cfg(unix)]
        unsafe {
            std_cmd.pre_exec(|| {
                libc::setsid();
                Ok(())
            });
        }

        let mut cmd: async_process::Command = std_cmd.into();
        cmd.stdin(async_process::Stdio::piped())
            .stdout(async_process::Stdio::piped())
            .stderr(async_process::Stdio::piped());
        let mut child = cmd.spawn().map_err(|e| McpError::StartFailed {
            server: name.into(),
            reason: e.to_string(),
        })?;

        let stdin = child.stdin.take().ok_or_else(|| McpError::StartFailed {
            server: name.into(),
            reason: "no stdin".into(),
        })?;
        let stdout = child.stdout.take().ok_or_else(|| McpError::StartFailed {
            server: name.into(),
            reason: "no stdout".into(),
        })?;
        let stderr = child.stderr.take().ok_or_else(|| McpError::StartFailed {
            server: name.into(),
            reason: "no stderr".into(),
        })?;

        let name: Arc<str> = Arc::from(name);
        let alive = Arc::new(AtomicBool::new(true));
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));

        let reader_task = {
            let name = Arc::clone(&name);
            let alive = Arc::clone(&alive);
            let pending = Arc::clone(&pending);
            smol::spawn(async move {
                let result = Self::reader_loop(&name, &mut BufReader::new(stdout), &pending).await;
                if let Err(e) = &result {
                    warn!(server = &*name, error = %e, "MCP reader loop ended");
                }
                alive.store(false, Ordering::Release);
                let unanswered = std::mem::take(&mut *pending.lock_unpoisoned());
                for (_, sender) in unanswered {
                    let _ = sender
                        .send(Err(McpError::ServerDied {
                            server: (*name).into(),
                        }))
                        .await;
                }
            })
        };

        let stderr_task = {
            let name = Arc::clone(&name);
            smol::spawn(async move {
                let mut reader = BufReader::new(stderr);
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {
                            let trimmed = line.trim();
                            if !trimmed.is_empty() {
                                warn!(server = &*name, "{trimmed}");
                            }
                        }
                    }
                }
            })
        };

        Ok(Self {
            name,
            stdin: Arc::new(AsyncMutex::new(stdin)),
            pending,
            next_id: AtomicU64::new(1),
            timeout,
            alive,
            _reader_task: reader_task,
            _stderr_task: stderr_task,
            _child: ChildGuard::new(child),
        })
    }

    async fn reader_loop(
        name: &Arc<str>,
        reader: &mut (impl AsyncBufReadExt + Unpin),
        pending: &Mutex<PendingMap>,
    ) -> Result<(), McpError> {
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader
                .read_line(&mut line)
                .await
                .map_err(|e| McpError::ServerDied {
                    server: format!("{}: read failed: {e}", &**name),
                })?;

            if n == 0 {
                return Err(McpError::ServerDied {
                    server: (**name).into(),
                });
            }

            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }

            match serde_json::from_str::<JsonRpcResponse>(trimmed) {
                Ok(resp) => {
                    if let Some(id) = resp.id {
                        let sender = pending.lock_unpoisoned().remove(&id);
                        if let Some(sender) = sender {
                            let result = if let Some(err) = resp.error {
                                Err(McpError::RpcError {
                                    server: (**name).into(),
                                    code: err.code,
                                    message: err.message,
                                })
                            } else {
                                Ok(resp.result.unwrap_or(Value::Null))
                            };
                            let _ = sender.send(result).await;
                        } else {
                            debug!(server = &**name, id, "response for unknown request id");
                        }
                    } else {
                        debug!(server = &**name, "received notification (no id)");
                    }
                }
                Err(e) => {
                    debug!(server = &**name, error = %e, line = trimmed, "non-JSON-RPC line from server");
                }
            }
        }
    }

    fn server(&self) -> String {
        (*self.name).into()
    }

    /// A caller that gives up while others write sends nothing. After that a
    /// task of its own writes: half a line would garble the next request.
    async fn write_line(&self, line: Vec<u8>) -> Result<(), McpError> {
        let mut stdin = self.stdin.lock_arc().await;
        let (written_tx, written) = channel::bounded(1);
        smol::spawn(async move {
            let result = match stdin.write_all(&line).await {
                Ok(()) => stdin.flush().await,
                Err(e) => Err(e),
            };
            let _ = written_tx.send(result).await;
        })
        .detach();
        written
            .recv()
            .await
            .map_err(|_| self.server_died())?
            .map_err(|e| McpError::WriteFailed {
                server: self.server(),
                reason: e.to_string(),
            })
    }

    fn server_died(&self) -> McpError {
        McpError::ServerDied {
            server: self.server(),
        }
    }

    fn serialize(&self, value: &impl serde::Serialize) -> Result<Vec<u8>, McpError> {
        let mut buf = serde_json::to_vec(value).map_err(|e| McpError::InvalidResponse {
            server: self.server(),
            reason: e.to_string(),
        })?;
        buf.push(LINE_DELIMITER);
        Ok(buf)
    }
}

impl McpTransport for StdioTransport {
    fn send_request<'a>(
        &'a self,
        method: &'a str,
        params: Option<Value>,
    ) -> BoxFuture<'a, Result<Value, McpError>> {
        Box::pin(async move {
            if !self.alive.load(Ordering::Acquire) {
                return Err(self.server_died());
            }

            let start = Instant::now();
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let req = JsonRpcRequest::new(id, method, params);

            let (tx, rx) = smol::channel::bounded(1);
            self.pending.lock_unpoisoned().insert(id, tx);
            let _pending = PendingRequest {
                pending: &self.pending,
                id,
            };

            self.write_line(self.serialize(&req)?).await?;

            let result = futures_lite::future::race(
                async { rx.recv().await.unwrap_or(Err(self.server_died())) },
                async {
                    async_io::Timer::after(self.timeout).await;
                    Err(McpError::Timeout {
                        server: self.server(),
                        timeout_ms: self.timeout.as_millis() as u64,
                    })
                },
            )
            .await;

            if result.is_ok() {
                info!(server = %self.server(), method, id, duration_ms = start.elapsed().as_millis() as u64, "MCP stdio response");
            }

            result
        })
    }

    fn send_notification<'a>(
        &'a self,
        method: &'a str,
        params: Option<Value>,
    ) -> BoxFuture<'a, Result<(), McpError>> {
        Box::pin(async move {
            let notif = JsonRpcNotification::new(method, params);
            self.write_line(self.serialize(&notif)?).await
        })
    }

    fn shutdown<'a>(&'a self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            // Flip `alive` so any in-flight reader or writer gives up with a clean error.
            // We deliberately do not signal the child here: the transport lives behind an
            // Arc, and once the last clone goes away `ChildGuard::drop` takes care of
            // killing the whole process group. Doing it twice just raced with itself.
            self.alive.store(false, Ordering::Release);
        })
    }

    fn server_name(&self) -> &Arc<str> {
        &self.name
    }

    fn child_pids(&self) -> Vec<u32> {
        vec![self._child.id()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_lite::io::Cursor;
    use test_case::test_case;

    async fn read_single_response(input: &str) -> Result<Value, McpError> {
        let pending: Mutex<PendingMap> = Mutex::new(HashMap::new());
        let name: Arc<str> = Arc::from("test");

        let (tx, rx) = channel::bounded(1);
        pending.lock_unpoisoned().insert(1, tx);

        let mut reader = BufReader::new(Cursor::new(input.as_bytes().to_vec()));
        let _ = StdioTransport::reader_loop(&name, &mut reader, &pending).await;

        rx.try_recv().unwrap_or(Err(McpError::ServerDied {
            server: "no response received".into(),
        }))
    }

    #[test_case("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n" ; "lf_terminated")]
    #[test_case("{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\r\n" ; "crlf_terminated")]
    #[test_case("  {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}  \n" ; "whitespace_padded")]
    #[test_case("\n\n{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n" ; "blank_lines_before")]
    #[test_case("not json\n{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n" ; "invalid_json_before")]
    fn reader_parses_valid_response(input: &str) {
        smol::block_on(async {
            assert!(read_single_response(input).await.is_ok());
        });
    }

    #[cfg(unix)]
    #[test]
    fn dropped_request_leaves_nothing_pending() {
        const SILENT_SERVER: &str = "cat >/dev/null";
        const TIMEOUT: Duration = Duration::from_secs(600);

        smol::block_on(async {
            let transport = StdioTransport::spawn(
                "silent",
                "sh",
                &["-c".into(), SILENT_SERVER.into()],
                &HashMap::new(),
                TIMEOUT,
            )
            .unwrap();
            let mut request = transport.send_request("tools/call", None);
            assert!(
                futures_lite::future::poll_once(&mut request)
                    .await
                    .is_none()
            );
            assert_eq!(transport.pending.lock_unpoisoned().len(), 1);
            drop(request);
            assert!(transport.pending.lock_unpoisoned().is_empty());
        });
    }

    #[cfg(unix)]
    #[test]
    fn a_request_dropped_while_others_write_is_never_sent() {
        const FIRST_LINE_IS_THE_RESULT: &str = r#"read -r line; printf '{"jsonrpc":"2.0","id":2,"result":%s}\n' "$line"; cat >/dev/null"#;
        const TIMEOUT: Duration = Duration::from_secs(30);

        smol::block_on(async {
            let transport = StdioTransport::spawn(
                "echo",
                "sh",
                &["-c".into(), FIRST_LINE_IS_THE_RESULT.into()],
                &HashMap::new(),
                TIMEOUT,
            )
            .unwrap();
            let writing = transport.stdin.lock_arc().await;
            let mut dropped = transport.send_request("dropped", None);
            assert!(
                futures_lite::future::poll_once(&mut dropped)
                    .await
                    .is_none()
            );
            drop(dropped);
            drop(writing);
            let first = transport.send_request("sent", None).await.unwrap();
            assert_eq!(first["method"], "sent");
        });
    }

    #[test]
    fn reader_returns_rpc_error() {
        let input =
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32600,\"message\":\"bad\"}}\n";
        smol::block_on(async {
            assert!(matches!(
                read_single_response(input).await,
                Err(McpError::RpcError { code: -32600, .. })
            ));
        });
    }
}
