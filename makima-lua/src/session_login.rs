//! Runs the login that a client started, and asks that client.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use makima_agent::login::{LoginOutcome, LoginRequest, drive_login};
use makima_config::providers::file_path;
use makima_domain::{LockExt, ModelPolicy};
use makima_protocol::login::{LoginNews, LoginNotice, LoginOption, LoginPrompt};
use makima_providers::login::{ChoiceOption, InteractionRequest, InteractionService};
use makima_providers::provider::BoxFuture;
use makima_providers::{AgentError, ProviderRegistry};
use makima_storage::StateDir;
use smol::Task;

use crate::session_control::SessionControl;

const NO_TERMINAL_ERR: &str =
    "this login runs a program on the terminal; run `makima auth login` in a shell";

/// What a login reads and changes.
pub struct LoginSetup {
    pub providers: Arc<ProviderRegistry>,
    pub storage: StateDir,
    pub model_policy: Arc<ModelPolicy>,
    pub providers_file: PathBuf,
}

/// Dropping it cancels the login.
pub struct OpenLogin {
    asked: Arc<Asked>,
    _task: Task<()>,
}

type Tell = Box<dyn Fn(LoginNews) + Send + Sync>;

struct Asked {
    tell: Tell,
    questions: Mutex<Questions>,
}

#[derive(Default)]
struct Questions {
    last: u64,
    open: HashMap<u64, flume::Sender<String>>,
}

impl From<&SessionControl> for LoginSetup {
    fn from(control: &SessionControl) -> Self {
        Self {
            providers: Arc::clone(&control.providers),
            storage: control.storage.clone(),
            model_policy: Arc::clone(&control.model_policy),
            providers_file: file_path(),
        }
    }
}

impl LoginSetup {
    pub fn begin(self, tell: impl Fn(LoginNews) + Send + Sync + 'static) -> OpenLogin {
        let asked = Arc::new(Asked {
            tell: Box::new(tell),
            questions: Mutex::default(),
        });
        let ui = Arc::clone(&asked);
        let task = smol::spawn(async move {
            let request = LoginRequest { provider: None };
            let outcome = drive_login(
                &self.providers,
                Arc::clone(&ui) as Arc<dyn InteractionService>,
                &self.storage,
                &self.providers_file,
                &self.model_policy,
                request,
            )
            .await;
            (ui.tell)(match outcome {
                Ok(LoginOutcome {
                    provider,
                    display_name,
                    model,
                }) => LoginNews::Done {
                    provider: provider.to_string(),
                    display_name: display_name.to_string(),
                    model,
                },
                Err(AgentError::Cancelled) => LoginNews::Cancelled,
                Err(error) => LoginNews::Failed {
                    message: error.to_string(),
                },
            });
        });
        OpenLogin { asked, _task: task }
    }
}

impl OpenLogin {
    pub fn answer(&self, question: u64, answer: String) {
        let open = self
            .asked
            .questions
            .lock_unpoisoned()
            .open
            .remove(&question);
        if let Some(open) = open {
            let _ = open.send(answer);
        }
    }
}

impl InteractionService for Asked {
    fn interact(&self, request: InteractionRequest) -> BoxFuture<'_, Result<String, AgentError>> {
        let notice = match request {
            InteractionRequest::Input {
                prompt,
                secret,
                default,
            } => {
                return self.ask(LoginPrompt::Input {
                    prompt,
                    secret,
                    default,
                });
            }
            InteractionRequest::Choice { prompt, options } => {
                let options = options.into_iter().map(option).collect();
                return self.ask(LoginPrompt::Choice { prompt, options });
            }
            InteractionRequest::Terminal(_) => {
                return Box::pin(async {
                    Err(AgentError::Config {
                        message: NO_TERMINAL_ERR.into(),
                    })
                });
            }
            InteractionRequest::Instructions(text) => LoginNotice::Instructions { text },
            InteractionRequest::DeviceCode { url, code } => LoginNotice::DeviceCode { url, code },
            InteractionRequest::OpenBrowser(url) => LoginNotice::OpenBrowser { url },
        };
        (self.tell)(LoginNews::Told { notice });
        Box::pin(async { Ok(String::new()) })
    }
}

impl Asked {
    fn ask(&self, prompt: LoginPrompt) -> BoxFuture<'_, Result<String, AgentError>> {
        let (open, answer) = flume::bounded(1);
        let question = {
            let mut questions = self.questions.lock_unpoisoned();
            questions.last += 1;
            let question = questions.last;
            questions.open.insert(question, open);
            question
        };
        (self.tell)(LoginNews::Asked { question, prompt });
        Box::pin(async move { answer.recv_async().await.map_err(|_| AgentError::Cancelled) })
    }
}

fn option(option: ChoiceOption) -> LoginOption {
    let ChoiceOption {
        id,
        label,
        detail,
        section,
    } = option;
    LoginOption {
        id,
        label,
        detail,
        section,
    }
}
