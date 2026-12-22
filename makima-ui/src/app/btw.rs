use makima_agent::AgentId;
use makima_agent::manager::AgentIncarnation;
use makima_providers::ImageSource;

use super::{App, Notice};

impl App {
    pub(crate) fn start_btw(&mut self, question: String, images: Vec<ImageSource>) {
        if let Some(root) = self.chats[0].agent_id {
            self.start_btw_on(root, None, question, images);
        }
    }

    /// Asks {agent}, as long as {incarnation} runs.
    pub(super) fn start_btw_on(
        &mut self,
        agent: AgentId,
        incarnation: Option<AgentIncarnation>,
        question: String,
        images: Vec<ImageSource>,
    ) {
        let Some(client) = &self.session_client else {
            return;
        };
        match client.ask_aside(agent, incarnation, question.clone(), images) {
            Ok(news) => self.btw_modal.open(&question, news),
            Err(error) => self.notify(Notice::error(error)),
        }
    }
}
