//! What the frontend shows for each agent and session.

use makima_agent::AgentId;
use makima_protocol::view;

use crate::{
    AgentStatus, AgentView, ContextView, InputPrefix, ModeView, ModelView, RetryView, SessionView,
    StorageView,
};

mirror_enum!(AgentStatus, view::AgentStatus { Idle, Streaming });
mirror_enum!(InputPrefix, view::InputPrefix { Bash });
mirror_struct!(ModelView, view::ModelView { id, switch_queued; into });
mirror_struct!(ModeView, view::ModeView { id, label; into });
mirror_struct!(ContextView, view::ContextView { size, window; into });
mirror_struct!(RetryView, view::RetryView { message, attempt, deadline_ms; into });
mirror_struct!(StorageView, view::StorageView { connected, since_ms, refusal; into });

/// `None` for a view that names no agent.
pub(in crate::wire) fn wire_agent_view(view: AgentView) -> Option<view::AgentView> {
    let AgentView {
        session_id,
        agent,
        name,
        subagent,
        finished,
        status,
        model,
        thinking,
        thinking_supported,
        fast,
        workflow,
        mode,
        context,
        cost,
        retry,
        auto_scroll,
        closed,
    } = view;
    Some(view::AgentView {
        session_id,
        agent: agent.parse().ok()?,
        name,
        subagent,
        finished,
        status: status.into(),
        model: model.into(),
        thinking,
        thinking_supported,
        fast,
        workflow,
        mode: mode.into(),
        context: context.into(),
        cost,
        retry: retry.map(Into::into),
        auto_scroll,
        closed,
    })
}

impl From<view::AgentView> for AgentView {
    fn from(view: view::AgentView) -> Self {
        let view::AgentView {
            session_id,
            agent,
            name,
            subagent,
            finished,
            status,
            model,
            thinking,
            thinking_supported,
            fast,
            workflow,
            mode,
            context,
            cost,
            retry,
            auto_scroll,
            closed,
        } = view;
        Self {
            session_id,
            agent: agent.to_string(),
            name,
            subagent,
            finished,
            status: status.into(),
            model: model.into(),
            thinking,
            thinking_supported,
            fast,
            workflow,
            mode: mode.into(),
            context: context.into(),
            cost,
            retry: retry.map(Into::into),
            auto_scroll,
            closed,
        }
    }
}

/// The wire view next to the git branch, which it leaves out.
pub(in crate::wire) fn wire_session_view(view: SessionView) -> (view::SessionView, Option<String>) {
    let SessionView {
        session_id,
        focused,
        title,
        displayed_agent,
        active_agent,
        yolo,
        restricted,
        storage,
        save_error,
        cwd,
        branch,
        total_cost,
        chat_count,
        running_tasks,
        tasks_key,
        input_prefix,
        restoring,
        closed,
    } = view;
    let agent = |id: Option<String>| id?.parse::<AgentId>().ok();
    (
        view::SessionView {
            session_id,
            focused,
            title,
            displayed_agent: agent(displayed_agent),
            active_agent: agent(active_agent),
            yolo,
            restricted,
            storage: storage.into(),
            save_error,
            cwd,
            total_cost,
            chat_count,
            running_tasks,
            tasks_key: tasks_key.into_owned(),
            input_prefix: input_prefix.map(Into::into),
            restoring,
            closed,
        },
        branch,
    )
}

pub(in crate::wire) fn session_view(
    view: view::SessionView,
    branch: Option<String>,
) -> SessionView {
    let view::SessionView {
        session_id,
        focused,
        title,
        displayed_agent,
        active_agent,
        yolo,
        restricted,
        storage,
        save_error,
        cwd,
        total_cost,
        chat_count,
        running_tasks,
        tasks_key,
        input_prefix,
        restoring,
        closed,
    } = view;
    SessionView {
        session_id,
        focused,
        title,
        displayed_agent: displayed_agent.map(|id| id.to_string()),
        active_agent: active_agent.map(|id| id.to_string()),
        yolo,
        restricted,
        storage: storage.into(),
        save_error,
        cwd,
        branch,
        total_cost,
        chat_count,
        running_tasks,
        tasks_key: tasks_key.into(),
        input_prefix: input_prefix.map(Into::into),
        restoring,
        closed,
    }
}
