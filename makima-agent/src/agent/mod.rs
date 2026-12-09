mod admission;
pub mod compaction;
mod history;
mod instructions;
pub mod isolated_turn;
pub mod request_inputs;
mod run;
mod streaming;
#[cfg(test)]
mod test_support;
pub mod tool_dispatch;

pub(crate) use admission::resolve_prompt_inputs;
pub use admission::{
    PROMPT_INPUTS_CLOSED, PROMPT_SLOTS_CLOSED, PromptContext, PromptSlotSource, TurnSetup,
};
pub(crate) use history::CompactSettlements;
pub use history::{
    History, HistorySnapshot, RESTART_TOOL_INTERRUPTION, SharedMessages, UNAVAILABLE_RESULT,
    USER_TOOL_INTERRUPTION, branched_mirror, close_dangling_tool_calls,
    remove_orphaned_tool_results,
};
pub use instructions::{
    InstructionSource, Instructions, LoadedInstructions, build_mode_system_prompt,
    build_system_prompt, build_system_prompt_with_def, find_subdirectory_instructions,
    is_instruction_file, load_instruction_text, load_instructions,
};
pub use run::{
    Agent, AgentParams, AgentRunParams, NO_ADMITTED_CWD_ERR, ResolvedPromptInputs, RunSettings,
    TurnAdmissionSnapshot, TurnPromptInputs, estimate_message_tokens,
};
pub use streaming::end_conversation_detached;
