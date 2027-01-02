mod admission;
pub mod compaction;
mod history;
mod instructions;
pub mod request_inputs;
mod run;
mod streaming;
#[cfg(test)]
pub(crate) mod test_support;
pub mod tool_dispatch;
mod turn_types;

pub(crate) use admission::resolve_prompt_inputs;
pub use admission::{
    PROMPT_INPUTS_CLOSED, PROMPT_SLOTS_CLOSED, PromptContext, PromptSlotSource, TurnSetup,
};
pub use history::{
    CANCEL_MARKER, History, HistorySnapshot, RESTART_TOOL_INTERRUPTION, SharedMessages,
    UNAVAILABLE_RESULT, USER_TOOL_INTERRUPTION, branched_mirror, close_dangling_tool_calls,
    remove_orphaned_tool_results,
};
pub(crate) use history::{CompactSettlements, saved_answer};
pub use instructions::{
    InstructionSource, Instructions, LoadedInstructions, MAX_INLINE_INSTRUCTION_BYTES,
    build_mode_system_prompt, build_system_prompt, build_system_prompt_with_def, deferred_warning,
    find_subdirectory_instructions, is_deferred_instruction_len, is_instruction_file,
    load_instructions,
};
pub use run::{Agent, BUDGET_SPENT, NO_ADMITTED_CWD_ERR};
pub use streaming::end_conversation_detached;
pub use turn_types::{
    AgentParams, AgentRunParams, ResolvedPromptInputs, RunSettings, TurnAdmissionSnapshot,
    TurnPromptInputs,
};
