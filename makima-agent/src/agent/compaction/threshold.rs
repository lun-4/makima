//! When an agent's context is full enough to compact. How it is compacted is
//! the strategy's business.

use std::env;

use makima_config::AgentConfig;
use makima_providers::{Model, TokenUsage};

const MAX_RESERVED_PERCENT: u32 = 50;
const MIN_OUTPUT_TOKENS: u32 = 4096;
const DISABLE_AUTOCOMPACT_ENV: &str = "MAKIMA_DISABLE_AUTOCOMPACT";

fn percent_of(tokens: u32, percent: u32) -> u32 {
    (u64::from(tokens) * u64::from(percent) / 100) as u32
}

fn min_output(model: &Model) -> u32 {
    MIN_OUTPUT_TOKENS.min(model.max_output_tokens.unwrap_or(MIN_OUTPUT_TOKENS))
}

/// Reserving a whole [`AgentConfig::max_turn_output`] would guarantee more and
/// cost more: on a small window that is half the context, and compacting that
/// early hurts worse than the odd turn whose output budget gets trimmed.
///
/// Whatever the floor and the buffer work out to, [`MAX_RESERVED_PERCENT`] has
/// the last word, because a reservation that eats the window leaves compaction
/// nothing to compact into.
fn reserved(model: &Model, config: &AgentConfig) -> u32 {
    config
        .compaction_buffer
        .resolve(model.context_window)
        .max(min_output(model))
        .min(percent_of(model.context_window, MAX_RESERVED_PERCENT))
}

/// What [`reserved`] leaves the transcript. Always a real number of tokens, so
/// `>=` against it is a threshold a session can sit below.
fn usable(model: &Model, config: &AgentConfig) -> u32 {
    model.context_window - reserved(model, config)
}

pub(crate) fn is_overflow(usage: &TokenUsage, model: &Model, config: &AgentConfig) -> bool {
    usage.context_tokens() >= usable(model, config)
}

pub(crate) fn auto_compact_enabled() -> bool {
    env::var(DISABLE_AUTOCOMPACT_ENV)
        .map(|v| v != "1" && v != "true")
        .unwrap_or(true)
}

#[cfg(test)]
mod tests {
    use makima_config::CompactionBuffer;
    use test_case::test_case;

    use super::*;

    fn small_context_model(context_window: u32) -> Model {
        let mut model = Model::from_spec("anthropic/claude-sonnet-4-20250514").unwrap();
        model.context_window = context_window;
        model
    }

    #[test_case(159_999, 0,       0,       0,      200_000, false ; "below_threshold")]
    #[test_case(160_000, 0,       0,       0,      200_000, true  ; "at_threshold")]
    #[test_case(100,     0,       0,       0,      100,     true  ; "tiny_context_window")]
    #[test_case(5_000,   165_000, 10_000,  0,      200_000, true  ; "cached_tokens_count_toward_overflow")]
    #[test_case(100_000, 0,       0,       80_000, 200_000, true  ; "output_tokens_count_toward_overflow")]
    #[test_case(262_144, 0,       0,       0,      262_144, true  ; "equal_context_and_max_output")]
    #[test_case(51_199,  0,       0,       0,      64_000,  false ; "small_window_below_scaled_threshold")]
    #[test_case(51_200,  0,       0,       0,      64_000,  true  ; "small_window_at_scaled_threshold")]
    #[test_case(2_047,   0,       0,       0,      4_096,   false ; "llama_cpp_default_window_is_usable")]
    #[test_case(2_048,   0,       0,       0,      4_096,   true  ; "llama_cpp_default_window_still_compacts")]
    #[test_case(0,       0,       0,       0,      1_024,   false ; "an_empty_transcript_never_overflows")]
    fn overflow_detection(
        input: u32,
        cache_read: u32,
        cache_creation: u32,
        output: u32,
        ctx_window: u32,
        expected: bool,
    ) {
        let model = small_context_model(ctx_window);
        let usage = TokenUsage {
            input,
            output,
            cache_read,
            cache_creation,
        };
        assert_eq!(
            is_overflow(&usage, &model, &AgentConfig::default()),
            expected
        );
    }

    #[test_case(CompactionBuffer::Tokens(10_000), 53_999, false ; "explicit_tokens_below")]
    #[test_case(CompactionBuffer::Tokens(10_000), 54_000, true  ; "explicit_tokens_honored")]
    #[test_case(CompactionBuffer::Percent(50),    32_000, true  ; "explicit_percent_at_threshold")]
    fn overflow_with_explicit_buffer(buffer: CompactionBuffer, input: u32, expected: bool) {
        let model = small_context_model(64_000);
        let usage = TokenUsage {
            input,
            ..Default::default()
        };
        let config = AgentConfig {
            compaction_buffer: buffer,
            ..Default::default()
        };
        assert_eq!(is_overflow(&usage, &model, &config), expected);
    }
}
