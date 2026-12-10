//! When an agent's context is full enough to compact. How it is compacted is
//! the strategy's business.

use makima_config::AgentConfig;
use makima_providers::Model;

use super::{CompactionStrategy, selected_strategy};

const MAX_RESERVED_PERCENT: u32 = 50;
const MIN_OUTPUT_TOKENS: u32 = 4096;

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
/// A strategy that needs room of its own to compact, such as `instruct` for
/// its handoff, declares {strategy_reserve}; it only ever raises the buffer.
///
/// Whatever the floor, the buffer and the strategy work out to,
/// [`MAX_RESERVED_PERCENT`] has the last word, because a reservation that eats
/// the window leaves compaction nothing to compact into.
fn reserved(model: &Model, config: &AgentConfig, strategy_reserve: u32) -> u32 {
    config
        .compaction_buffer
        .resolve(model.context_window)
        .max(min_output(model))
        .max(strategy_reserve)
        .min(percent_of(model.context_window, MAX_RESERVED_PERCENT))
}

/// What [`reserved`] leaves the transcript. Always a real number of tokens, so
/// `>=` against it is a threshold a session can sit below.
fn usable(model: &Model, config: &AgentConfig, strategy_reserve: u32) -> u32 {
    model.context_window - reserved(model, config, strategy_reserve)
}

/// Whether a request carrying {context_size} tokens should compact first.
/// {selected} is the agent's own strategy, `None` for the configured default;
/// {strategy} is the installed one that knows its reserve, a lookup in its
/// own mirror with no round trip.
pub(crate) fn exceeds_threshold(
    context_size: u32,
    model: &Model,
    config: &AgentConfig,
    strategy: Option<&dyn CompactionStrategy>,
    selected: Option<&str>,
) -> bool {
    let strategy_reserve = strategy.map_or(0, |strategy| {
        strategy.reserve(selected_strategy(selected, config))
    });
    context_size >= usable(model, config, strategy_reserve)
}

#[cfg(test)]
mod tests {
    use makima_config::CompactionBuffer;
    use makima_domain::ModelId;
    use test_case::test_case;

    use super::super::{CompactionCall, CompactionError, CompactionReplacement};
    use super::*;
    use crate::tools::registry::BoxFuture;

    const HANDOFF_RESERVE: u32 = 16_384;

    struct Reserving(u32);

    impl CompactionStrategy for Reserving {
        fn run<'a>(
            &'a self,
            _call: CompactionCall,
        ) -> BoxFuture<'a, Result<CompactionReplacement, CompactionError>> {
            unreachable!("only the reserve is asked")
        }

        fn reserve(&self, _name: &str) -> u32 {
            self.0
        }
    }

    fn small_context_model(context_window: u32) -> Model {
        let mut model = Model::from_id(ModelId::new("anthropic", "claude-sonnet-4-20250514"));
        model.context_window = context_window;
        model
    }

    #[test_case(159_999, 200_000, false ; "below_threshold")]
    #[test_case(160_000, 200_000, true  ; "at_threshold")]
    #[test_case(100,     100,     true  ; "tiny_context_window")]
    #[test_case(262_144, 262_144, true  ; "equal_context_and_max_output")]
    #[test_case(51_199,  64_000,  false ; "small_window_below_scaled_threshold")]
    #[test_case(51_200,  64_000,  true  ; "small_window_at_scaled_threshold")]
    #[test_case(2_047,   4_096,   false ; "llama_cpp_default_window_is_usable")]
    #[test_case(2_048,   4_096,   true  ; "llama_cpp_default_window_still_compacts")]
    #[test_case(0,       1_024,   false ; "an_empty_transcript_never_overflows")]
    fn overflow_detection(context_size: u32, ctx_window: u32, expected: bool) {
        let model = small_context_model(ctx_window);
        assert_eq!(
            exceeds_threshold(context_size, &model, &AgentConfig::default(), None, None),
            expected
        );
    }

    #[test_case(CompactionBuffer::Tokens(10_000), 53_999, false ; "explicit_tokens_below")]
    #[test_case(CompactionBuffer::Tokens(10_000), 54_000, true  ; "explicit_tokens_honored")]
    #[test_case(CompactionBuffer::Percent(50),    32_000, true  ; "explicit_percent_at_threshold")]
    fn overflow_with_explicit_buffer(buffer: CompactionBuffer, context_size: u32, expected: bool) {
        let model = small_context_model(64_000);
        let config = AgentConfig {
            compaction_buffer: buffer,
            ..Default::default()
        };
        assert_eq!(
            exceeds_threshold(context_size, &model, &config, None, None),
            expected
        );
    }

    #[test_case(45_056,  HANDOFF_RESERVE, 28_671,  false ; "small_window_below_raised_threshold")]
    #[test_case(45_056,  HANDOFF_RESERVE, 28_672,  true  ; "small_window_reserve_raises_threshold")]
    #[test_case(45_056,  0,               36_044,  false ; "small_window_without_reserve_keeps_buffer")]
    #[test_case(200_000, HANDOFF_RESERVE, 159_999, false ; "large_window_buffer_already_covers_reserve")]
    #[test_case(200_000, HANDOFF_RESERVE, 160_000, true  ; "large_window_threshold_unchanged")]
    #[test_case(24_000,  HANDOFF_RESERVE, 11_999,  false ; "reserve_capped_below_half")]
    #[test_case(24_000,  HANDOFF_RESERVE, 12_000,  true  ; "reserve_capped_at_half")]
    fn strategy_reserve_raises_threshold(
        context_window: u32,
        strategy_reserve: u32,
        context_size: u32,
        expected: bool,
    ) {
        let model = small_context_model(context_window);
        let strategy = Reserving(strategy_reserve);
        assert_eq!(
            exceeds_threshold(
                context_size,
                &model,
                &AgentConfig::default(),
                Some(&strategy),
                None
            ),
            expected
        );
    }
}
