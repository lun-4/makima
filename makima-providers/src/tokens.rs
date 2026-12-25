//! Prompt size accounting.
//!
//! An estimate makima computes from message bytes, and the count the provider
//! returns with a response. [`ContextGauge`] carries one session's running
//! total, so a measurement is never re-derived from an estimate.

use serde::Serialize;
use serde_json::Value;

use crate::image::{ImageLimits, expected_images, longest_side};
use crate::types::{ContentBlock, ImageSource, Message};

const CHARS_PER_TOKEN: usize = 4;
/// Flat per image under [`ImageLimits::default`], because the size of the
/// encoded blob tracks compression rather than the tile count the provider
/// bills. A screenshot at the sizes those limits allow lands near this.
/// Counting nothing understated exactly the transcripts most likely to
/// overflow.
const TOKENS_PER_IMAGE: u32 = 1_500;

/// Counts message content only, with the images as a model with {limits} is
/// sent them. The system prompt and the tool schemas, a five figure baseline on
/// a full tool set, are not in here, so this must never replace a context size
/// the provider measured.
pub fn estimate_message_tokens(messages: &[Message], limits: &ImageLimits) -> u32 {
    if messages.is_empty() {
        return 0;
    }
    let blocks = || messages.iter().rev().flat_map(|m| m.content.iter().rev());
    let bytes: usize = blocks()
        .map(|block| match block {
            ContentBlock::Text { text } => text.len(),
            ContentBlock::ToolResult { content, .. } => content.len(),
            ContentBlock::ToolUse { input, .. } => json_len(input),
            ContentBlock::Thinking { thinking, .. } => thinking.len(),
            ContentBlock::Image { .. } | ContentBlock::RedactedThinking { .. } => 0,
        })
        .sum();
    // Newest first, as a request keeps them.
    let images: Vec<&ImageSource> = blocks()
        .filter_map(|block| match block {
            ContentBlock::Image { source } => Some(source),
            _ => None,
        })
        .collect();
    let images = images[..expected_images(&images, limits)]
        .iter()
        .map(|source| image_tokens(source, limits))
        .fold(0, u32::saturating_add);
    ((bytes.max(CHARS_PER_TOKEN) / CHARS_PER_TOKEN) as u32).saturating_add(images)
}

/// Providers bill by area, so the flat charge scales with the square of the
/// longest side an image is sent at. Past the default side that is the image's
/// own while it fits, or a small icon would cost what the largest image may.
fn image_tokens(source: &ImageSource, limits: &ImageLimits) -> u32 {
    let flat_edge = ImageLimits::default().max_image_edge;
    let edge = if limits.max_image_edge > flat_edge {
        longest_side(source).clamp(flat_edge, limits.max_image_edge)
    } else {
        limits.max_image_edge
    };
    let scale = f64::from(edge) / f64::from(flat_edge);
    (f64::from(TOKENS_PER_IMAGE) * scale * scale) as u32
}

/// [`estimate_message_tokens`] plus the system prompt and the serialized tool
/// schemas, which a server checking `prompt + max_tokens <= context_window`
/// counts too.
pub fn estimate_prompt_tokens(
    messages: &[Message],
    system: &str,
    tools: &Value,
    limits: &ImageLimits,
) -> u32 {
    estimate_message_tokens(messages, limits)
        .saturating_add(estimate_overhead_tokens(system, tools))
}

/// The system prompt and tool schemas every request carries on top of its
/// messages.
pub fn estimate_overhead_tokens(system: &str, tools: &Value) -> u32 {
    ((system.len() + json_len(tools)) / CHARS_PER_TOKEN) as u32
}

/// Serialized length without building the string, since this runs over the
/// whole transcript and the tool catalog before every request.
pub fn json_len<T: Serialize>(value: &T) -> usize {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = Counter(0);
    match serde_json::to_writer(&mut counter, value) {
        Ok(()) => counter.0,
        Err(_) => 0,
    }
}

/// The running prompt size of one session: the provider's own count for the
/// last prompt it was sent, plus a byte estimate of everything appended since.
///
/// The two are held apart because only one of them can be wrong, and every
/// response shrinks the guessed part back to nothing.
///
/// Lives as long as the transcript, which is longer than one agent run. A gauge
/// rebuilt per user turn throws away every measurement the session ever made
/// and is back to guessing.
#[derive(Debug, Clone, Default)]
pub struct ContextGauge {
    measured: u32,
    /// Byte estimate of the messages appended since that count.
    appended: u32,
}

impl ContextGauge {
    /// A session read back from disk was measured before it was stored, so it
    /// starts from that count rather than from an estimate of its transcript.
    pub fn restored(measured: u32) -> Self {
        Self {
            measured,
            appended: 0,
        }
    }

    pub fn size(&self) -> u32 {
        self.measured.saturating_add(self.appended)
    }

    /// Ground truth for a prompt that was just sent, from a response or from a
    /// rejection that quoted its own count. It covers every message that
    /// request carried, so it replaces the total instead of adding to it.
    ///
    /// A zero measurement means the provider reported no usage (Z.AI streams
    /// without it), not an empty prompt, so it overwrites nothing.
    pub fn record(&mut self, measured: u32) {
        if measured == 0 {
            return;
        }
        self.measured = measured;
        self.appended = 0;
    }

    /// Messages appended since the last measurement, estimated until the next
    /// response measures them along with the rest.
    pub fn append(&mut self, messages: &[Message], limits: &ImageLimits) {
        self.appended = self
            .appended
            .saturating_add(estimate_message_tokens(messages, limits));
    }

    /// Starts over from a transcript nobody has sent yet, as compaction leaves
    /// behind. Whatever was measured describes messages that no longer exist.
    ///
    /// Takes the whole prompt and not just the transcript, because the system
    /// prompt and the tool schemas stay in every request compaction did not
    /// touch. Sized from the messages alone, a freshly compacted session reads
    /// as having a five figure baseline of room it does not have, and spends it
    /// on a provider overflow instead of the next scheduled compaction.
    pub fn reset(
        &mut self,
        messages: &[Message],
        system: &str,
        tools: &Value,
        limits: &ImageLimits,
    ) {
        *self = Self {
            measured: 0,
            appended: estimate_prompt_tokens(messages, system, tools, limits),
        };
    }

    /// A resumed session can already fill the window, and the gauge only learns
    /// the real size from a response, so without this its first request goes
    /// out unguarded.
    pub fn seed_if_empty(
        &mut self,
        messages: &[Message],
        system: &str,
        tools: &Value,
        limits: &ImageLimits,
    ) {
        if self.size() == 0 {
            self.reset(messages, system, tools, limits);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use test_case::test_case;

    use super::*;
    use crate::image::png_base64;
    use crate::types::{ContentBlock, ImageMediaType, ImageSource, Role};

    const MEASURED: u32 = 10_000;
    const TEXT_BYTES: usize = 4_000;
    const TEXT_TOKENS: u32 = (TEXT_BYTES / CHARS_PER_TOKEN) as u32;

    fn text_message(len: usize) -> Message {
        Message {
            role: Role::User,
            content: vec![ContentBlock::Text {
                text: "x".repeat(len),
            }],
            ..Default::default()
        }
    }

    #[test]
    fn a_measurement_replaces_the_estimate_and_later_appends_stack_on_it() {
        let mut gauge = ContextGauge::default();
        gauge.append(&[text_message(TEXT_BYTES)], &ImageLimits::default());
        assert_eq!(gauge.size(), TEXT_TOKENS);

        gauge.record(MEASURED);
        assert_eq!(
            gauge.size(),
            MEASURED,
            "the estimate the measurement covers is not counted twice"
        );

        gauge.record(0);
        assert_eq!(
            gauge.size(),
            MEASURED,
            "a provider that reports no usage overwrites nothing"
        );

        gauge.append(&[text_message(TEXT_BYTES)], &ImageLimits::default());
        assert_eq!(gauge.size(), MEASURED + TEXT_TOKENS);
    }

    /// The transcript compaction summarized away is gone, so the measurement
    /// describing it cannot keep sizing the session.
    #[test]
    fn a_reset_drops_the_measurement_with_the_transcript() {
        let mut gauge = ContextGauge::restored(MEASURED);
        gauge.reset(
            &[text_message(TEXT_BYTES)],
            "",
            &json!([]),
            &ImageLimits::default(),
        );
        assert_eq!(gauge.size(), TEXT_TOKENS);
    }

    /// Compaction shrinks the transcript and nothing else, so a gauge that
    /// forgets the baseline here under-reports by the whole tool catalog and
    /// lets the session sail past the threshold that would have compacted it.
    #[test]
    fn a_reset_keeps_the_system_prompt_and_tool_schemas_in_the_size() {
        let messages = [text_message(TEXT_BYTES)];
        let tools = json!([{"name": "read", "input_schema": {"path": "string"}}]);

        let mut bare = ContextGauge::default();
        bare.reset(&messages, "", &json!([]), &ImageLimits::default());

        let mut with_baseline = ContextGauge::default();
        with_baseline.reset(
            &messages,
            &"s".repeat(TEXT_BYTES),
            &tools,
            &ImageLimits::default(),
        );

        assert_eq!(bare.size(), TEXT_TOKENS);
        assert_eq!(
            with_baseline.size(),
            estimate_prompt_tokens(
                &messages,
                &"s".repeat(TEXT_BYTES),
                &tools,
                &ImageLimits::default()
            )
        );
        assert!(
            with_baseline.size() > bare.size() + TEXT_TOKENS,
            "the reset size is blind to the system prompt and the tool schemas"
        );
    }

    /// Two entry points onto one size: if they ever disagree, whichever one a
    /// call site happens to use decides when the session overflows.
    #[test]
    fn reset_and_seeding_size_the_same_prompt_alike() {
        let messages = [text_message(TEXT_BYTES)];
        let system = "s".repeat(TEXT_BYTES);
        let tools = json!([{"name": "read"}]);

        let mut reset = ContextGauge::restored(MEASURED);
        reset.reset(&messages, &system, &tools, &ImageLimits::default());
        let mut seeded = ContextGauge::default();
        seeded.seed_if_empty(&messages, &system, &tools, &ImageLimits::default());

        assert_eq!(reset.size(), seeded.size());
    }

    #[test]
    fn seeding_only_fills_an_empty_gauge() {
        let messages = [text_message(TEXT_BYTES)];
        let mut gauge = ContextGauge::default();
        gauge.seed_if_empty(&messages, "", &json!([]), &ImageLimits::default());
        assert_eq!(gauge.size(), TEXT_TOKENS);

        gauge.seed_if_empty(
            &[text_message(TEXT_BYTES * 10)],
            "",
            &json!([]),
            &ImageLimits::default(),
        );
        assert_eq!(gauge.size(), TEXT_TOKENS, "a seeded gauge is not reseeded");
    }

    #[test]
    fn the_prompt_estimate_covers_the_system_prompt_and_the_tool_schemas() {
        let messages = [text_message(TEXT_BYTES)];
        let system = "s".repeat(TEXT_BYTES);
        let limits = ImageLimits::default();
        assert!(
            estimate_prompt_tokens(&messages, &system, &json!([{"name": "read"}]), &limits)
                > estimate_message_tokens(&messages, &limits) + TEXT_TOKENS
        );
    }

    /// What {count} images {side} pixels wide add to the estimate.
    fn image_charge(side: u32, count: usize, limits: &ImageLimits) -> u32 {
        let source = ImageSource::new(ImageMediaType::Png, png_base64(side, 8).into());
        let with_images = [Message {
            role: Role::User,
            content: vec![ContentBlock::Image { source }; count],
            ..Default::default()
        }];
        estimate_message_tokens(&with_images, limits)
            - estimate_message_tokens(&[text_message(0)], limits)
    }

    #[test_case(16 ; "icon")]
    #[test_case(3000 ; "oversized")]
    fn every_image_costs_the_same_on_a_model_that_declares_nothing(side: u32) {
        assert_eq!(
            image_charge(side, 1, &ImageLimits::default()),
            TOKENS_PER_IMAGE
        );
    }

    #[test_case(3136, 3136, 4 * TOKENS_PER_IMAGE ; "twice_the_default_side_is_four_times_the_area")]
    #[test_case(3136, 16, TOKENS_PER_IMAGE ; "an_icon_costs_what_it_always_did")]
    #[test_case(784, 3136, TOKENS_PER_IMAGE / 4 ; "half_the_default_side")]
    fn the_charge_follows_the_side_an_image_is_sent_at(
        max_image_edge: u32,
        side: u32,
        expected: u32,
    ) {
        let limits = ImageLimits {
            max_image_edge,
            ..ImageLimits::default()
        };
        assert_eq!(image_charge(side, 1, &limits), expected);
    }

    #[test]
    fn only_the_images_a_request_keeps_are_charged() {
        let limits = ImageLimits {
            max_images: 2,
            ..ImageLimits::default()
        };
        assert_eq!(image_charge(16, 5, &limits), 2 * TOKENS_PER_IMAGE);
        let limits = ImageLimits {
            max_request_image_bytes: Some(2 * png_base64(16, 8).len()),
            ..ImageLimits::default()
        };
        assert_eq!(image_charge(16, 5, &limits), TOKENS_PER_IMAGE);
    }
}
