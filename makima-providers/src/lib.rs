pub(crate) mod error;
pub(crate) mod image;
pub mod image_file;
pub mod login;
pub mod model;
pub(crate) mod model_tiers;
pub mod pricing;
pub mod provider;
pub mod registry;
pub(crate) mod request_delivery;
pub mod retry;
pub mod selection;
#[cfg(debug_assertions)]
pub mod test_util;
pub mod tokens;
pub(crate) mod types;

pub use crate::image::{ImageLimits, MAX_PIXELS as MAX_IMAGE_PIXELS, compress_image};
pub use error::{AUTH_FAILED_MESSAGE, AgentError};
pub use makima_domain::{Effort, ThinkingConfig};
pub use model::{
    ApiPrice, FastPricing, FastSupport, Model, ModelDefaults, ModelError, ModelInfo, ModelPricing,
    ModelReport, ModelResolved, ModelTier, ThinkingSupport, TokenUsage, format_tokens,
};
pub use model_tiers::{ModelTiers, TierChange, TierOverrides, TierStore};
pub use pricing::{model_cost, settle_session};
pub use registry::{
    CostEstimate, PreparedProvider, ProviderBackend, ProviderDocs, ProviderListing,
    ProviderRegistry, RegisteredProvider,
};
pub use request_delivery::{RequestDelivery, RequestDeliveryMarker, RequestDeliveryTracker};
pub use retry::{RetryKind, RetryState};
pub use selection::{
    FAST_VALUES, MODEL_FAST_KEY, MODEL_THINKING_KEY, ModelCapabilities, ModelId, ModelIdError,
    ModelIdPatch, ModelOption, ModelSelection, ModelSelectionError, ModelSelectionPatch,
    ModelSettings, ModelSettingsPatch, parse_fast, parse_thinking,
};
pub use tokens::{
    ContextGauge, estimate_message_tokens, estimate_overhead_tokens, estimate_prompt_tokens,
    json_len,
};
pub use types::{
    ContentBlock, ConversationEnd, ConversationLink, ConversationRelation, EMPTY_RESPONSE_MARKER,
    IMAGE_EVICTED_NOTE, IMAGE_OMITTED_NOTE, IMAGE_PLACEHOLDER, IMAGE_UNUSABLE_NOTE, ImageMediaType,
    ImageSource, Invocation, InvocationPurpose, Message, MessageKind, ModelUsageRow,
    ObservationSource, ProviderEvent, ProviderUsage, Role, StopReason, StreamResponse,
    THINKING_USAGE, ThinkingConfigExt, UsageLimit, UsageWindow, adapt_images_for_model,
};
