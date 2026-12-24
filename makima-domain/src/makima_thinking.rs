use std::fmt;
use std::str::FromStr;

use serde::de::Deserializer;
use serde::{Deserialize, Serialize, Serializer};
use thiserror::Error;

use crate::selection::{optional_thinking, thinking as setting};

pub const MIN_THINKING_BUDGET: u32 = 1_024;
pub const FALLBACK_MAX_THINKING_BUDGET: u32 = 32_768;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Effort {
    Minimal,
    Low,
    Medium,
    High,
    XHigh,
    Max,
}

impl Effort {
    pub const ALL: [Self; 6] = [
        Self::Minimal,
        Self::Low,
        Self::Medium,
        Self::High,
        Self::XHigh,
        Self::Max,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Minimal => "minimal",
            Self::Low => "low",
            Self::Medium => "medium",
            Self::High => "high",
            Self::XHigh => "xhigh",
            Self::Max => "max",
        }
    }

    pub const fn percent(self) -> u32 {
        match self {
            Self::Minimal => 10,
            Self::Low => 20,
            Self::Medium => 40,
            Self::High => 60,
            Self::XHigh => 80,
            Self::Max => 100,
        }
    }

    pub fn budget(self, max: u32) -> u32 {
        let max = max.max(MIN_THINKING_BUDGET);
        let tokens = (u64::from(max) * u64::from(self.percent()) / 100) as u32;
        tokens.clamp(MIN_THINKING_BUDGET, max)
    }

    pub fn from_budget(tokens: u32, max: u32) -> Self {
        let percent = u64::from(tokens).saturating_mul(100) / u64::from(max.max(1));
        Self::ALL
            .into_iter()
            .find(|effort| u64::from(effort.percent()) >= percent)
            .unwrap_or(Self::Max)
    }

    pub fn snap(self, supported: &[Self]) -> Self {
        if supported.is_empty() || supported.contains(&self) {
            return self;
        }
        supported
            .iter()
            .rev()
            .find(|&&effort| effort < self)
            .copied()
            .unwrap_or(supported[0])
    }
}

impl fmt::Display for Effort {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ThinkingParseError {
    #[error(
        "unknown thinking value {0:?} (use off, adaptive, minimal, low, medium, high, xhigh, max, or a token budget)"
    )]
    Unknown(String),
    #[error("thinking budget must be greater than zero")]
    BudgetZero,
    #[error("thinking option {0} is not supported")]
    Unsupported(&'static str),
}

impl FromStr for Effort {
    type Err = ThinkingParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|effort| effort.as_str() == value)
            .ok_or_else(|| ThinkingParseError::Unknown(value.to_owned()))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ThinkingConfig {
    #[default]
    Off,
    Adaptive,
    Effort(Effort),
    Budget(u32),
}

impl ThinkingConfig {
    pub fn parse_setting(value: &str) -> Result<Self, ThinkingParseError> {
        Self::parse_with_options(value, ThinkingOptions::default())
    }

    pub fn options() -> &'static [&'static str; 8] {
        &THINKING_OPTIONS
    }

    pub fn parse_with_options(
        value: &str,
        options: ThinkingOptions,
    ) -> Result<Self, ThinkingParseError> {
        let value = value.trim();
        let config = match value {
            "off" | "false" => Self::Off,
            "adaptive" | "on" | "true" => Self::Adaptive,
            value => match value.parse() {
                Ok(effort) => Self::Effort(effort),
                Err(_) => match value.parse::<u32>() {
                    Ok(0) => return Err(ThinkingParseError::BudgetZero),
                    Ok(tokens) => Self::Budget(tokens),
                    Err(_) => return Err(ThinkingParseError::Unknown(value.to_owned())),
                },
            },
        };
        if matches!(config, Self::Adaptive) && !options.allow_adaptive {
            return Err(ThinkingParseError::Unsupported("adaptive"));
        }
        if matches!(config, Self::Budget(_)) && !options.allow_budget {
            return Err(ThinkingParseError::Unsupported("budget"));
        }
        Ok(config)
    }

    pub const fn is_enabled(self) -> bool {
        !matches!(self, Self::Off)
    }

    pub fn budget(self, max: Option<u32>) -> Option<u32> {
        match self {
            Self::Off => None,
            Self::Adaptive => None,
            Self::Effort(effort) => {
                Some(effort.budget(max.unwrap_or(FALLBACK_MAX_THINKING_BUDGET)))
            }
            Self::Budget(tokens) => Some(match max {
                Some(max) => tokens.clamp(MIN_THINKING_BUDGET, max.max(MIN_THINKING_BUDGET)),
                None => tokens.max(MIN_THINKING_BUDGET),
            }),
        }
    }

    pub fn snap(self, supported: &[Effort], max: Option<u32>) -> Self {
        match self {
            Self::Effort(effort) => Self::Effort(effort.snap(supported)),
            Self::Budget(tokens) if !supported.is_empty() => Self::Effort(
                Effort::from_budget(tokens, max.unwrap_or(FALLBACK_MAX_THINKING_BUDGET))
                    .snap(supported),
            ),
            _ => self,
        }
    }

    /// Caps this config at `parent`. A subagent's thinking request is written
    /// by the model, not the user, so it may go down but never above what the
    /// parent session runs with. A parent of `Adaptive` set no ceiling at all,
    /// so the child gets whatever it asked for; but against a parent that did
    /// name a level or a count, a child's `Adaptive` is "let the model decide"
    /// with no upper bound, which sits above any concrete ceiling, so the
    /// parent's config wins. Concrete sides compare as token budgets, the only
    /// unit an effort level and an explicit count share; the winner keeps its
    /// original form either way.
    pub fn clamp_to(self, parent: Self) -> Self {
        if matches!(parent, Self::Off) || matches!(self, Self::Off) {
            return Self::Off;
        }
        if matches!(parent, Self::Adaptive) {
            return self;
        }
        if matches!(self, Self::Adaptive) {
            return parent;
        }
        match (parent.budget(None), self.budget(None)) {
            (Some(ceiling), Some(asked)) => {
                if asked <= ceiling {
                    self
                } else {
                    parent
                }
            }
            _ => self,
        }
    }
}

impl fmt::Display for ThinkingConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Off => formatter.write_str("off"),
            Self::Adaptive => formatter.write_str("adaptive"),
            Self::Effort(effort) => effort.fmt(formatter),
            Self::Budget(tokens) => tokens.fmt(formatter),
        }
    }
}

impl FromStr for ThinkingConfig {
    type Err = ThinkingParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse_setting(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase", tag = "kind")]
pub enum StoredThinking {
    Off,
    Adaptive,
    Effort { level: Effort },
    Budget { tokens: u32 },
}

impl From<StoredThinking> for ThinkingConfig {
    fn from(value: StoredThinking) -> Self {
        match value {
            StoredThinking::Off => Self::Off,
            StoredThinking::Adaptive => Self::Adaptive,
            StoredThinking::Effort { level } => Self::Effort(level),
            StoredThinking::Budget { tokens } => Self::Budget(tokens),
        }
    }
}

/// One place decides what silence means, so a session that never set a level, a
/// config without `always_thinking` and a frontend with no toggle all read it
/// the same way: off.
impl From<Option<StoredThinking>> for ThinkingConfig {
    fn from(s: Option<StoredThinking>) -> Self {
        s.map_or(Self::Off, Self::from)
    }
}

impl From<ThinkingConfig> for StoredThinking {
    fn from(value: ThinkingConfig) -> Self {
        match value {
            ThinkingConfig::Off => Self::Off,
            ThinkingConfig::Adaptive => Self::Adaptive,
            ThinkingConfig::Effort(level) => Self::Effort { level },
            ThinkingConfig::Budget(tokens) => Self::Budget { tokens },
        }
    }
}

impl StoredThinking {
    pub fn parse_setting(input: &str) -> Result<Self, ThinkingParseError> {
        match input.trim() {
            "off" | "false" => Ok(Self::Off),
            "adaptive" | "on" | "true" => Ok(Self::Adaptive),
            value => match value.parse() {
                Ok(level) => Ok(Self::Effort { level }),
                Err(_) => match value.parse() {
                    Ok(0) => Err(ThinkingParseError::BudgetZero),
                    Ok(tokens) => Ok(Self::Budget { tokens }),
                    Err(_) => Err(ThinkingParseError::Unknown(value.to_owned())),
                },
            },
        }
    }
}

/// What requests to a model go out as for each named setting, as its provider
/// declares it: `Adaptive` leaves the level to the model, and a budget is the
/// token count a level is sent as.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThinkingLevels {
    #[serde(with = "setting")]
    pub off: ThinkingConfig,
    #[serde(with = "setting")]
    pub adaptive: ThinkingConfig,
    #[serde(with = "setting")]
    pub minimal: ThinkingConfig,
    #[serde(with = "setting")]
    pub low: ThinkingConfig,
    #[serde(with = "setting")]
    pub medium: ThinkingConfig,
    #[serde(with = "setting")]
    pub high: ThinkingConfig,
    #[serde(with = "setting")]
    pub xhigh: ThinkingConfig,
    #[serde(with = "setting")]
    pub max: ThinkingConfig,
    /// The most tokens a request may think for. It caps a typed budget, or
    /// ranks it among named levels. `None` sends a budget as typed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_budget: Option<u32>,
}

impl ThinkingLevels {
    pub fn sends(&self, setting: ThinkingConfig) -> ThinkingConfig {
        match setting {
            ThinkingConfig::Off => self.off,
            ThinkingConfig::Adaptive => self.adaptive,
            ThinkingConfig::Effort(effort) => self.level(effort),
            ThinkingConfig::Budget(tokens) => match (self.max, self.max_budget) {
                (ThinkingConfig::Off, _) => ThinkingConfig::Off,
                (ThinkingConfig::Adaptive | ThinkingConfig::Effort(_), Some(max)) => {
                    self.level(Effort::from_budget(tokens, max))
                }
                (_, max) => setting.budget(max).map_or(setting, ThinkingConfig::Budget),
            },
        }
    }

    fn level(&self, effort: Effort) -> ThinkingConfig {
        match effort {
            Effort::Minimal => self.minimal,
            Effort::Low => self.low,
            Effort::Medium => self.medium,
            Effort::High => self.high,
            Effort::XHigh => self.xhigh,
            Effort::Max => self.max,
        }
    }
}

/// A named setting a model offers, and what a request for it goes out as when
/// the provider says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ThinkingRow {
    pub name: &'static str,
    #[serde(skip)]
    pub setting: ThinkingConfig,
    #[serde(skip_serializing_if = "Option::is_none", with = "optional_thinking")]
    pub sends: Option<ThinkingConfig>,
}

impl ThinkingRow {
    /// The settings a model has: those that go out as themselves, and levels
    /// its API takes as token counts. All of [`THINKING_OPTIONS`] when the
    /// provider declares no `levels`.
    pub fn offered(levels: Option<&ThinkingLevels>) -> Vec<Self> {
        THINKING_OPTIONS
            .into_iter()
            .filter_map(|name| {
                let setting = name.parse().ok()?;
                let sends = levels.map(|levels| levels.sends(setting));
                let offered = match (setting, sends) {
                    (ThinkingConfig::Effort(_), Some(ThinkingConfig::Budget(_))) => true,
                    _ => sends.is_none_or(|sent| sent == setting),
                };
                offered.then_some(Self {
                    name,
                    setting,
                    sends,
                })
            })
            .collect()
    }

    /// The one of `rows` that `setting` takes effect as: its own, else the
    /// first that goes out the same. A token budget may match none.
    pub fn effective<'a>(
        rows: &'a [Self],
        setting: ThinkingConfig,
        levels: Option<&ThinkingLevels>,
    ) -> Option<&'a Self> {
        rows.iter().find(|row| row.setting == setting).or_else(|| {
            let sent = levels?.sends(setting);
            rows.iter().find(|row| row.sends == Some(sent))
        })
    }

    /// What a frontend lists, each setting with its label: the settings the
    /// model has, then the `held` one when it has no row of its own.
    pub fn choices(
        levels: Option<&ThinkingLevels>,
        held: ThinkingConfig,
    ) -> Vec<(ThinkingConfig, String)> {
        let mut choices: Vec<_> = Self::offered(levels)
            .iter()
            .map(|row| (row.setting, row.to_string()))
            .collect();
        if !choices.iter().any(|(setting, _)| *setting == held) {
            let sent = levels.map_or(held, |levels| levels.sends(held));
            let label = match sent {
                _ if sent == held => held.to_string(),
                ThinkingConfig::Budget(tokens) => format!("{held} (sent as {tokens} tokens)"),
                _ => format!("{held} (sent as {sent})"),
            };
            choices.push((held, label));
        }
        choices
    }
}

impl fmt::Display for ThinkingRow {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name)?;
        match self.sends {
            Some(ThinkingConfig::Budget(tokens)) => write!(formatter, " ({tokens} tokens)"),
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThinkingMetadata {
    pub name: &'static str,
    pub aliases: &'static [&'static str],
    pub description: &'static str,
}

pub const THINKING_METADATA: ThinkingMetadata = ThinkingMetadata {
    name: "thinking",
    aliases: &["reasoning"],
    description: "Configure thinking effort or token budget",
};

pub const THINKING_OPTIONS: [&str; 8] = [
    "off", "adaptive", "minimal", "low", "medium", "high", "xhigh", "max",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThinkingOptions {
    pub allow_adaptive: bool,
    pub allow_budget: bool,
}

impl Default for ThinkingOptions {
    fn default() -> Self {
        Self {
            allow_adaptive: true,
            allow_budget: true,
        }
    }
}

impl Serialize for ThinkingConfig {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        StoredThinking::from(*self).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ThinkingConfig {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        StoredThinking::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};
    use test_case::test_case;

    const MAX_BUDGET: u32 = 32_000;
    const HIGH_BUDGET: u32 = 19_200;

    /// Names low and high, and has no adaptive mode.
    fn low_and_high() -> Value {
        json!({
            "off": "off", "adaptive": "high", "minimal": "low", "low": "low", "medium": "low",
            "high": "high", "xhigh": "high", "max": "high", "max_budget": MAX_BUDGET,
        })
    }

    /// Takes every level as a token count, besides an adaptive mode.
    fn tokens() -> Value {
        json!({
            "off": "off", "adaptive": "adaptive", "minimal": 3_200, "low": 6_400, "medium": 12_800,
            "high": HIGH_BUDGET, "xhigh": 25_600, "max": MAX_BUDGET, "max_budget": MAX_BUDGET,
        })
    }

    /// Takes only max, as a token count.
    fn one_token_count() -> Value {
        json!({
            "off": "off", "adaptive": "off", "minimal": "off", "low": "off", "medium": "off",
            "high": "off", "xhigh": "off", "max": MAX_BUDGET, "max_budget": MAX_BUDGET,
        })
    }

    /// Thinks or not, at a level of its own.
    fn on_or_off() -> Value {
        json!({
            "off": "off", "adaptive": "adaptive", "minimal": "adaptive", "low": "adaptive",
            "medium": "adaptive", "high": "adaptive", "xhigh": "adaptive", "max": "adaptive",
            "max_budget": MAX_BUDGET,
        })
    }

    fn never_off() -> Value {
        let mut levels = low_and_high();
        levels["off"] = json!("low");
        levels
    }

    fn always_off() -> Value {
        json!(ThinkingLevels::default())
    }

    fn declared(levels: Value) -> ThinkingLevels {
        serde_json::from_value(levels).unwrap()
    }

    #[test]
    fn thinking_config_parses_aliases_and_budgets() {
        assert_eq!("on".parse::<ThinkingConfig>(), Ok(ThinkingConfig::Adaptive));
        assert_eq!(
            ThinkingConfig::parse_with_options(
                "adaptive",
                ThinkingOptions {
                    allow_adaptive: false,
                    ..ThinkingOptions::default()
                }
            ),
            Err(ThinkingParseError::Unsupported("adaptive"))
        );
        assert_eq!(
            "reasoning".parse::<ThinkingConfig>(),
            Err(ThinkingParseError::Unknown("reasoning".into()))
        );
        assert_eq!(
            "  4096 ".parse::<ThinkingConfig>(),
            Ok(ThinkingConfig::Budget(4096))
        );
        assert_eq!(
            "0".parse::<ThinkingConfig>(),
            Err(ThinkingParseError::BudgetZero)
        );
    }

    #[test]
    fn effort_budget_and_snap_helpers_follow_contract() {
        assert_eq!(Effort::Medium.budget(32_768), 13_107);
        assert_eq!(
            Effort::Max.snap(&[Effort::High, Effort::XHigh]),
            Effort::XHigh
        );
        assert_eq!(
            ThinkingConfig::Budget(20_000).snap(&[Effort::Low, Effort::High], Some(32_768)),
            ThinkingConfig::Effort(Effort::High)
        );
    }

    #[test_case(low_and_high(), "medium", "low" ; "a_level_the_model_lacks")]
    #[test_case(low_and_high(), "30000", "high" ; "a_budget_ranked_among_levels")]
    #[test_case(tokens(), "high", "19200" ; "a_level_as_tokens")]
    #[test_case(tokens(), "8192", "8192" ; "a_budget_as_typed")]
    #[test_case(tokens(), "90000", "32000" ; "a_budget_over_the_most")]
    #[test_case(tokens(), "10", "1024" ; "a_budget_under_the_least")]
    #[test_case(on_or_off(), "8192", "adaptive" ; "a_budget_without_levels")]
    #[test_case(always_off(), "8192", "off" ; "a_budget_on_a_model_that_does_not_think")]
    fn a_setting_goes_out_as_the_model_takes_it(levels: Value, setting: &str, sent: &str) {
        let sends = declared(levels).sends(setting.parse().unwrap());
        assert_eq!(sends.to_string(), sent);
    }

    #[test]
    fn a_budget_goes_out_as_typed_where_nothing_caps_it() {
        let mut levels = declared(low_and_high());
        levels.max_budget = None;
        let typed = ThinkingConfig::Budget(MAX_BUDGET * 2);
        assert_eq!(levels.sends(typed), typed);
    }

    #[test_case(None, &THINKING_OPTIONS ; "undeclared")]
    #[test_case(Some(low_and_high()), &["off", "low", "high"] ; "named_levels_without_adaptive")]
    #[test_case(Some(tokens()), &THINKING_OPTIONS ; "token_counts")]
    #[test_case(Some(on_or_off()), &["off", "adaptive"] ; "only_on_and_off")]
    #[test_case(Some(never_off()), &["low", "high"] ; "cannot_turn_off")]
    fn a_model_offers_only_what_it_has(levels: Option<Value>, names: &[&str]) {
        let levels = levels.map(declared);
        let offered: Vec<_> = ThinkingRow::offered(levels.as_ref())
            .into_iter()
            .map(|row| row.name)
            .collect();
        assert_eq!(offered, names);
    }

    #[test_case(Some(low_and_high()), "high", Some("high") ; "its_own_row")]
    #[test_case(Some(low_and_high()), "max", Some("high") ; "a_level_the_model_lacks")]
    #[test_case(Some(low_and_high()), "adaptive", Some("high") ; "adaptive_without_the_mode")]
    #[test_case(Some(tokens()), "19200", Some("high") ; "a_budget_equal_to_a_level")]
    #[test_case(Some(tokens()), "8192", None ; "a_budget_of_its_own")]
    #[test_case(None, "max", Some("max") ; "undeclared_level")]
    #[test_case(None, "8192", None ; "undeclared_budget")]
    fn a_held_setting_takes_effect_as_one_row(
        levels: Option<Value>,
        held: &str,
        name: Option<&str>,
    ) {
        let levels = levels.map(declared);
        let rows = ThinkingRow::offered(levels.as_ref());
        let row = ThinkingRow::effective(&rows, held.parse().unwrap(), levels.as_ref());
        assert_eq!(row.map(|row| row.name), name);
    }

    #[test_case(Some(low_and_high()), "high", &["off", "low", "high"] ; "a_level_of_the_model")]
    #[test_case(Some(low_and_high()), "max", &["off", "low", "high", "max (sent as high)"] ; "a_level_the_model_lacks")]
    #[test_case(Some(never_off()), "off", &["low", "high", "off (sent as low)"] ; "off_where_it_cannot_be_turned_off")]
    #[test_case(Some(on_or_off()), "8192", &["off", "adaptive", "8192 (sent as adaptive)"] ; "a_budget_without_levels")]
    #[test_case(Some(one_token_count()), "8192", &["off", "max (32000 tokens)", "8192"] ; "a_budget_as_typed")]
    #[test_case(Some(one_token_count()), "90000", &["off", "max (32000 tokens)", "90000 (sent as 32000 tokens)"] ; "a_budget_over_the_most")]
    #[test_case(None, "max", &THINKING_OPTIONS ; "undeclared")]
    fn a_held_setting_is_always_a_choice(levels: Option<Value>, held: &str, labels: &[&str]) {
        let held = held.parse().unwrap();
        let choices = ThinkingRow::choices(levels.map(declared).as_ref(), held);
        assert!(choices.iter().any(|(setting, _)| *setting == held));
        let shown: Vec<_> = choices.iter().map(|(_, label)| label.as_str()).collect();
        assert_eq!(shown, labels);
    }

    #[test]
    fn thinking_clamp_to_parent() {
        use Effort::*;
        const SMALL_BUDGET: u32 = 2048;
        const LARGE_BUDGET: u32 = 16_384;

        assert_eq!(
            ThinkingConfig::Off.clamp_to(ThinkingConfig::Effort(Max)),
            ThinkingConfig::Off
        );
        assert_eq!(
            ThinkingConfig::Effort(Max).clamp_to(ThinkingConfig::Off),
            ThinkingConfig::Off
        );
        assert_eq!(
            ThinkingConfig::Adaptive.clamp_to(ThinkingConfig::Off),
            ThinkingConfig::Off
        );
        assert_eq!(
            ThinkingConfig::Adaptive.clamp_to(ThinkingConfig::Effort(Max)),
            ThinkingConfig::Effort(Max)
        );
        assert_eq!(
            ThinkingConfig::Adaptive.clamp_to(ThinkingConfig::Adaptive),
            ThinkingConfig::Adaptive
        );
        assert_eq!(
            ThinkingConfig::Effort(Minimal).clamp_to(ThinkingConfig::Adaptive),
            ThinkingConfig::Effort(Minimal)
        );
        assert_eq!(
            ThinkingConfig::Effort(Max).clamp_to(ThinkingConfig::Adaptive),
            ThinkingConfig::Effort(Max)
        );
        assert_eq!(
            ThinkingConfig::Budget(SMALL_BUDGET).clamp_to(ThinkingConfig::Adaptive),
            ThinkingConfig::Budget(SMALL_BUDGET)
        );
        assert_eq!(
            ThinkingConfig::Effort(Low).clamp_to(ThinkingConfig::Effort(Max)),
            ThinkingConfig::Effort(Low)
        );
        assert_eq!(
            ThinkingConfig::Effort(Max).clamp_to(ThinkingConfig::Effort(Low)),
            ThinkingConfig::Effort(Low)
        );
        assert_eq!(
            ThinkingConfig::Budget(SMALL_BUDGET).clamp_to(ThinkingConfig::Budget(LARGE_BUDGET)),
            ThinkingConfig::Budget(SMALL_BUDGET)
        );
        assert_eq!(
            ThinkingConfig::Budget(LARGE_BUDGET).clamp_to(ThinkingConfig::Budget(SMALL_BUDGET)),
            ThinkingConfig::Budget(SMALL_BUDGET)
        );
        assert_eq!(
            ThinkingConfig::Effort(Minimal).clamp_to(ThinkingConfig::Budget(LARGE_BUDGET)),
            ThinkingConfig::Effort(Minimal)
        );
        assert_eq!(
            ThinkingConfig::Effort(Max).clamp_to(ThinkingConfig::Budget(SMALL_BUDGET)),
            ThinkingConfig::Budget(SMALL_BUDGET)
        );
        assert_eq!(
            ThinkingConfig::Budget(SMALL_BUDGET).clamp_to(ThinkingConfig::Effort(High)),
            ThinkingConfig::Budget(SMALL_BUDGET)
        );
        assert_eq!(
            ThinkingConfig::Budget(LARGE_BUDGET).clamp_to(ThinkingConfig::Effort(Minimal)),
            ThinkingConfig::Effort(Minimal)
        );
    }

    #[test_case(None => ThinkingConfig::Off ; "none_is_off")]
    #[test_case(Some(StoredThinking::Adaptive) => ThinkingConfig::Adaptive ; "some_converts")]
    fn optional_stored_thinking_into_config(stored: Option<StoredThinking>) -> ThinkingConfig {
        ThinkingConfig::from(stored)
    }
}
