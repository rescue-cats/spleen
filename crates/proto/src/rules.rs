//! Envoy-ecosystem YAML descriptor rule parser & compiled immutable lookup tree (ADR-0008).
//!
//! Supports both standard single-domain Envoy RLS YAML:
//! ```yaml
//! domain: api
//! descriptors:
//!   - key: api_key
//!     rate_limit:
//!       unit: second
//!       requests_per_unit: 10
//! ```
//! and multi-domain bundles:
//! ```yaml
//! domains:
//!   - domain: api
//!     descriptors: [...]
//! ```
//!
//! Hot-path matching (`RuleSet::match_descriptor`) and canonical key streaming
//! (`visit_canonical_key_parts`) perform **zero heap allocations**.

use crate::envoy::{RateLimitDescriptor, RateLimitUnit, ResponseUnit};
use core::fmt;
use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;

/// Rate-limiting algorithm selected by a YAML descriptor rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RuleAlgorithm {
    #[default]
    Gcra,
    SlidingWindow,
}

/// Supported Envoy rate-limit time units.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleUnit {
    Second,
    Minute,
    Hour,
    Day,
}

impl RuleUnit {
    /// Period duration in milliseconds.
    #[inline]
    pub const fn period_ms(self) -> u32 {
        match self {
            Self::Second => 1_000,
            Self::Minute => 60_000,
            Self::Hour => 3_600_000,
            Self::Day => 86_400_000,
        }
    }

    /// Converts to Envoy `RateLimitResponse::RateLimit::Unit`.
    #[inline]
    pub const fn to_response_unit(self) -> ResponseUnit {
        match self {
            Self::Second => ResponseUnit::Second,
            Self::Minute => ResponseUnit::Minute,
            Self::Hour => ResponseUnit::Hour,
            Self::Day => ResponseUnit::Day,
        }
    }

    /// Converts an Envoy `RateLimitUnit` override into a `RuleUnit`.
    #[inline]
    pub const fn from_proto_unit(unit: RateLimitUnit) -> Option<Self> {
        match unit {
            RateLimitUnit::Second => Some(Self::Second),
            RateLimitUnit::Minute => Some(Self::Minute),
            RateLimitUnit::Hour => Some(Self::Hour),
            RateLimitUnit::Day => Some(Self::Day),
            _ => None,
        }
    }
}

/// Effective policy attached to a descriptor node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuleLimit {
    pub requests_per_unit: u32,
    pub unit: RuleUnit,
    pub burst: u32,
    pub algorithm: RuleAlgorithm,
    pub shadow_mode: bool,
}

/// Zero-allocation result of matching an incoming `RateLimitDescriptor` against a compiled `RuleSet`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MatchedRule<'a> {
    pub limit: RuleLimit,
    /// Optional rule name borrowed directly from the compiled `RuleSet` (`""` when unnamed).
    pub name: &'a str,
}

/// Validation or YAML parsing error while loading rules.
#[derive(Debug)]
pub enum RuleConfigError {
    Io(std::io::Error),
    Yaml(serde_yaml::Error),
    Validation(String),
}

impl fmt::Display for RuleConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "failed to read rules config: {e}"),
            Self::Yaml(e) => write!(f, "invalid rules YAML: {e}"),
            Self::Validation(msg) => write!(f, "invalid rules configuration: {msg}"),
        }
    }
}

impl std::error::Error for RuleConfigError {}

/// Compiled immutable rule set ready for lock-free publication via `ArcSwap`.
#[derive(Debug, Clone, Default)]
pub struct RuleSet {
    domains: HashMap<Box<str>, DescriptorTable>,
}

#[derive(Debug, Clone, Default)]
struct DescriptorTable {
    /// Nested `key -> value -> node` map enables zero-allocation `&str` lookups on the hot path.
    exact: HashMap<Box<str>, HashMap<Box<str>, DescriptorNode>>,
    wildcard: HashMap<Box<str>, DescriptorNode>,
}

#[derive(Debug, Clone)]
struct DescriptorNode {
    limit: Option<RuleLimit>,
    name: Box<str>,
    children: DescriptorTable,
}

impl RuleSet {
    /// Parses and compiles a YAML rules string into an immutable `RuleSet`.
    pub fn from_yaml_str(yaml: &str) -> Result<Self, RuleConfigError> {
        let raw: RawRulesFile = serde_yaml::from_str(yaml).map_err(RuleConfigError::Yaml)?;
        let domain_cfgs = match raw {
            RawRulesFile::Single(d) => vec![d],
            RawRulesFile::Multi { domains } => domains,
        };

        let mut domains = HashMap::with_capacity(domain_cfgs.len());
        for d in domain_cfgs {
            if d.domain.is_empty() {
                return Err(RuleConfigError::Validation(
                    "domain name must not be empty".to_string(),
                ));
            }
            let table = compile_descriptors(&d.descriptors)?;
            domains.insert(d.domain.into_boxed_str(), table);
        }

        Ok(Self { domains })
    }

    /// Loads and compiles a YAML rules file from disk.
    pub fn from_yaml_file(path: &Path) -> Result<Self, RuleConfigError> {
        let content = std::fs::read_to_string(path).map_err(RuleConfigError::Io)?;
        Self::from_yaml_str(&content)
    }

    /// Returns the number of configured domains.
    #[inline]
    pub fn domain_count(&self) -> usize {
        self.domains.len()
    }

    /// Resolves `descriptor` within `domain` with **zero heap allocations**, honoring any inline
    /// Envoy `RateLimitOverride`.
    ///
    /// Returns `None` if no descriptor rule (and no inline override) matches.
    #[inline]
    pub fn match_descriptor<'a>(
        &'a self,
        domain: &str,
        descriptor: &RateLimitDescriptor,
    ) -> Option<MatchedRule<'a>> {
        if descriptor.entries.is_empty() {
            return None;
        }

        // Check if an inline Envoy `RateLimitOverride` was supplied on the descriptor.
        let inline_override = descriptor.limit.as_ref().and_then(|ov| {
            let proto_unit = RateLimitUnit::try_from(ov.unit).ok()?;
            let unit = RuleUnit::from_proto_unit(proto_unit)?;
            if ov.requests_per_unit == 0 {
                return None;
            }
            Some(RuleLimit {
                requests_per_unit: ov.requests_per_unit,
                unit,
                burst: ov.requests_per_unit,
                algorithm: RuleAlgorithm::Gcra,
                shadow_mode: false,
            })
        });

        let mut table = self.domains.get(domain);
        let mut matched_node: Option<&'a DescriptorNode> = None;

        for entry in &descriptor.entries {
            let Some(cur_table) = table else {
                matched_node = None;
                break;
            };
            let next = cur_table
                .exact
                .get(entry.key.as_str())
                .and_then(|vals| vals.get(entry.value.as_str()))
                .or_else(|| cur_table.wildcard.get(entry.key.as_str()));
            if let Some(node) = next {
                matched_node = Some(node);
                table = Some(&node.children);
            } else {
                matched_node = None;
                break;
            }
        }

        if let Some(ov) = inline_override {
            let (algorithm, shadow_mode, name) = matched_node
                .and_then(|n| n.limit.map(|l| (l.algorithm, l.shadow_mode, &*n.name)))
                .unwrap_or((RuleAlgorithm::Gcra, false, ""));
            return Some(MatchedRule {
                limit: RuleLimit {
                    requests_per_unit: ov.requests_per_unit,
                    unit: ov.unit,
                    burst: ov.requests_per_unit,
                    algorithm,
                    shadow_mode,
                },
                name,
            });
        }

        let node = matched_node?;
        let limit = node.limit?;
        Some(MatchedRule {
            limit,
            name: &node.name,
        })
    }
}

/// Feeds the canonical Envoy descriptor key byte sequence (`domain|k1=v1|k2=v2...`) into `visit`
/// with **zero heap allocations**, enabling direct streaming 64-bit `XXH3` hashing.
#[inline]
pub fn visit_canonical_key_parts<F: FnMut(&[u8])>(
    domain: &str,
    descriptor: &RateLimitDescriptor,
    mut visit: F,
) {
    visit(domain.as_bytes());
    for e in &descriptor.entries {
        visit(b"|");
        visit(e.key.as_bytes());
        visit(b"=");
        visit(e.value.as_bytes());
    }
}

/// Allocates the canonical key string (`domain|k1=v1|k2=v2...`) for diagnostics and tests.
pub fn format_canonical_key(domain: &str, descriptor: &RateLimitDescriptor) -> String {
    let mut cap = domain.len();
    for e in &descriptor.entries {
        cap += 2 + e.key.len() + e.value.len();
    }
    let mut key = String::with_capacity(cap);
    key.push_str(domain);
    for e in &descriptor.entries {
        key.push('|');
        key.push_str(&e.key);
        key.push('=');
        key.push_str(&e.value);
    }
    key
}

// =============================================================================
// Serde YAML Deserialization Models
// =============================================================================

#[derive(Deserialize)]
#[serde(untagged)]
enum RawRulesFile {
    Multi { domains: Vec<RawDomainConfig> },
    Single(RawDomainConfig),
}

#[derive(Deserialize)]
struct RawDomainConfig {
    domain: String,
    #[serde(default)]
    descriptors: Vec<RawDescriptor>,
}

#[derive(Deserialize)]
struct RawDescriptor {
    key: String,
    #[serde(default)]
    value: Option<String>,
    #[serde(default)]
    rate_limit: Option<RawRateLimit>,
    #[serde(default)]
    shadow_mode: bool,
    #[serde(default)]
    descriptors: Vec<RawDescriptor>,
}

#[derive(Deserialize)]
struct RawRateLimit {
    unit: String,
    requests_per_unit: u32,
    #[serde(default)]
    burst: Option<u32>,
    #[serde(default)]
    algorithm: Option<String>,
    #[serde(default)]
    name: Option<String>,
}

fn compile_descriptors(raws: &[RawDescriptor]) -> Result<DescriptorTable, RuleConfigError> {
    let mut table = DescriptorTable::default();
    for raw in raws {
        if raw.key.is_empty() {
            return Err(RuleConfigError::Validation(
                "descriptor key must not be empty".to_string(),
            ));
        }

        let (limit, name) = match &raw.rate_limit {
            Some(rl) => {
                if rl.requests_per_unit == 0 {
                    return Err(RuleConfigError::Validation(format!(
                        "requests_per_unit must be > 0 for key '{}'",
                        raw.key
                    )));
                }
                let unit = parse_unit(&rl.unit)?;
                let algorithm = parse_algorithm(rl.algorithm.as_deref())?;
                let burst = rl.burst.unwrap_or(rl.requests_per_unit).max(1);
                let limit = RuleLimit {
                    requests_per_unit: rl.requests_per_unit,
                    unit,
                    burst,
                    algorithm,
                    shadow_mode: raw.shadow_mode,
                };
                (
                    Some(limit),
                    rl.name.clone().unwrap_or_default().into_boxed_str(),
                )
            }
            None => (None, Box::from("")),
        };

        let children = compile_descriptors(&raw.descriptors)?;
        let node = DescriptorNode {
            limit,
            name,
            children,
        };

        if let Some(val) = &raw.value {
            table
                .exact
                .entry(raw.key.clone().into_boxed_str())
                .or_default()
                .insert(val.clone().into_boxed_str(), node);
        } else {
            table
                .wildcard
                .insert(raw.key.clone().into_boxed_str(), node);
        }
    }
    Ok(table)
}

fn parse_unit(s: &str) -> Result<RuleUnit, RuleConfigError> {
    match s.to_ascii_lowercase().as_str() {
        "second" | "sec" | "s" => Ok(RuleUnit::Second),
        "minute" | "min" | "m" => Ok(RuleUnit::Minute),
        "hour" | "hr" | "h" => Ok(RuleUnit::Hour),
        "day" | "d" => Ok(RuleUnit::Day),
        other => Err(RuleConfigError::Validation(format!(
            "unsupported rate_limit unit '{other}' (expected second, minute, hour, or day)"
        ))),
    }
}

fn parse_algorithm(s: Option<&str>) -> Result<RuleAlgorithm, RuleConfigError> {
    match s.map(str::to_ascii_lowercase).as_deref() {
        None | Some("gcra") => Ok(RuleAlgorithm::Gcra),
        Some("sliding_window" | "sliding-window" | "sw") => Ok(RuleAlgorithm::SlidingWindow),
        Some(other) => Err(RuleConfigError::Validation(format!(
            "unsupported algorithm '{other}' (expected gcra or sliding_window)"
        ))),
    }
}
