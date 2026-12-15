//! Configurable relay server settings for `slfdb-net-iroh`.
//!
//! Supports independently toggling the eta-network official relay, iroh's official
//! production relays, and an arbitrary number of user-defined custom relay URLs.
//! When every relay is disabled, resolves to `RelayMode::Disabled` for air-gapped LAN operation.

use std::str::FromStr;
use std::sync::Arc;

use iroh::{RelayConfig, RelayMap, RelayMode, RelayUrl};
use serde::{Deserialize, Serialize};

use crate::IrohNetError;

/// Built-in eta-network official relay server URL.
pub const ETA_OFFICIAL_RELAY_URL: &str = "https://relay.eta.0xfe.tech";

/// A user-configured custom relay entry with an independent on/off switch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomRelayEntry {
    pub url: String,
    pub enabled: bool,
}

impl CustomRelayEntry {
    pub fn new(url: impl Into<String>, enabled: bool) -> Self {
        Self {
            url: url.into(),
            enabled,
        }
    }
}

/// Independent relay switches for building an iroh `RelayMode`.
///
/// Default configuration enables both the eta-network official relay and iroh's
/// official production relays, with zero custom relays.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelaySettings {
    /// Enable the built-in eta-network official relay (`https://relay.eta.0xfe.tech`).
    pub eta_official: bool,
    /// Enable iroh's built-in official production relays.
    pub iroh_official: bool,
    /// Zero or more user-supplied custom relays, each independently toggleable.
    pub custom_relays: Vec<CustomRelayEntry>,
}

impl Default for RelaySettings {
    fn default() -> Self {
        Self {
            eta_official: true,
            iroh_official: true,
            custom_relays: Vec::new(),
        }
    }
}

impl RelaySettings {
    /// Disable all relays (pure LAN / offline mode -> `RelayMode::Disabled`).
    pub fn disabled() -> Self {
        Self {
            eta_official: false,
            iroh_official: false,
            custom_relays: Vec::new(),
        }
    }

    /// Enable only the eta-network official relay (`https://relay.eta.0xfe.tech`).
    pub fn eta_only() -> Self {
        Self {
            eta_official: true,
            iroh_official: false,
            custom_relays: Vec::new(),
        }
    }

    /// Enable only the provided custom relay URLs.
    pub fn custom_only<I, S>(urls: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            eta_official: false,
            iroh_official: false,
            custom_relays: urls
                .into_iter()
                .map(|u| CustomRelayEntry::new(u, true))
                .collect(),
        }
    }

    pub fn with_eta_official(mut self, enabled: bool) -> Self {
        self.eta_official = enabled;
        self
    }

    pub fn with_iroh_official(mut self, enabled: bool) -> Self {
        self.iroh_official = enabled;
        self
    }

    pub fn with_custom_relay(mut self, url: impl Into<String>, enabled: bool) -> Self {
        self.custom_relays.push(CustomRelayEntry::new(url, enabled));
        self
    }

    /// Assemble an `iroh::RelayMode` from all enabled relay entries.
    ///
    /// Returns `RelayMode::Disabled` if no relays are enabled, otherwise
    /// `RelayMode::Custom(RelayMap)` containing the union of all enabled relays.
    pub fn build_relay_mode(&self) -> Result<RelayMode, IrohNetError> {
        let map = RelayMap::empty();

        if self.eta_official {
            let url = RelayUrl::from_str(ETA_OFFICIAL_RELAY_URL)
                .map_err(|e| IrohNetError::InvalidRelayUrl(format!("{ETA_OFFICIAL_RELAY_URL}: {e}")))?;
            map.insert(url.clone(), Arc::new(RelayConfig::from(url)));
        }

        if self.iroh_official {
            let official = iroh::defaults::prod::default_relay_map();
            map.extend(&official);
        }

        for entry in &self.custom_relays {
            if !entry.enabled {
                continue;
            }
            let url = RelayUrl::from_str(entry.url.trim())
                .map_err(|e| IrohNetError::InvalidRelayUrl(format!("{}: {e}", entry.url)))?;
            map.insert(url.clone(), Arc::new(RelayConfig::from(url)));
        }

        if map.is_empty() {
            Ok(RelayMode::Disabled)
        } else {
            Ok(RelayMode::Custom(map))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_default_enables_eta_and_iroh_official() {
        let settings = RelaySettings::default();
        assert!(settings.eta_official);
        assert!(settings.iroh_official);
        assert!(settings.custom_relays.is_empty());

        let mode = settings.build_relay_mode().unwrap();
        let RelayMode::Custom(map) = mode else {
            panic!("expected RelayMode::Custom, got {mode:?}");
        };
        let eta_url = RelayUrl::from_str(ETA_OFFICIAL_RELAY_URL).unwrap();
        assert!(map.contains(&eta_url));

        let prod = iroh::defaults::prod::default_relay_map();
        for url in prod.urls::<Vec<_>>() {
            assert!(map.contains(&url), "missing official iroh relay {url}");
        }
        assert_eq!(map.len(), prod.len() + 1);
    }

    #[test]
    fn relay_eta_only_contains_only_eta_official() {
        let mode = RelaySettings::eta_only().build_relay_mode().unwrap();
        let RelayMode::Custom(map) = mode else {
            panic!("expected RelayMode::Custom, got {mode:?}");
        };
        let eta_url = RelayUrl::from_str(ETA_OFFICIAL_RELAY_URL).unwrap();
        assert_eq!(map.len(), 1);
        assert!(map.contains(&eta_url));
    }

    #[test]
    fn relay_custom_only_respects_per_entry_switches() {
        let settings = RelaySettings::disabled()
            .with_custom_relay("https://relay-a.example.com", true)
            .with_custom_relay("https://relay-b.example.com", false)
            .with_custom_relay("not-a-valid-url-but-disabled", false)
            .with_custom_relay("https://relay-c.example.com", true);

        let mode = settings.build_relay_mode().unwrap();
        let RelayMode::Custom(map) = mode else {
            panic!("expected RelayMode::Custom, got {mode:?}");
        };
        assert_eq!(map.len(), 2);
        assert!(map.contains(&RelayUrl::from_str("https://relay-a.example.com").unwrap()));
        assert!(map.contains(&RelayUrl::from_str("https://relay-c.example.com").unwrap()));
        assert!(!map.contains(&RelayUrl::from_str("https://relay-b.example.com").unwrap()));
    }

    #[test]
    fn relay_all_disabled_returns_relay_mode_disabled() {
        let mode = RelaySettings::disabled().build_relay_mode().unwrap();
        assert!(matches!(mode, RelayMode::Disabled));

        let custom_all_off = RelaySettings::disabled()
            .with_custom_relay("https://relay-x.example.com", false)
            .build_relay_mode()
            .unwrap();
        assert!(matches!(custom_all_off, RelayMode::Disabled));
    }

    #[test]
    fn relay_invalid_enabled_custom_url_errors() {
        let err = RelaySettings::disabled()
            .with_custom_relay("://not-a-url", true)
            .build_relay_mode()
            .unwrap_err();
        assert!(matches!(err, IrohNetError::InvalidRelayUrl(_)));
    }
}
