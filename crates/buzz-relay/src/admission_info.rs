//! Public connection guidance, configured by the operator rather than request headers.
use crate::config::ConfigError;
use serde::Serialize;
use url::Url;

/// Optional public guidance shared by all clients of this deployment.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ConnectionInfo {
    /// Public secure relay door; never the internal community identity.
    pub relay_url: Option<String>,
    /// Public HTTPS application screen, independent of a particular client.
    pub application_url: Option<String>,
    /// Public administrator contact (HTTPS or mailto).
    pub admin_contact: Option<String>,
}

fn public_host(url: &Url) -> bool {
    url.host_str().is_some_and(|host| {
        let host = host.trim_end_matches('.');
        host != "localhost"
            && !host.ends_with(".localhost")
            && !host.ends_with(".svc")
            && !host.ends_with(".svc.cluster.local")
            && !host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback() || ip.is_unspecified())
    })
}

fn public_link(value: &str, name: &str, contact: bool) -> Result<Option<String>, ConfigError> {
    let value = value.trim();
    if value.is_empty() {
        return Ok(None);
    }
    let invalid = || {
        ConfigError::InvalidValue(format!(
            "{name} must be a public HTTPS URL{} without credentials, query or fragment",
            if contact { " or mailto address" } else { "" }
        ))
    };
    let url = Url::parse(value).map_err(|_| invalid())?;
    let web = url.scheme() == "https"
        && public_host(&url)
        && url.username().is_empty()
        && url.password().is_none();
    let email = contact
        && url.scheme() == "mailto"
        && url.path().contains('@')
        && !url.path().contains(['\r', '\n', ',', ';', '%']);
    if value.len() > 2048
        || value.chars().any(char::is_control)
        || url.query().is_some()
        || url.fragment().is_some()
        || !(web || email)
    {
        return Err(invalid());
    }
    Ok(Some(url.to_string()))
}

impl ConnectionInfo {
    /// Validate optional settings. Relay aliases have already passed the original door parser.
    pub fn from_values(
        relay: &str,
        aliases: &str,
        application: &str,
        contact: &str,
    ) -> Result<Self, ConfigError> {
        let relay_url = aliases
            .split(',')
            .chain(std::iter::once(relay))
            .map(str::trim)
            .filter_map(|s| Url::parse(s).ok())
            .find(|u| {
                u.scheme() == "wss"
                    && public_host(u)
                    && u.username().is_empty()
                    && u.password().is_none()
                    && u.query().is_none()
                    && u.fragment().is_none()
            })
            .map(|u| u.to_string().trim_end_matches('/').to_owned());
        Ok(Self {
            relay_url,
            application_url: public_link(application, "BUZZ_ADMISSION_PUBLIC_URL", false)?,
            admin_contact: public_link(contact, "BUZZ_ADMISSION_CONTACT", true)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn public_guidance_uses_configured_door_and_keeps_unset_values_explicit() {
        let info = ConnectionInfo::from_values(
            "ws://buzz-relay.ai.svc.cluster.local:3000",
            "wss://buzz.example",
            "",
            "",
        )
        .expect("valid");
        assert_eq!(info.relay_url.as_deref(), Some("wss://buzz.example"));
        assert!(info.application_url.is_none());
        assert!(info.admin_contact.is_none());
        let info = ConnectionInfo::from_values(
            "ws://localhost:3000",
            "",
            "https://join.example/join.html",
            "mailto:admin@example.com",
        )
        .expect("valid");
        assert!(info.relay_url.is_none());
        assert_eq!(
            info.admin_contact.as_deref(),
            Some("mailto:admin@example.com")
        );
    }
    #[test]
    fn unsafe_guidance_is_a_startup_error() {
        for bad in [
            "javascript:alert(1)",
            "http://join.example",
            "https://u:p@join.example/",
            "https://join.example/?secret=x",
            "https://join.example/#token",
            "https://localhost/",
            "https://relay.ai.svc.cluster.local/",
            "https://127.0.0.1/",
            "https://[::1]/",
        ] {
            assert!(
                ConnectionInfo::from_values("wss://relay.example", "", bad, "").is_err(),
                "{bad}"
            );
        }
        for bad in [
            "javascript:alert(1)",
            "mailto:admin@example.com?body=secret",
            "mailto:admin@example.com%0d%0aevil",
            "mailto:a@example.com,b@example.com",
        ] {
            assert!(
                ConnectionInfo::from_values("wss://relay.example", "", "", bad).is_err(),
                "{bad}"
            );
        }
    }
}
