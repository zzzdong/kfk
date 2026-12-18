mod loader;
mod model;

pub use loader::*;
pub use model::*;

use crate::cli::args::KafkaConnectionArgs;

/// Choose the effective security protocol.
///
/// An explicitly requested protocol always wins. Otherwise the protocol is
/// upgraded automatically from the provided SASL/TLS configuration.
pub fn effective_security_protocol(
    requested: Option<SecurityProtocolType>,
    has_sasl: bool,
    has_tls: bool,
) -> SecurityProtocolType {
    match requested {
        Some(protocol) => protocol,
        None => match (has_sasl, has_tls) {
            (true, true) => SecurityProtocolType::SaslSsl,
            (true, false) => SecurityProtocolType::SaslPlaintext,
            (false, true) => SecurityProtocolType::Ssl,
            (false, false) => SecurityProtocolType::Plaintext,
        },
    }
}

/// Get a cluster config, either from config file or from ad-hoc --brokers flag
pub fn resolve_cluster(
    cluster_name: Option<&str>,
    brokers_override: Option<&str>,
    connection: &KafkaConnectionArgs,
    security_protocol: Option<&SecurityProtocolType>,
) -> Result<(String, ClusterConfig), String> {
    // 1. --brokers always creates an ad-hoc cluster.
    if let Some(brokers_str) = brokers_override {
        let broker_list = parse_broker_list(brokers_str);
        return Ok((
            "adhoc".to_string(),
            build_adhoc_config(broker_list, connection, security_protocol.cloned()),
        ));
    }

    // 2. KFK_BROKERS applies when no explicit cluster/config file is present.
    if cluster_name.is_none()
        && !config_path().exists()
        && let Ok(brokers_str) = std::env::var("KFK_BROKERS")
        && !brokers_str.trim().is_empty()
    {
        let broker_list = parse_broker_list(&brokers_str);
        return Ok((
            "env".to_string(),
            build_adhoc_config(broker_list, connection, security_protocol.cloned()),
        ));
    }

    // 3. Load from the config file and apply explicit CLI overrides.
    let name = cluster_name.unwrap_or("");
    let (name, mut cluster) = get_cluster(name)?;
    apply_connection_overrides(&mut cluster, connection, security_protocol.cloned());
    Ok((name, cluster))
}

fn parse_broker_list(brokers: &str) -> Vec<String> {
    let broker_list: Vec<String> = brokers
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if broker_list.is_empty() {
        vec!["127.0.0.1:9092".to_string()]
    } else {
        broker_list
    }
}

fn build_adhoc_config(
    brokers: Vec<String>,
    connection: &KafkaConnectionArgs,
    requested_protocol: Option<SecurityProtocolType>,
) -> ClusterConfig {
    let sasl = connection.build_sasl_config();
    let tls = connection.build_tls_config();
    let protocol = effective_security_protocol(requested_protocol, sasl.is_some(), tls.is_some());
    ClusterConfig {
        brokers,
        security_protocol: protocol,
        sasl,
        tls,
    }
}

/// Apply CLI connection flags on top of a saved cluster config.
fn apply_connection_overrides(
    cluster: &mut ClusterConfig,
    connection: &KafkaConnectionArgs,
    requested_protocol: Option<SecurityProtocolType>,
) {
    let sasl_override = connection.build_sasl_config();
    let tls_override = connection.build_tls_config();
    let sasl_overridden = sasl_override.is_some();
    let tls_overridden = tls_override.is_some();

    if let Some(sasl) = sasl_override {
        cluster.sasl = Some(sasl);
    }
    if let Some(tls) = tls_override {
        let existing = cluster.tls.clone().unwrap_or_default();
        cluster.tls = Some(TlsConfig {
            domain: tls.domain.or(existing.domain),
            ca_file: tls.ca_file.or(existing.ca_file),
            cert_file: tls.cert_file.or(existing.cert_file),
            key_file: tls.key_file.or(existing.key_file),
        });
    }

    if let Some(protocol) = requested_protocol {
        cluster.security_protocol = protocol;
        return;
    }

    if sasl_overridden || tls_overridden {
        let has_tls = tls_overridden
            || matches!(
                cluster.security_protocol,
                SecurityProtocolType::Ssl | SecurityProtocolType::SaslSsl
            );
        cluster.security_protocol = effective_security_protocol(None, cluster.sasl.is_some(), has_tls);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn protocol_auto_upgrade() {
        assert_eq!(
            effective_security_protocol(None, false, false),
            SecurityProtocolType::Plaintext
        );
        assert_eq!(
            effective_security_protocol(None, true, false),
            SecurityProtocolType::SaslPlaintext
        );
        assert_eq!(
            effective_security_protocol(None, false, true),
            SecurityProtocolType::Ssl
        );
        assert_eq!(
            effective_security_protocol(None, true, true),
            SecurityProtocolType::SaslSsl
        );
        assert_eq!(
            effective_security_protocol(Some(SecurityProtocolType::Plaintext), true, true),
            SecurityProtocolType::Plaintext
        );
    }
}
