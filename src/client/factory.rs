use std::time::Duration;

use kafka_client::{
    AutoOffsetReset, Client, ClientBuilder, ConsumerConfig, KerberosCredentials,
    SaslMechanismType, TlsConfig,
};

use crate::config::{ClusterConfig, SaslMechanism, SecurityProtocolType};

use super::{CliError, CliResult};

/// Create Client from cluster config
pub async fn create_client(config: &ClusterConfig) -> CliResult<Client> {
    let builder = Client::builder(config.brokers.clone())
        .with_client_id("kfk-cli")
        .with_metadata_ttl(Duration::from_secs(30));

    let builder = config.apply_to_builder(builder)?;

    builder
        .build()
        .await
        .map_err(|e| CliError::connection(format!("Failed to connect: {e}")))
}

impl ClusterConfig {
    /// Apply this cluster's security configuration to a [`ClientBuilder`].
    pub fn apply_to_builder(&self, builder: ClientBuilder) -> CliResult<ClientBuilder> {
        Ok(match &self.security_protocol {
            SecurityProtocolType::Plaintext => builder.with_plaintext(),
            SecurityProtocolType::Ssl => {
                let tls_cfg = build_kafka_tls_config(&self.tls, &self.brokers)?;
                builder.with_tls_config(tls_cfg)
            }
            SecurityProtocolType::SaslPlaintext => {
                let sasl = require_sasl_config(&self.sasl)?;
                if sasl.mechanism == SaslMechanism::Gssapi {
                    let creds = build_kerberos_credentials(sasl)?;
                    let mut builder = builder.with_kerberos(creds);
                    if let Some(kdc) = &sasl.kdc_host {
                        builder = builder.with_kdc(kdc.clone(), sasl.kdc_port.unwrap_or(88));
                    }
                    if let Some(hostname) = &sasl.broker_hostname {
                        builder = builder.with_broker_hostname(hostname.clone());
                    }
                    builder
                } else {
                    let (mechanism, username, password) = require_sasl_creds(sasl)?;
                    // The user explicitly selected SASL_PLAINTEXT; keep kfk's
                    // historical behavior of allowing PLAIN on trusted,
                    // unencrypted networks.
                    builder
                        .with_sasl(mechanism, username, password)
                        .allow_plaintext_sasl()
                }
            }
            SecurityProtocolType::SaslSsl => {
                let tls_cfg = build_kafka_tls_config(&self.tls, &self.brokers)?;
                let sasl = require_sasl_config(&self.sasl)?;
                if sasl.mechanism == SaslMechanism::Gssapi {
                    let creds = build_kerberos_credentials(sasl)?;
                    let mut builder = builder.with_kerberos_tls(tls_cfg, creds);
                    if let Some(kdc) = &sasl.kdc_host {
                        builder = builder.with_kdc(kdc.clone(), sasl.kdc_port.unwrap_or(88));
                    }
                    if let Some(hostname) = &sasl.broker_hostname {
                        builder = builder.with_broker_hostname(hostname.clone());
                    }
                    builder
                } else {
                    let (mechanism, username, password) = require_sasl_creds(sasl)?;
                    builder.with_sasl_tls(tls_cfg, mechanism, username, password)
                }
            }
        })
    }
}

/// Create a consumer with given group_id and offset strategy.
/// When `group_id` is empty, creates a direct-mode consumer (no consumer group).
pub async fn create_consumer(
    client: &Client,
    group_id: &str,
    offset: AutoOffsetReset,
) -> CliResult<kafka_client::Consumer> {
    let mut config = ConsumerConfig::new()
        .with_auto_commit(true)
        .with_auto_commit_interval(Duration::from_millis(5000))
        .with_auto_offset_reset(offset)
        .with_min_bytes(1)
        .with_max_bytes(10 * 1024 * 1024)
        .with_partition_max_bytes(1024 * 1024)
        .with_max_wait(Duration::from_millis(1000))
        .with_session_timeout(Duration::from_millis(45000))
        .with_rebalance_timeout(Duration::from_millis(60000))
        .with_heartbeat_interval(Duration::from_millis(3000))
        .with_assignment_strategy(kafka_client::PartitionAssignmentStrategy::Range);

    if !group_id.is_empty() {
        config = config.with_group_id(group_id.to_string());
    }

    client
        .consumer(config)
        .map_err(|e| format!("Failed to create consumer: {e}").into())
}

/// Map our config TLS to kafka_client TlsConfig.
///
/// The TLS domain comes from an explicit configuration (`--tls-domain` or the
/// saved `tls.domain`) or is derived from the first broker host. It is never
/// hard-coded to `"localhost"`.
fn build_kafka_tls_config(
    tls: &Option<crate::config::TlsConfig>,
    brokers: &[String],
) -> CliResult<TlsConfig> {
    let explicit_domain = tls
        .as_ref()
        .and_then(|cfg| cfg.domain.clone())
        .map(|domain| domain.trim().to_string())
        .filter(|domain| !domain.is_empty());
    let domain = explicit_domain
        .or_else(|| brokers.first().and_then(|broker| broker_host(broker)))
        .ok_or_else(|| {
            CliError::config(
                "TLS domain could not be derived from the broker list; pass --tls-domain",
            )
        })?;
    Ok(TlsConfig {
        domain,
        ca_cert_path: tls.as_ref().and_then(|cfg| cfg.ca_file.clone()),
        client_cert_path: tls.as_ref().and_then(|cfg| cfg.cert_file.clone()),
        client_key_path: tls.as_ref().and_then(|cfg| cfg.key_file.clone()),
    })
}

/// Extract the host portion of a `host:port` / `[ipv6]:port` broker address.
pub(crate) fn broker_host(addr: &str) -> Option<String> {
    let addr = addr.trim();
    if let Some(rest) = addr.strip_prefix('[') {
        let host = rest.split(']').next()?.trim();
        return (!host.is_empty()).then(|| host.to_string());
    }
    let host = addr.rsplit_once(':').map(|(host, _)| host).unwrap_or(addr);
    let host = host.trim();
    (!host.is_empty()).then(|| host.to_string())
}

/// Extract SASL credentials or return an error
fn require_sasl_config(
    sasl: &Option<crate::config::SaslConfig>,
) -> Result<&crate::config::SaslConfig, CliError> {
    sasl.as_ref().ok_or_else(|| {
        CliError::config(
            "SASL credentials required but not provided (--sasl-username / --sasl-password or KFK_SASL_PASSWORD)",
        )
    })
}

/// Extract SASL username/password credentials for PLAIN/SCRAM mechanisms
fn require_sasl_creds(
    sasl: &crate::config::SaslConfig,
) -> Result<(SaslMechanismType, &str, &str), CliError> {
    let mechanism = match sasl.mechanism {
        SaslMechanism::Plain => SaslMechanismType::Plain,
        SaslMechanism::ScramSha256 => SaslMechanismType::ScramSha256,
        SaslMechanism::ScramSha512 => SaslMechanismType::ScramSha512,
        SaslMechanism::Gssapi => {
            return Err(CliError::config(
                "GSSAPI mechanism should be handled via Kerberos credentials, not SASL creds",
            ));
        }
    };
    Ok((mechanism, &sasl.username, &sasl.password))
}

/// Build KerberosCredentials from SASL config for GSSAPI authentication
fn build_kerberos_credentials(
    sasl: &crate::config::SaslConfig,
) -> Result<KerberosCredentials, CliError> {
    let mut creds = KerberosCredentials::new(&sasl.username);
    if let Some(keytab) = &sasl.keytab {
        creds = creds.with_keytab(keytab);
    }
    if let Some(service_name) = &sasl.service_name {
        creds = creds.with_service_name(service_name);
    }
    if let Some(realm) = &sasl.realm {
        creds = creds.with_realm(realm);
    }
    if let Some(hostname) = &sasl.broker_hostname {
        creds = creds.with_broker_hostname(hostname);
    }
    Ok(creds)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_host_handles_hostnames_and_ipv6() {
        assert_eq!(broker_host("broker.example.com:9092").as_deref(), Some("broker.example.com"));
        assert_eq!(broker_host("127.0.0.1:9092").as_deref(), Some("127.0.0.1"));
        assert_eq!(broker_host("[::1]:9092").as_deref(), Some("::1"));
    }

    #[test]
    fn tls_config_uses_explicit_or_derived_domain() {
        let brokers = vec!["broker.example.com:9092".to_string()];
        let tls = Some(crate::config::TlsConfig {
            domain: Some("explicit.example.com".to_string()),
            ..Default::default()
        });
        let config = build_kafka_tls_config(&tls, &brokers).unwrap();
        assert_eq!(config.domain, "explicit.example.com");

        let config = build_kafka_tls_config(&None, &brokers).unwrap();
        assert_eq!(config.domain, "broker.example.com");
    }
}
