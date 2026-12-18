use crate::cli::output::OutputFormat;
use crate::config::{SaslConfig, SaslMechanism, SecurityProtocolType, TlsConfig};
use clap::{Args, Parser, Subcommand};
use std::str::FromStr;

/// Offset value for consume command.
#[derive(Clone, Debug, PartialEq)]
pub enum OffsetSpec {
    Earliest,
    Latest,
    Absolute(i64),
}

impl FromStr for OffsetSpec {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "earliest" => Ok(Self::Earliest),
            "latest" => Ok(Self::Latest),
            other => other
                .parse::<i64>()
                .ok()
                .filter(|offset| *offset >= 0)
                .map(Self::Absolute)
                .ok_or_else(|| {
                    format!("Invalid offset '{s}': expected earliest, latest, or a non-negative integer")
                }),
        }
    }
}

impl std::fmt::Display for OffsetSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Earliest => write!(f, "earliest"),
            Self::Latest => write!(f, "latest"),
            Self::Absolute(offset) => write!(f, "{offset}"),
        }
    }
}

/// Input format for produce command
#[derive(clap::ValueEnum, Clone, Debug, PartialEq)]
pub enum InputFormat {
    Text,
    Json,
}

/// Kafka CLI - a command line tool for Kafka cluster management
#[derive(Parser, Debug)]
#[command(name = "kfk", author, version, about, long_about = None)]
pub struct Cli {
    /// Broker addresses (comma separated), overrides config
    #[arg(short, long)]
    pub brokers: Option<String>,

    /// Cluster name (temporary override)
    #[arg(short, long)]
    pub cluster: Option<String>,

    /// Verbosity level (repeatable: -v, -vv, -vvv, -vvvv)
    #[arg(short, long, action = clap::ArgAction::Count)]
    pub verbose: u8,

    /// Output format (consume defaults to pretty JSON)
    #[arg(short = 'o', long, value_enum)]
    pub output: Option<OutputFormat>,

    /// Security protocol
    #[arg(long, value_enum, ignore_case = true)]
    pub security_protocol: Option<SecurityProtocolType>,

    #[command(flatten)]
    pub connection: Box<KafkaConnectionArgs>,

    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Cluster configuration management
    Config {
        #[command(subcommand)]
        action: ConfigAction,
    },

    /// List all configured clusters (shorthand)
    Configs,

    /// Cluster node operations
    Node {
        #[command(subcommand)]
        action: NodeAction,
    },

    /// List all brokers (shorthand)
    Nodes,

    /// Topic operations
    Topic {
        #[command(subcommand)]
        action: TopicAction,
    },

    /// List all topics (shorthand)
    Topics,

    /// Produce messages to a topic (reads from stdin)
    Produce(ProduceArgs),

    /// Consume messages from a topic
    Consume(ConsumeArgs),

    /// Consumer group operations
    Group {
        #[command(subcommand)]
        action: GroupAction,
    },

    /// List all consumer groups (shorthand)
    Groups,

    /// Generate shell completion script
    Completion { shell: clap_complete::Shell },

    /// Generate shell completion script (hidden, for clap_complete integration)
    #[command(hide = true)]
    Completions { shell: clap_complete::Shell },
}

#[derive(Args, Clone, Debug)]
pub struct ProduceArgs {
    /// Topic to produce to
    pub topic: String,

    /// Message key
    #[arg(long)]
    pub key: Option<String>,

    /// Target partition
    #[arg(long)]
    pub partition: Option<i32>,

    /// Headers (key:value)
    #[arg(long = "header", value_parser = parse_key_val)]
    pub headers: Vec<(String, String)>,

    /// Input format (text: one line per record; json: one JSON object per line)
    #[arg(long, value_enum, default_value_t = InputFormat::Text)]
    pub input: InputFormat,
}

#[derive(Args, Clone, Debug)]
pub struct ConsumeArgs {
    /// Topic to consume from
    pub topic: String,

    /// Consumer group ID (use "none" for direct assign, "random" to auto-generate)
    #[arg(short, long, default_value = "none")]
    pub group: String,

    /// Offset: earliest | latest | non-negative numeric offset
    #[arg(long, default_value_t = OffsetSpec::Latest)]
    pub offset: OffsetSpec,

    /// Partition to consume from (only supported with --group none)
    #[arg(long)]
    pub partition: Option<i32>,

    /// Filter by header (key:value); can be repeated
    #[arg(long = "header", value_parser = parse_key_val)]
    pub headers: Vec<(String, String)>,

    /// Number of messages to consume then exit
    #[arg(long)]
    pub tail: Option<usize>,
}

/// Unified Kafka connection arguments shared by global CLI and `add-cluster`.
///
/// Used via `#[command(flatten)]` in both [`Cli`] and [`ConfigAction::AddCluster`].
#[derive(Args, Debug, Clone)]
pub struct KafkaConnectionArgs {
    /// SASL mechanism
    #[arg(long, value_enum, ignore_case = true)]
    pub sasl_mechanism: Option<SaslMechanism>,

    /// SASL username (or Kerberos principal for GSSAPI)
    #[arg(long)]
    pub sasl_username: Option<String>,

    /// SASL password (not required for GSSAPI; falls back to KFK_SASL_PASSWORD)
    #[arg(long)]
    pub sasl_password: Option<String>,

    /// Keytab file path (for GSSAPI/Kerberos authentication)
    #[arg(long)]
    pub sasl_keytab: Option<String>,

    /// KDC host (for GSSAPI authentication)
    #[arg(long)]
    pub kdc_host: Option<String>,

    /// KDC port (for GSSAPI authentication, default: 88)
    #[arg(long, default_value_t = 88)]
    pub kdc_port: u16,

    /// Broker hostname for Kerberos service principal (for GSSAPI authentication)
    #[arg(long)]
    pub broker_hostname: Option<String>,

    /// Kerberos service name (for GSSAPI authentication, default: kafka)
    #[arg(long)]
    pub sasl_service_name: Option<String>,

    /// Kerberos realm (for GSSAPI authentication, extracted from principal if not set)
    #[arg(long)]
    pub sasl_realm: Option<String>,

    /// Enable TLS
    #[arg(long)]
    pub tls: bool,

    /// TLS CA file path
    #[arg(long)]
    pub tls_ca: Option<String>,

    /// TLS cert file path
    #[arg(long)]
    pub tls_cert: Option<String>,

    /// TLS key file path
    #[arg(long)]
    pub tls_key: Option<String>,

    /// TLS server domain for SNI and certificate verification (defaults to the first broker host)
    #[arg(long)]
    pub tls_domain: Option<String>,
}

impl KafkaConnectionArgs {
    /// Build `SaslConfig` from CLI args.
    ///
    /// Returns `None` unless authentication can be determined: explicitly set
    /// `sasl_mechanism`, or both `sasl_username` and `sasl_password` provided
    /// (in which case `sasl_mechanism` defaults to `Plain`). When
    /// `--sasl-password` is omitted, `KFK_SASL_PASSWORD` is used if set.
    pub fn build_sasl_config(&self) -> Option<SaslConfig> {
        let env_password = std::env::var("KFK_SASL_PASSWORD")
            .ok()
            .filter(|password| !password.is_empty());
        let mechanism = match self.sasl_mechanism.clone() {
            Some(m) => m,
            None => {
                if self.sasl_username.is_some()
                    && (self.sasl_password.is_some() || env_password.is_some())
                {
                    SaslMechanism::Plain
                } else {
                    return None;
                }
            }
        };
        let username = self.sasl_username.as_ref()?;
        let password = if mechanism == SaslMechanism::Gssapi {
            self.sasl_password.clone().unwrap_or_default()
        } else {
            self.sasl_password.clone().or(env_password)?
        };
        Some(SaslConfig {
            mechanism: mechanism.clone(),
            username: username.clone(),
            password,
            keytab: self.sasl_keytab.clone(),
            kdc_host: self.kdc_host.clone(),
            kdc_port: Some(self.kdc_port),
            broker_hostname: self.broker_hostname.clone(),
            service_name: self.sasl_service_name.clone(),
            realm: self.sasl_realm.clone(),
        })
    }

    /// Whether any TLS-related CLI option was provided.
    pub fn has_tls_args(&self) -> bool {
        self.tls
            || self.tls_ca.is_some()
            || self.tls_cert.is_some()
            || self.tls_key.is_some()
            || self.tls_domain.is_some()
    }

    /// Build `TlsConfig` from CLI args. Returns `None` if no TLS option is set.
    pub fn build_tls_config(&self) -> Option<TlsConfig> {
        if !self.has_tls_args() {
            return None;
        }
        Some(TlsConfig {
            domain: self.tls_domain.clone(),
            ca_file: self.tls_ca.clone(),
            cert_file: self.tls_cert.clone(),
            key_file: self.tls_key.clone(),
        })
    }
}

#[derive(Subcommand, Debug, Clone)]
pub enum ConfigAction {
    /// Add a new cluster configuration
    AddCluster {
        /// Cluster name
        name: String,

        /// Broker addresses (comma separated)
        #[arg(short, long)]
        brokers: String,

        /// Security protocol (auto-detected from SASL/TLS options when omitted)
        #[arg(long, value_enum, ignore_case = true)]
        security_protocol: Option<SecurityProtocolType>,

        #[command(flatten)]
        auth_args: Box<KafkaConnectionArgs>,
    },

    /// Remove a cluster configuration
    RemoveCluster { name: String },

    /// Select the active cluster
    SelectCluster { name: String },

    /// List all configured clusters
    List,
}

#[derive(Subcommand, Debug)]
pub enum NodeAction {
    /// List all brokers
    Ls,
}

#[derive(Subcommand, Debug)]
pub enum TopicAction {
    /// List all topics
    Ls,

    /// Describe a topic
    Describe { topic: String },

    /// Create a topic
    Create {
        topic: String,

        /// Number of partitions
        #[arg(short, long, default_value = "1")]
        partitions: i32,

        /// Replication factor
        #[arg(short, long, default_value_t = 1_i16)]
        replication_factor: i16,

        /// Topic configuration (key=value or key:value)
        #[arg(long = "config", value_parser = parse_config_entry)]
        configs: Vec<(String, String)>,
    },

    /// Delete a topic
    Delete { topic: String },
}

#[derive(Subcommand, Debug)]
pub enum GroupAction {
    /// List all consumer groups
    Ls,

    /// Describe a consumer group
    Describe {
        /// Group ID
        group: String,
    },

    /// Show committed offsets and lag for consumer group(s)
    Offsets {
        /// Group ID (omit to show offsets for all groups)
        group: Option<String>,

        /// Only show offsets for this topic
        #[arg(short = 't', long)]
        topic: Option<String>,
    },

    /// Commit/reset offset for a consumer group
    Commit {
        /// Group ID
        group: String,

        /// Topic to commit
        #[arg(short = 't', long)]
        topic: String,

        /// Offset: earliest, latest, or a numeric offset
        #[arg(long, default_value = "latest")]
        offset: String,

        /// Partition number (required unless --all-partitions is set)
        #[arg(long)]
        partition: Option<i32>,

        /// Apply to all partitions
        #[arg(long)]
        all_partitions: bool,
    },

    /// Delete a consumer group
    Delete { group: String },
}

/// Parse key:value pairs
fn parse_key_val(s: &str) -> Result<(String, String), String> {
    let pos = s
        .find(':')
        .ok_or_else(|| format!("Invalid KEY:VALUE format: {s}"))?;
    Ok((s[..pos].to_string(), s[pos + 1..].to_string()))
}

/// Parse topic config entries in `key=value` or `key:value` form.
fn parse_config_entry(s: &str) -> Result<(String, String), String> {
    if let Some((key, value)) = s.split_once('=') {
        return Ok((key.to_string(), value.to_string()));
    }
    parse_key_val(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_offset_accepts_keywords_and_numbers() {
        assert_eq!("earliest".parse::<OffsetSpec>().unwrap(), OffsetSpec::Earliest);
        assert_eq!("latest".parse::<OffsetSpec>().unwrap(), OffsetSpec::Latest);
        assert_eq!("42".parse::<OffsetSpec>().unwrap(), OffsetSpec::Absolute(42));
        assert!("-1".parse::<OffsetSpec>().is_err());
        assert!("abc".parse::<OffsetSpec>().is_err());
    }

    #[test]
    fn parse_config_entry_accepts_both_separators() {
        assert_eq!(
            parse_config_entry("retention.ms=1000").unwrap(),
            ("retention.ms".to_string(), "1000".to_string())
        );
        assert_eq!(
            parse_config_entry("retention.ms:1000").unwrap(),
            ("retention.ms".to_string(), "1000".to_string())
        );
    }
}
