use crate::cli::args::{ConfigAction, KafkaConnectionArgs};
use crate::cli::output::{self, OutputFormat};
use crate::client::{CliError, CliResult};
use crate::config::{
    ClusterConfig, SecurityProtocolType, TlsConfig, effective_security_protocol, load_config,
    save_config,
};

pub async fn handle_config(action: ConfigAction, format: OutputFormat) -> CliResult<()> {
    match action {
        ConfigAction::AddCluster {
            name,
            brokers,
            security_protocol,
            auth_args,
        } => add_cluster(&name, &brokers, security_protocol, &auth_args, format),
        ConfigAction::RemoveCluster { name } => remove_cluster(&name, format),
        ConfigAction::SelectCluster { name } => select_cluster(&name, format),
        ConfigAction::List => list_clusters(format),
    }
}

fn add_cluster(
    name: &str,
    brokers: &str,
    security_protocol: Option<SecurityProtocolType>,
    auth_args: &KafkaConnectionArgs,
    format: OutputFormat,
) -> CliResult<()> {
    let mut config = load_config().map_err(CliError::config)?;

    let sasl = auth_args.build_sasl_config();
    let tls_requested = auth_args.has_tls_args();

    let broker_list: Vec<String> = brokers
        .split([',', ' '])
        .filter(|s| !s.is_empty())
        .map(|s| s.trim().to_string())
        .collect();

    if broker_list.is_empty() {
        return Err(CliError::config("At least one broker address is required"));
    }

    let protocol = effective_security_protocol(security_protocol, sasl.is_some(), tls_requested);
    let tls_cfg = if tls_requested
        || matches!(
            protocol,
            SecurityProtocolType::Ssl | SecurityProtocolType::SaslSsl
        )
    {
        Some(TlsConfig {
            domain: auth_args.tls_domain.clone(),
            ca_file: auth_args.tls_ca.clone(),
            cert_file: auth_args.tls_cert.clone(),
            key_file: auth_args.tls_key.clone(),
        })
    } else {
        None
    };

    config.clusters.insert(
        name.to_string(),
        ClusterConfig {
            brokers: broker_list,
            security_protocol: protocol,
            sasl,
            tls: tls_cfg,
        },
    );

    // Auto-select if first cluster
    if config.current_cluster.is_none() {
        config.current_cluster = Some(name.to_string());
    }

    save_config(&config).map_err(CliError::config)?;
    output::print_ok_format(format, format!("Cluster '{name}' added"));
    Ok(())
}

fn remove_cluster(name: &str, format: OutputFormat) -> CliResult<()> {
    let mut config = load_config().map_err(CliError::config)?;
    if config.clusters.remove(name).is_none() {
        return Err(format!("Cluster '{name}' not found").into());
    }
    if config.current_cluster.as_deref() == Some(name) {
        config.current_cluster = config.clusters.keys().next().cloned();
    }
    save_config(&config).map_err(CliError::config)?;
    output::print_ok_format(format, format!("Cluster '{name}' removed"));
    Ok(())
}

fn select_cluster(name: &str, format: OutputFormat) -> CliResult<()> {
    let mut config = load_config().map_err(CliError::config)?;
    if !config.clusters.contains_key(name) {
        return Err(format!("Cluster '{name}' not found").into());
    }
    config.current_cluster = Some(name.to_string());
    save_config(&config).map_err(CliError::config)?;
    output::print_ok_format(format, format!("Switched to cluster '{name}'"));
    Ok(())
}

fn list_clusters(format: OutputFormat) -> CliResult<()> {
    let config = load_config().map_err(CliError::config)?;
    let current = config.current_cluster.as_deref().unwrap_or("");
    let mut clusters: Vec<(&String, &ClusterConfig)> = config.clusters.iter().collect();
    clusters.sort_by(|a, b| a.0.cmp(b.0));

    if format == OutputFormat::Json {
        let views: Vec<serde_json::Value> = clusters
            .iter()
            .map(|(name, cfg)| {
                serde_json::json!({
                    "name": name,
                    "active": *name == current,
                    "brokers": cfg.brokers,
                    "security_protocol": cfg.security_protocol.to_string(),
                    "sasl": cfg.sasl.as_ref().map(|sasl| serde_json::json!({
                        "mechanism": sasl.mechanism.to_string(),
                        "username": sasl.username,
                    })),
                    "tls": cfg.tls.as_ref().map(|tls| serde_json::json!({
                        "domain": tls.domain,
                        "ca_file": tls.ca_file,
                        "cert_file": tls.cert_file,
                        "key_file": tls.key_file,
                    })),
                })
            })
            .collect();
        output::print_json(&views);
        return Ok(());
    }

    if config.clusters.is_empty() {
        output::print_msg("No clusters configured.");
        return Ok(());
    }

    if format == OutputFormat::Text {
        for (name, cfg) in &clusters {
            let active = if *name == current { "true" } else { "false" };
            println!(
                "{name}\t{}\t{}\t{active}",
                cfg.brokers.join(","),
                cfg.security_protocol
            );
        }
        return Ok(());
    }

    println!("CLUSTERS");
    println!("───────");
    for (name, cfg) in &clusters {
        let active = if *name == current { " ◄" } else { "" };
        let auth = if cfg.sasl.is_some() { " (SASL)" } else { "" };
        let tls = if matches!(
            cfg.security_protocol,
            SecurityProtocolType::Ssl | SecurityProtocolType::SaslSsl
        ) {
            " (TLS)"
        } else {
            ""
        };
        println!(
            "  {name} ─ {brokers}{auth}{tls}{active}",
            brokers = cfg.brokers.join(", "),
        );
    }
    Ok(())
}
