mod cli;
mod client;
mod commands;
mod config;

use clap::Parser;
use cli::args::{Cli, Commands, ConfigAction, GroupAction, NodeAction, TopicAction};
use cli::output::OutputFormat;
use client::{AdminClient, CliError, CliResult, create_client};
use config::resolve_cluster;

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            cli::output::print_err(&error);
            std::process::ExitCode::from(error.exit_code())
        }
    }
}

async fn run() -> CliResult<()> {
    let cli = Cli::parse();

    // Initialize logging based on verbosity level
    // -v: warn, -vv: info, -vvv: debug, -vvvv: trace
    {
        let level = match cli.verbose {
            0 => "", // no logging (error! still shows via stderr)
            1 => "warn",
            2 => "info",
            3 => "debug",
            _ => "trace",
        };
        if !level.is_empty() {
            let _ = tracing_subscriber::fmt().with_env_filter(level).try_init();
        }
    }

    let format = cli.output.unwrap_or(OutputFormat::Table);

    // Dispatch commands, some don't need a cluster connection
    match &cli.command {
        Commands::Config { action } => {
            commands::config::handle_config(action.clone(), format).await?;
            return Ok(());
        }
        Commands::Configs => {
            commands::config::handle_config(ConfigAction::List, format).await?;
            return Ok(());
        }
        Commands::Completion { shell } | Commands::Completions { shell } => {
            generate_completion(*shell);
            return Ok(());
        }
        _ => {} // fall through to connect
    }

    // Build cluster connection for commands that need it
    let (_, cluster_cfg) = resolve_cluster(
        cli.cluster.as_deref(),
        cli.brokers.as_deref(),
        &cli.connection,
        cli.security_protocol.as_ref(),
    )
    .map_err(CliError::config)?;

    let client = create_client(&cluster_cfg).await?;
    let admin = AdminClient::new(client, cluster_cfg);

    match cli.command {
        Commands::Config { .. }
        | Commands::Configs
        | Commands::Completion { .. }
        | Commands::Completions { .. } => {
            unreachable!()
        }
        Commands::Node { action } => commands::node::handle_node(action, admin, format).await?,
        Commands::Nodes => commands::node::handle_node(NodeAction::Ls, admin, format).await?,
        Commands::Topic { action } => {
            commands::topic::handle_topic(action, admin, format).await?
        }
        Commands::Topics => {
            commands::topic::handle_topic(TopicAction::Ls, admin, format).await?
        }
        Commands::Produce(args) => {
            commands::produce::handle_produce(args, admin, format).await?
        }
        Commands::Consume(args) => {
            commands::consume::handle_consume(args, admin, format).await?
        }
        Commands::Group { action } => {
            commands::group::handle_group(action, admin, format).await?
        }
        Commands::Groups => {
            commands::group::handle_group(GroupAction::Ls, admin, format).await?
        }
    }
    Ok(())
}

fn generate_completion(shell: clap_complete::Shell) {
    use clap::CommandFactory;
    let mut cmd = Cli::command();
    let name = cmd.get_name().to_string();
    clap_complete::generate(shell, &mut cmd, name, &mut std::io::stdout());
}
