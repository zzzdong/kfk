use crate::cli::args::NodeAction;
use crate::cli::output::{self, OutputFormat, TableRow};
use crate::client::{AdminClient, BrokerInfo, CliResult};

pub async fn handle_node(
    action: NodeAction,
    admin: AdminClient,
    format: OutputFormat,
) -> CliResult<()> {
    match action {
        NodeAction::Ls => list_nodes(admin, format).await,
    }
}

async fn list_nodes(admin: AdminClient, format: OutputFormat) -> CliResult<()> {
    let result = admin.list_brokers().await;
    let close_result = admin.close().await;
    let brokers = result?;
    close_result?;
    output::print_items(&brokers, format);
    Ok(())
}

impl TableRow for BrokerInfo {
    fn headers(&self) -> Vec<String> {
        vec![
            "ID".to_string(),
            "HOST".to_string(),
            "PORT".to_string(),
            "RACK".to_string(),
            "CONTROLLER".to_string(),
        ]
    }
    fn row(&self) -> Vec<String> {
        vec![
            self.id.to_string(),
            self.host.clone(),
            self.port.to_string(),
            self.rack.clone().unwrap_or_default(),
            if self.is_controller { "true" } else { "" }.to_string(),
        ]
    }
}
