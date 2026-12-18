use futures::StreamExt;
use kafka_client::admin::OffsetCommitSpec;

use crate::cli::args::GroupAction;
use crate::cli::output::{self, OutputFormat, TableRow};
use crate::client::{AdminClient, CliResult, GroupMember, TopicPartition};

pub async fn handle_group(
    action: GroupAction,
    admin: AdminClient,
    format: OutputFormat,
) -> CliResult<()> {
    match action {
        GroupAction::Ls => list_groups(admin, format).await,
        GroupAction::Describe { group } => describe_group(&group, admin, format).await,
        GroupAction::Commit {
            group,
            topic,
            offset,
            partition,
            all_partitions,
        } => {
            commit_offset(
                &group,
                &topic,
                &offset,
                partition,
                all_partitions,
                admin,
                format,
            )
            .await
        }
        GroupAction::Offsets { group, topic } => show_offsets(group, topic, admin, format).await,
        GroupAction::Delete { group } => delete_group(&group, admin, format).await,
    }
}

async fn list_groups(admin: AdminClient, format: OutputFormat) -> CliResult<()> {
    let result = admin.list_groups().await;
    let close_result = admin.close().await;
    let groups = result?;
    close_result?;
    output::print_items(&groups, format);
    Ok(())
}

async fn describe_group(group: &str, admin: AdminClient, format: OutputFormat) -> CliResult<()> {
    let result = admin.describe_group(group).await;
    let close_result = admin.close().await;
    let detail = result?;
    close_result?;

    if format == OutputFormat::Json {
        output::print_json(&detail);
        return Ok(());
    }

    println!("Group: {}\n", detail.group_id);
    println!("State: {}", detail.state);
    if let Some(coordinator) = &detail.coordinator {
        println!(
            "Coordinator: {}({}:{})",
            coordinator.id, coordinator.host, coordinator.port
        );
    }
    println!();
    if !detail.members.is_empty() {
        output::print_items(&detail.members, format);
    } else {
        output::print_msg("  No active members.");
    }
    Ok(())
}

async fn commit_offset(
    group: &str,
    topic: &str,
    offset: &str,
    partition: Option<i32>,
    all_partitions: bool,
    admin: AdminClient,
    format: OutputFormat,
) -> CliResult<()> {
    let offset_value: i64 = match offset.to_lowercase().as_str() {
        "earliest" => -2,
        "latest" => -1,
        n => n.parse().map_err(|_| format!("Invalid offset: {n}"))?,
    };

    let result: CliResult<String> = async {
        if all_partitions {
            let detail = admin.describe_topic(topic).await?;
            let specs: Vec<OffsetCommitSpec> = detail
                .partitions
                .iter()
                .map(|p| OffsetCommitSpec {
                    topic: topic.to_string(),
                    partition: p.id,
                    offset: offset_value,
                    metadata: None,
                })
                .collect();
            admin.commit_offsets(group, &specs).await?;
            Ok(format!(
                "Committed offset '{offset}' for group '{group}' on topic '{topic}' (all partitions)"
            ))
        } else if let Some(partition_id) = partition {
            let specs = [OffsetCommitSpec {
                topic: topic.to_string(),
                partition: partition_id,
                offset: offset_value,
                metadata: None,
            }];
            admin.commit_offsets(group, &specs).await?;
            Ok(format!(
                "Committed offset '{offset}' for group '{group}' on topic '{topic}' partition {partition_id}"
            ))
        } else {
            Err("Must specify --partition or --all-partitions".into())
        }
    }
    .await;
    let close_result = admin.close().await;
    let message = result?;
    close_result?;
    output::print_ok_format(format, message);
    Ok(())
}

async fn delete_group(group: &str, admin: AdminClient, format: OutputFormat) -> CliResult<()> {
    let result = admin
        .client()
        .admin()
        .delete_group(group)
        .await
        .map_err(|e| format!("Failed to delete group: {e}"));
    let close_result = admin.close().await;
    result?;
    close_result?;
    output::print_ok_format(format, format!("Group '{group}' deleted"));
    Ok(())
}

async fn show_offsets(
    group: Option<String>,
    topic: Option<String>,
    admin: AdminClient,
    format: OutputFormat,
) -> CliResult<()> {
    let result: CliResult<Vec<crate::client::GroupOffsetInfo>> = async {
        match group {
            Some(ref g) => admin.fetch_group_offsets(g).await,
            None => {
                let groups = admin.list_groups().await?;
                let futures = groups.into_iter().map(|g| {
                    let admin_ref = &admin;
                    async move {
                        (
                            g.group_id.clone(),
                            admin_ref.fetch_group_offsets(&g.group_id).await,
                        )
                    }
                });
                let results: Vec<_> = futures::stream::iter(futures)
                    .buffer_unordered(8)
                    .collect()
                    .await;
                let mut collected = Vec::new();
                let mut failures = Vec::new();
                for (group_id, outcome) in results {
                    match outcome {
                        Ok(mut offsets) => collected.append(&mut offsets),
                        Err(e) => failures.push(format!("{group_id}: {e}")),
                    }
                }
                if !failures.is_empty() {
                    return Err(format!(
                        "Failed to fetch offsets for group(s): {}",
                        failures.join("; ")
                    )
                    .into());
                }
                Ok(collected)
            }
        }
    }
    .await;
    let close_result = admin.close().await;
    let mut offsets = result?;
    close_result?;

    if let Some(t) = &topic {
        offsets.retain(|o| &o.topic == t);
    }

    offsets.sort_by(|a, b| (&a.group, &a.topic, a.partition).cmp(&(&b.group, &b.topic, b.partition)));

    if offsets.is_empty() {
        if format == OutputFormat::Json {
            output::print_items(&offsets, format);
            return Ok(());
        }
        let group_desc = group
            .map(|g| format!(" for group '{g}'"))
            .unwrap_or_else(|| " for any group".to_string());
        let scope = topic
            .map(|t| format!(" on topic '{t}'"))
            .unwrap_or_default();
        output::print_msg(format!("No committed offsets found{group_desc}{scope}"));
        return Ok(());
    }

    output::print_items(&offsets, format);
    Ok(())
}

fn format_assignment(assignment: &[TopicPartition]) -> String {
    if assignment.is_empty() {
        return "-".to_string();
    }
    assignment
        .iter()
        .map(|tp| {
            format!(
                "{}[{}]",
                tp.topic,
                tp.partitions
                    .iter()
                    .map(i32::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

impl TableRow for crate::client::GroupInfo {
    fn headers(&self) -> Vec<String> {
        vec![
            "GROUP ID".to_string(),
            "PROTOCOL".to_string(),
            "STATE".to_string(),
            "MEMBERS".to_string(),
        ]
    }
    fn row(&self) -> Vec<String> {
        vec![
            self.group_id.clone(),
            self.protocol.clone(),
            self.state.clone(),
            self.members.to_string(),
        ]
    }
}

impl TableRow for GroupMember {
    fn headers(&self) -> Vec<String> {
        vec![
            "MEMBER ID".to_string(),
            "CLIENT ID".to_string(),
            "CLIENT HOST".to_string(),
            "ASSIGNMENT".to_string(),
        ]
    }
    fn row(&self) -> Vec<String> {
        vec![
            self.member_id.clone(),
            self.client_id.clone(),
            self.client_host.clone(),
            format_assignment(&self.assignment),
        ]
    }
}

impl TableRow for crate::client::GroupOffsetInfo {
    fn headers(&self) -> Vec<String> {
        vec![
            "GROUP".to_string(),
            "TOPIC".to_string(),
            "PARTITION".to_string(),
            "COMMITTED".to_string(),
            "LOG-END".to_string(),
            "LAG".to_string(),
            "METADATA".to_string(),
        ]
    }
    fn row(&self) -> Vec<String> {
        let log_end = if self.log_end_offset < 0 {
            "-".to_string()
        } else {
            self.log_end_offset.to_string()
        };
        let lag = if self.lag < 0 {
            "-".to_string()
        } else {
            self.lag.to_string()
        };
        vec![
            self.group.clone(),
            self.topic.clone(),
            self.partition.to_string(),
            self.committed_offset.to_string(),
            log_end,
            lag,
            self.metadata.clone(),
        ]
    }
}
