use std::collections::HashMap;

use kafka_client::admin::{
    AdminGroupDescription, GroupOffsetError, NewTopic, OffsetCommitResult, OffsetCommitSpec,
};
use kafka_client::protocol::{
    ConsumerProtocolAssignment, DescribeGroupsRequest, DescribeGroupsResponse,
    FindCoordinatorRequest, FindCoordinatorResponse, Message,
};
use kafka_client::{Client, KafkaErrorCode, Producer, ProducerConfig};

use crate::config::ClusterConfig;

use super::types::*;
use super::{CliResult, broker_host, create_client};

/// AdminClient wraps the unified `Client` for CLI usage.
///
/// Provides convenience methods for cluster administration that go beyond
/// the built-in `admin::AdminClient` (e.g. offset commit, find-coordinator flow).
pub struct AdminClient {
    client: Client,
    config: ClusterConfig,
}

impl AdminClient {
    pub fn new(client: Client, config: ClusterConfig) -> Self {
        Self { client, config }
    }

    /// Get the underlying Client (for low-level `send_to_any_broker` etc.)
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Create a producer from this client
    pub async fn create_producer(&self) -> CliResult<Producer> {
        let config = ProducerConfig::new()
            .with_acks(1)
            .with_timeout(5000)
            .with_retries(3)
            .with_batch_size(16384)
            .with_linger(50);
        self.client
            .producer(config)
            .await
            .map_err(|e| format!("Failed to create producer: {e}").into())
    }

    /// Refresh cluster metadata
    pub async fn refresh_metadata(&self) -> CliResult<()> {
        self.client
            .refresh_metadata()
            .await
            .map_err(|e| format!("Failed to refresh metadata: {e}").into())
    }

    /// List all non-internal topics.
    pub async fn list_topics(&self) -> CliResult<Vec<TopicInfo>> {
        let topics = self
            .client
            .admin()
            .list_topics()
            .await
            .map_err(|e| format!("Failed to list topics: {e}"))?;
        let mut result = Vec::with_capacity(topics.len());
        for topic in topics {
            let replication_factor = self
                .client
                .metadata()
                .get_topic(&topic.name)
                .await
                .and_then(|metadata| {
                    metadata
                        .partitions
                        .first()
                        .map(|p| p.replica_nodes.len() as i32)
                })
                .unwrap_or(0);
            result.push(TopicInfo {
                name: topic.name,
                partitions: topic.partitions,
                replication_factor,
            });
        }
        result.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(result)
    }

    /// Describe a specific topic (partitions and topic configs).
    pub async fn describe_topic(&self, topic_name: &str) -> CliResult<TopicDetail> {
        let descriptions = self
            .client
            .admin()
            .describe_topics(&[topic_name])
            .await
            .map_err(|e| format!("Failed to describe topic '{topic_name}': {e}"))?;
        let description = descriptions
            .into_iter()
            .find(|d| d.name == topic_name)
            .ok_or_else(|| format!("Topic '{topic_name}' not found"))?;
        if !description.error_code.is_ok() {
            return Err(format_kafka_error(
                &format!("describe topic '{topic_name}'"),
                description.error_code,
                None,
            )
            .into());
        }

        let partitions = description
            .partitions
            .into_iter()
            .map(|p| PartitionInfo {
                id: p.partition,
                leader: p.leader_id,
                replicas: p.replicas,
                isr: p.isr,
            })
            .collect();

        let mut configs: Vec<TopicConfig> = self
            .client
            .admin()
            .describe_configs(2, topic_name)
            .await
            .map_err(|e| format!("Failed to describe configs for topic '{topic_name}': {e}"))?
            .into_iter()
            .map(|entry| TopicConfig {
                name: entry.name,
                value: entry.value.unwrap_or_default(),
            })
            .collect();
        configs.sort_by(|a, b| a.name.cmp(&b.name));

        Ok(TopicDetail {
            name: topic_name.to_string(),
            partitions,
            configs,
        })
    }

    /// Create a topic
    pub async fn create_topic(
        &self,
        name: &str,
        num_partitions: i32,
        replication_factor: i16,
        configs: &[(String, String)],
    ) -> CliResult<()> {
        let mut topic = NewTopic::new(name, num_partitions, replication_factor);
        for (key, value) in configs {
            topic = topic.with_config(key.clone(), value.clone());
        }
        let result = self
            .client
            .admin()
            .create_topic(&topic)
            .await
            .map_err(|e| format!("Failed to create topic '{name}': {e}"))?;

        if !result.is_success() && !result.already_exists() {
            return Err(format_topic_error(
                "create",
                name,
                result.error_code,
                result.error_message.as_deref(),
            )
            .into());
        }
        Ok(())
    }

    /// Delete a topic
    pub async fn delete_topic(&self, name: &str) -> CliResult<()> {
        let result = self
            .client
            .admin()
            .delete_topic(name)
            .await
            .map_err(|e| format!("Failed to delete topic '{name}': {e}"))?;

        if !result.is_success() {
            return Err(format_topic_error(
                "delete",
                name,
                result.error_code,
                result.error_message.as_deref(),
            )
            .into());
        }
        Ok(())
    }

    /// List all brokers, marking the actual controller.
    pub async fn list_brokers(&self) -> CliResult<Vec<BrokerInfo>> {
        self.refresh_metadata().await?;
        let controller_id = self.client.metadata().get_controller_id().await;
        let brokers = self.client.metadata().get_all_brokers().await;
        let mut result: Vec<BrokerInfo> = brokers
            .into_iter()
            .map(|b| BrokerInfo {
                id: b.node_id,
                host: b.host,
                port: b.port,
                rack: b.rack,
                is_controller: controller_id == Some(b.node_id),
            })
            .collect();
        result.sort_by_key(|a| a.id);
        Ok(result)
    }

    /// List all consumer groups.
    pub async fn list_groups(&self) -> CliResult<Vec<GroupInfo>> {
        let list = self
            .client
            .admin()
            .list_groups()
            .await
            .map_err(|e| format!("Failed to list groups: {e}"))?;
        if !list.is_complete() {
            let details = list
                .errors
                .iter()
                .map(|e| format!("{}: {}", e.addr, e.error))
                .collect::<Vec<_>>()
                .join("; ");
            return Err(format!(
                "Failed to list groups on {} broker(s): {details}",
                list.errors.len()
            )
            .into());
        }
        let groups = list.into_groups();
        let ids: Vec<&str> = groups.iter().map(|g| g.group_id.as_str()).collect();
        let descriptions = if ids.is_empty() {
            Vec::new()
        } else {
            self.client
                .admin()
                .describe_groups(&ids)
                .await
                .map_err(|e| format!("Failed to describe groups: {e}"))?
        };
        let mut member_counts = HashMap::new();
        for description in descriptions {
            ensure_group_description_ok(&description)?;
            member_counts.insert(description.group_id, description.members.len() as i32);
        }

        let mut result: Vec<GroupInfo> = groups
            .into_iter()
            .map(|g| GroupInfo {
                group_id: g.group_id.clone(),
                protocol: g.protocol_type,
                state: g.state,
                members: member_counts.get(&g.group_id).copied().unwrap_or(0),
            })
            .collect();
        result.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(result)
    }

    /// Describe a consumer group, including coordinator and member assignments.
    pub async fn describe_group(&self, group_id: &str) -> CliResult<GroupDetail> {
        let descriptions = self
            .client
            .admin()
            .describe_groups(&[group_id])
            .await
            .map_err(|e| format!("Failed to describe group '{group_id}': {e}"))?;
        let group = descriptions
            .into_iter()
            .next()
            .ok_or_else(|| format!("Group '{group_id}' not found"))?;
        ensure_group_description_ok(&group)?;

        let (node_id, host, port) = self.find_group_coordinator(group_id).await?;
        let controller_id = self.client.metadata().get_controller_id().await;
        let rack = self
            .client
            .metadata()
            .get_broker(node_id)
            .await
            .and_then(|b| b.rack);
        let coordinator = BrokerInfo {
            id: node_id,
            host: host.clone(),
            port,
            rack,
            is_controller: controller_id == Some(node_id),
        };

        let assignments = if group.members.is_empty() {
            HashMap::new()
        } else {
            self.fetch_group_assignments(group_id, &host, port).await?
        };
        let members = group
            .members
            .into_iter()
            .map(|m| GroupMember {
                assignment: assignments.get(&m.member_id).cloned().unwrap_or_default(),
                member_id: m.member_id,
                client_id: m.client_id,
                client_host: m.client_host,
            })
            .collect();

        Ok(GroupDetail {
            group_id: group.group_id,
            state: group.state,
            coordinator: Some(coordinator),
            members,
        })
    }

    /// Fetch committed offsets and lag for a consumer group.
    pub async fn fetch_group_offsets(&self, group_id: &str) -> CliResult<Vec<GroupOffsetInfo>> {
        let resp = self
            .client
            .admin()
            .fetch_group_offsets(group_id)
            .await
            .map_err(|e| format!("Failed to fetch offsets for group '{group_id}': {e}"))?;
        if !resp.is_complete() {
            let details = resp
                .errors
                .iter()
                .map(format_offset_error)
                .collect::<Vec<_>>()
                .join("; ");
            return Err(format!(
                "Failed to fetch offsets for group '{group_id}': {details}"
            )
            .into());
        }

        let offsets = resp
            .into_offsets()
            .into_iter()
            .map(|o| GroupOffsetInfo {
                group: group_id.to_string(),
                topic: o.topic,
                partition: o.partition,
                committed_offset: o.committed_offset,
                log_end_offset: o.log_end_offset.unwrap_or(-1),
                lag: o.lag.unwrap_or(-1),
                metadata: o.metadata,
            })
            .collect();
        Ok(offsets)
    }

    /// Commit offsets and fail if any partition was rejected.
    pub async fn commit_offsets(
        &self,
        group_id: &str,
        specs: &[OffsetCommitSpec],
    ) -> CliResult<Vec<OffsetCommitResult>> {
        let results = self
            .client
            .admin()
            .commit_offsets(group_id, specs)
            .await
            .map_err(|e| format!("Failed to commit offset: {e}"))?;
        let failures: Vec<String> = results
            .iter()
            .filter(|result| !result.error_code.is_ok())
            .map(|result| {
                format!(
                    "{}:{}: {}",
                    result.topic.as_deref().unwrap_or("?"),
                    result.partition,
                    format_error_code(result.error_code)
                )
            })
            .collect();
        if !failures.is_empty() {
            return Err(format!(
                "Failed to commit offset(s) for group '{group_id}': {}",
                failures.join("; ")
            )
            .into());
        }
        Ok(results)
    }

    /// Close the client
    pub async fn close(self) -> CliResult<()> {
        self.client
            .close()
            .await
            .map_err(|e| format!("Failed to close: {e}").into())
    }

    /// Resolve the group coordinator via the low-level FindCoordinator API.
    async fn find_group_coordinator(&self, group_id: &str) -> CliResult<(i32, String, i32)> {
        let request = FindCoordinatorRequest {
            key: group_id.to_string(),
            key_type: 0,
            coordinator_keys: vec![group_id.to_string()],
        };
        let response: FindCoordinatorResponse = self
            .client
            .send_to_any_broker(&request)
            .await
            .map_err(|e| format!("Failed to find coordinator for group '{group_id}': {e}"))?;

        if let Some(coordinator) = response.coordinators.into_iter().next() {
            let code = KafkaErrorCode::from_i16(coordinator.error_code);
            if !code.is_ok() {
                return Err(format_kafka_error(
                    &format!("find coordinator for group '{group_id}'"),
                    code,
                    coordinator.error_message.as_deref(),
                )
                .into());
            }
            if coordinator.host.is_empty() || coordinator.port <= 0 {
                return Err(format!(
                    "Coordinator for group '{group_id}' has an invalid address"
                )
                .into());
            }
            return Ok((coordinator.node_id, coordinator.host, coordinator.port));
        }

        let code = KafkaErrorCode::from_i16(response.error_code);
        if !code.is_ok() {
            return Err(format_kafka_error(
                &format!("find coordinator for group '{group_id}'"),
                code,
                response.error_message.as_deref(),
            )
            .into());
        }
        if response.host.is_empty() || response.port <= 0 {
            return Err(format!(
                "FindCoordinator response for group '{group_id}' contained no coordinator"
            )
            .into());
        }
        Ok((response.node_id, response.host, response.port))
    }

    /// Fetch per-member assignments from the group coordinator.
    async fn fetch_group_assignments(
        &self,
        group_id: &str,
        host: &str,
        port: i32,
    ) -> CliResult<HashMap<String, Vec<TopicPartition>>> {
        let mut config = self.config.clone();
        if matches!(
            config.security_protocol,
            crate::config::SecurityProtocolType::Ssl
                | crate::config::SecurityProtocolType::SaslSsl
        ) && config
            .tls
            .as_ref()
            .and_then(|tls| tls.domain.as_ref())
            .is_none()
        {
            let domain = config.brokers.first().and_then(|broker| broker_host(broker));
            let existing = config.tls.clone().unwrap_or_default();
            config.tls = Some(crate::config::TlsConfig {
                domain,
                ..existing
            });
        }
        config.brokers = vec![format!("{host}:{port}")];
        let coordinator_client = create_client(&config).await?;
        let request = DescribeGroupsRequest {
            groups: vec![group_id.to_string()],
            include_authorized_operations: false,
        };
        let response_result: Result<DescribeGroupsResponse, _> =
            coordinator_client.send_to_any_broker(&request).await;
        let close_result = coordinator_client.close().await;
        let response =
            response_result.map_err(|e| format!("Failed to describe group '{group_id}': {e}"))?;
        close_result.map_err(|e| format!("Failed to close coordinator client: {e}"))?;

        let group = response
            .groups
            .into_iter()
            .next()
            .ok_or_else(|| format!("Group '{group_id}' not found"))?;
        let code = KafkaErrorCode::from_i16(group.error_code);
        if !code.is_ok() {
            return Err(format_kafka_error(
                &format!("describe group '{group_id}'"),
                code,
                group.error_message.as_deref(),
            )
            .into());
        }
        Ok(group
            .members
            .into_iter()
            .map(|member| {
                (
                    member.member_id,
                    decode_member_assignment(&member.member_assignment),
                )
            })
            .collect())
    }
}

fn ensure_group_description_ok(group: &AdminGroupDescription) -> CliResult<()> {
    if group.error_code.is_ok() {
        return Ok(());
    }
    Err(format_kafka_error(
        &format!("describe group '{}'", group.group_id),
        group.error_code,
        group.error_message.as_deref(),
    )
    .into())
}

fn decode_member_assignment(bytes: &bytes::Bytes) -> Vec<TopicPartition> {
    if bytes.len() < 2 {
        return Vec::new();
    }
    let mut buf = bytes.clone();
    let wire_version = bytes::Buf::get_i16(&mut buf);
    if wire_version < 0 {
        return Vec::new();
    }
    // kafka_client understands ConsumerProtocolAssignment v0-v3.
    let version = wire_version.min(3);
    match ConsumerProtocolAssignment::decode(&mut buf, version) {
        Ok(assignment) => assignment
            .assigned_partitions
            .into_iter()
            .map(|tp| TopicPartition {
                topic: tp.topic,
                partitions: tp.partitions,
            })
            .collect(),
        Err(_) => Vec::new(),
    }
}

fn format_offset_error(error: &GroupOffsetError) -> String {
    match error {
        GroupOffsetError::Broker {
            topic,
            topic_id,
            partition,
            error,
        } => {
            let topic = topic
                .clone()
                .or_else(|| topic_id.map(|id| id.to_string()))
                .unwrap_or_else(|| "?".to_string());
            format!("{topic}:{partition}: {}", format_error_code(*error))
        }
        GroupOffsetError::UnresolvedTopic {
            topic_id,
            partition,
        } => format!("unresolved topic id {topic_id}:{partition}"),
        GroupOffsetError::LogEndOffset {
            topic,
            partition,
            error,
        } => format!(
            "{topic}:{partition}: failed to resolve high-watermark: {error}"
        ),
    }
}

fn format_error_code(code: KafkaErrorCode) -> String {
    format!("{code}: {}", code.description())
}

fn format_kafka_error(operation: &str, code: KafkaErrorCode, message: Option<&str>) -> String {
    let mut text = format!("Failed to {operation}: {}", format_error_code(code));
    if let Some(message) = message.map(str::trim).filter(|message| !message.is_empty()) {
        text.push_str(&format!(" (broker message: {message})"));
    }
    text
}

fn format_topic_error(
    action: &str,
    name: &str,
    code: KafkaErrorCode,
    message: Option<&str>,
) -> String {
    format_kafka_error(
        &format!("{action} topic '{name}'"),
        code,
        message,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_error_includes_name_code_and_description() {
        let code = KafkaErrorCode::from_i16(41);
        let text = format_topic_error("create", "orders", code, Some(" broker says no "));
        assert!(text.contains("orders"), "unexpected: {text}");
        assert!(text.contains("NOT_CONTROLLER"), "unexpected: {text}");
        assert!(text.contains("41"), "unexpected: {text}");
        assert!(text.contains(code.description()), "unexpected: {text}");
        assert!(text.contains("broker says no"), "unexpected: {text}");
    }

    #[test]
    fn empty_assignment_bytes_decode_safely() {
        assert!(decode_member_assignment(&bytes::Bytes::new()).is_empty());
        assert!(decode_member_assignment(&bytes::Bytes::from_static(&[0, 0])).is_empty());
    }
}
