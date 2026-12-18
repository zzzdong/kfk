use std::time::Duration;

use kafka_client::{AutoOffsetReset, Consumer, ConsumerRecord};

use crate::cli::args::{ConsumeArgs, OffsetSpec};
use crate::cli::output::{self, OutputFormat};
use crate::client::{AdminClient, CliError, CliResult, create_consumer};

const TAIL_IDLE_POLLS: u32 = 15;

/// Tracks `--tail N` progress and the idle timeout for tail mode.
#[derive(Debug)]
struct TailState {
    target: Option<usize>,
    consumed: usize,
    empty_polls: u32,
}

impl TailState {
    fn new(target: Option<usize>) -> Self {
        Self {
            target,
            consumed: 0,
            empty_polls: 0,
        }
    }

    fn is_done(&self) -> bool {
        self.target.is_some_and(|target| self.consumed >= target)
    }

    fn record_consumed(&mut self) {
        self.consumed += 1;
        self.empty_polls = 0;
    }

    fn on_empty_poll(&mut self) -> bool {
        if self.target.is_none() {
            return false;
        }
        self.empty_polls += 1;
        self.empty_polls >= TAIL_IDLE_POLLS
    }
}

pub async fn handle_consume(
    args: ConsumeArgs,
    admin: AdminClient,
    format: OutputFormat,
) -> CliResult<()> {
    consume_impl(args, admin, format).await
}

async fn consume_impl(
    args: ConsumeArgs,
    admin: AdminClient,
    format: OutputFormat,
) -> CliResult<()> {
    let is_direct = args.group.eq_ignore_ascii_case("none");

    if !is_direct && args.partition.is_some() {
        let _ = admin.close().await;
        return Err(
            "--partition is only supported with --group none (direct assign mode)".into(),
        );
    }
    if args.tail == Some(0) {
        admin.close().await?;
        return Ok(());
    }

    let auto_reset = match args.offset {
        OffsetSpec::Earliest => AutoOffsetReset::Earliest,
        OffsetSpec::Latest | OffsetSpec::Absolute(_) => AutoOffsetReset::Latest,
    };

    // Build group_id for group-mode consumption
    let group_id = if args.group.eq_ignore_ascii_case("random") {
        let g = format!("kfk-{}", uuid::Uuid::new_v4());
        output::print_note_format(format, format!("Using random group: {g}"));
        g
    } else if is_direct {
        // direct mode: no group, use assign instead of subscribe
        String::new()
    } else {
        args.group.clone()
    };

    let mut consumer = {
        let client = admin.client();
        match create_consumer(client, &group_id, auto_reset).await {
            Ok(consumer) => consumer,
            Err(e) => {
                let _ = admin.close().await;
                return Err(e);
            }
        }
    };

    let run_result: CliResult<()> = async {
        if is_direct {
            // Direct mode: assign partitions manually
            let partitions = if let Some(p) = args.partition {
                vec![p]
            } else {
                // Get all partitions for the topic
                let client = admin.client();
                admin.refresh_metadata().await?;
                let metadata = client.metadata();
                let tm = metadata
                    .get_topic(&args.topic)
                    .await
                    .ok_or_else(|| format!("Topic '{}' not found", args.topic))?;
                tm.partitions.iter().map(|p| p.partition_index).collect()
            };

            consumer
                .assign(&args.topic, partitions.clone())
                .await
                .map_err(|e| format!("Failed to assign: {e}"))?;
            if let OffsetSpec::Absolute(offset) = args.offset {
                for partition in &partitions {
                    consumer
                        .seek(&args.topic, *partition, offset)
                        .await
                        .map_err(|e| format!("Failed to seek partition {partition}: {e}"))?;
                }
            }

            output::print_status_format(
                format,
                format!(
                    "Consuming from '{}' (direct assign, offset: {})",
                    args.topic, args.offset
                ),
            );
        } else {
            consumer
                .subscribe(vec![args.topic.clone()])
                .await
                .map_err(|e| format!("Failed to subscribe: {e}"))?;
            if let OffsetSpec::Absolute(offset) = args.offset {
                let assignment = consumer
                    .group()
                    .assignment()
                    .await
                    .map_err(|e| format!("Failed to read partition assignment: {e}"))?;
                if let Some(partitions) = assignment.get(&args.topic) {
                    for partition in partitions {
                        consumer
                            .seek(&args.topic, *partition, offset)
                            .await
                            .map_err(|e| format!("Failed to seek partition {partition}: {e}"))?;
                    }
                }
            }

            output::print_status_format(
                format,
                format!(
                    "Consuming from '{}' (group: {}, offset: {})",
                    args.topic, group_id, args.offset
                ),
            );
        }

        consume_loop(&mut consumer, &args, format).await
    }
    .await;

    let consumer_close = consumer
        .close()
        .await
        .map_err(|e| CliError::from(format!("Failed to close consumer: {e}")));
    let admin_close = admin.close().await;

    run_result?;
    consumer_close?;
    admin_close?;
    Ok(())
}

async fn consume_loop(
    consumer: &mut Consumer,
    args: &ConsumeArgs,
    format: OutputFormat,
) -> CliResult<()> {
    let mut tail_state = TailState::new(args.tail);

    while !tail_state.is_done() {
        match consumer.poll_timeout(Duration::from_millis(1000)).await {
            Ok(records) => {
                if records.is_empty() {
                    if tail_state.on_empty_poll() {
                        break;
                    }
                    continue;
                }

                let mut matched_any = false;
                for record in records {
                    if !record_matches_headers(&record, &args.headers) {
                        continue;
                    }
                    matched_any = true;
                    if tail_state.is_done() {
                        break;
                    }
                    print_record(&record, format);
                    tail_state.record_consumed();
                    if tail_state.is_done() {
                        break;
                    }
                }
                if !matched_any && tail_state.on_empty_poll() {
                    break;
                }
            }
            Err(e) => return Err(format!("Poll error: {e}").into()),
        }
    }
    Ok(())
}

fn record_matches_headers(record: &ConsumerRecord, filters: &[(String, String)]) -> bool {
    let headers: Vec<(&str, &[u8])> = record
        .headers
        .iter()
        .map(|header| (header.key.as_str(), header.value.as_ref()))
        .collect();
    headers_match(&headers, filters)
}

fn headers_match(headers: &[(&str, &[u8])], filters: &[(String, String)]) -> bool {
    filters.iter().all(|(key, value)| {
        headers
            .iter()
            .any(|(header_key, header_value)| {
                *header_key == key.as_str() && *header_value == value.as_bytes()
            })
    })
}

fn record_to_json(record: &ConsumerRecord) -> serde_json::Value {
    serde_json::json!({
        "topic": record.topic,
        "partition": record.partition,
        "offset": record.offset,
        "timestamp": record.timestamp,
        "key": record.key.as_ref().map(|k| String::from_utf8_lossy(k).to_string()),
        "payload": record.value.as_ref().map(|v| String::from_utf8_lossy(v).to_string()),
        "headers": record.headers.iter().map(|h| {
            serde_json::json!({
                "key": h.key,
                "value": String::from_utf8_lossy(&h.value)
            })
        }).collect::<Vec<_>>(),
    })
}

fn print_record(record: &ConsumerRecord, format: OutputFormat) {
    match format {
        OutputFormat::Text => {
            println!(
                "{}",
                record
                    .value
                    .as_ref()
                    .map(|v| String::from_utf8_lossy(v).to_string())
                    .unwrap_or_default()
            );
        }
        OutputFormat::Json => {
            let json = record_to_json(record);
            println!(
                "{}",
                serde_json::to_string(&json).unwrap_or_else(|_| json.to_string())
            );
        }
        OutputFormat::Table => {
            let record_json = record_to_json(record);
            let json_str = serde_json::to_string_pretty(&record_json)
                .unwrap_or_else(|_| record_json.to_string());
            match colored_json::to_colored_json(&record_json, colored_json::ColorMode::On) {
                Ok(colored) => println!("{colored}"),
                Err(_) => println!("{json_str}"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tail_zero_is_done_immediately() {
        let state = TailState::new(Some(0));
        assert!(state.is_done());
    }

    #[test]
    fn tail_stops_after_target_records() {
        let mut state = TailState::new(Some(2));
        assert!(!state.is_done());
        state.record_consumed();
        assert!(!state.is_done());
        state.record_consumed();
        assert!(state.is_done());
    }

    #[test]
    fn tail_empty_polls_stop_even_with_zero_consumed() {
        let mut state = TailState::new(Some(1));
        for _ in 0..TAIL_IDLE_POLLS - 1 {
            assert!(!state.on_empty_poll());
        }
        assert!(state.on_empty_poll());
        assert!(!TailState::new(None).on_empty_poll());
    }

    #[test]
    fn header_filter_requires_all_pairs() {
        let headers = [("env", b"prod".as_slice())];
        assert!(headers_match(
            &headers,
            &[("env".to_string(), "prod".to_string())]
        ));
        assert!(!headers_match(
            &headers,
            &[("env".to_string(), "dev".to_string())]
        ));
        assert!(!headers_match(
            &headers,
            &[
                ("env".to_string(), "prod".to_string()),
                ("x".to_string(), "y".to_string())
            ]
        ));
    }
}
