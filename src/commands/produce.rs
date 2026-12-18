use bytes::Bytes;
use kafka_client::{Header, Producer, ProducerRecord};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::cli::args::{InputFormat, ProduceArgs};
use crate::cli::output::{self, OutputFormat};
use crate::client::{AdminClient, CliResult};

const BATCH_SIZE: usize = 1000;

pub async fn handle_produce(
    args: ProduceArgs,
    admin: AdminClient,
    format: OutputFormat,
) -> CliResult<()> {
    produce_impl(args, admin, format).await
}

async fn produce_impl(
    args: ProduceArgs,
    admin: AdminClient,
    format: OutputFormat,
) -> CliResult<()> {
    let producer = match admin.create_producer().await {
        Ok(producer) => producer,
        Err(e) => {
            let _ = admin.close().await;
            return Err(e);
        }
    };

    let produce_result = stream_records(&producer, &args, format).await;
    let producer_close: CliResult<()> = producer
        .close()
        .await
        .map_err(|e| format!("Failed to close producer: {e}").into());
    let admin_close = admin.close().await;

    produce_result?;
    producer_close?;
    admin_close?;
    Ok(())
}

async fn stream_records(
    producer: &Producer,
    args: &ProduceArgs,
    format: OutputFormat,
) -> CliResult<()> {
    let stdin = tokio::io::stdin();
    let mut reader = BufReader::new(stdin);
    let mut line = String::new();
    let mut line_no = 0usize;
    let mut batch = Vec::with_capacity(BATCH_SIZE.min(64));
    let mut sent = 0usize;
    let mut failed = 0usize;

    loop {
        line.clear();
        let bytes_read = reader
            .read_line(&mut line)
            .await
            .map_err(|e| format!("Failed to read stdin: {e}"))?;
        if bytes_read == 0 {
            break;
        }
        line_no += 1;
        let trimmed = line.trim_end_matches('\n').trim_end_matches('\r');
        if trimmed.is_empty() {
            continue;
        }

        let record = match args.input {
            InputFormat::Text => build_text_record(args, trimmed),
            InputFormat::Json => build_json_record(args, trimmed)
                .map_err(|e| format!("Invalid JSON input at line {line_no}: {e}"))?,
        };
        batch.push(record);

        if batch.len() >= BATCH_SIZE {
            let (ok, fail) =
                send_records(producer, std::mem::take(&mut batch), format).await?;
            sent += ok;
            failed += fail;
        }
    }

    if !batch.is_empty() {
        let (ok, fail) = send_records(producer, batch, format).await?;
        sent += ok;
        failed += fail;
    }

    if failed > 0 {
        return Err(format!("Failed to deliver {failed} record(s)").into());
    }

    match format {
        OutputFormat::Json => {
            let value = serde_json::json!({
                "status": "ok",
                "topic": args.topic,
                "sent": sent,
            });
            println!("{}", value);
        }
        _ => {
            if sent > 0 {
                output::print_ok(format!("Sent {sent} record(s) to '{}'", args.topic));
            } else {
                output::print_msg("No records sent (empty input).");
            }
        }
    }
    Ok(())
}

async fn send_records(
    producer: &Producer,
    records: Vec<ProducerRecord>,
    format: OutputFormat,
) -> CliResult<(usize, usize)> {
    let deliveries = producer
        .send_batch(records)
        .await
        .map_err(|e| format!("Failed to send batch: {e}"))?;
    let flush_result = producer
        .flush()
        .await
        .map_err(|e| -> crate::client::CliError { format!("Failed to flush: {e}").into() });
    let mut sent = 0usize;
    let mut failed = 0usize;
    for delivery in deliveries {
        match delivery.await {
            Ok(meta) => {
                sent += 1;
                if format != OutputFormat::Json {
                    println!(
                        "Sent record to partition {} at offset {}.",
                        meta.partition, meta.offset
                    );
                }
            }
            Err(e) => {
                failed += 1;
                eprintln!("Failed to deliver record: {e}");
            }
        }
    }
    flush_result?;
    Ok((sent, failed))
}

fn build_text_record(args: &ProduceArgs, value: &str) -> ProducerRecord {
    let mut record =
        ProducerRecord::new(&args.topic, Bytes::copy_from_slice(value.as_bytes()));
    let headers: Vec<Header> = args
        .headers
        .iter()
        .map(|(key, value)| Header {
            key: key.clone(),
            value: Bytes::copy_from_slice(value.as_bytes()),
        })
        .collect();
    if !headers.is_empty() {
        record.headers = headers;
    }
    apply_cli_key_partition(&mut record, args);
    record
}

fn build_json_record(args: &ProduceArgs, line: &str) -> Result<ProducerRecord, String> {
    let value: Value = serde_json::from_str(line).map_err(|e| e.to_string())?;
    let object = value
        .as_object()
        .ok_or_else(|| "expected a JSON object".to_string())?;
    let value_field = object
        .get("value")
        .or_else(|| object.get("payload"))
        .or_else(|| object.get("message"))
        .ok_or_else(|| "missing 'value', 'payload' or 'message' field".to_string())?;

    let mut record = match value_field {
        Value::Null => ProducerRecord::tombstone(&args.topic),
        Value::String(text) => {
            ProducerRecord::new(&args.topic, Bytes::copy_from_slice(text.as_bytes()))
        }
        other => ProducerRecord::new(&args.topic, Bytes::from(other.to_string())),
    };

    if let Some(key) = object.get("key") {
        match key {
            Value::Null => {}
            Value::String(text) => {
                record = record.with_key(Bytes::copy_from_slice(text.as_bytes()));
            }
            other => record = record.with_key(Bytes::from(other.to_string())),
        }
    }
    if let Some(timestamp) = object.get("timestamp")
        && !timestamp.is_null()
    {
        let timestamp = timestamp
            .as_i64()
            .ok_or_else(|| "timestamp must be an integer".to_string())?;
        record = record.with_timestamp(timestamp);
    }
    if let Some(partition) = object.get("partition")
        && !partition.is_null()
    {
        let partition = partition
            .as_i64()
            .ok_or_else(|| "partition must be an integer".to_string())?;
        let partition = i32::try_from(partition)
            .map_err(|_| "partition is out of range".to_string())?;
        record = record.with_partition(partition);
    }

    let mut headers = parse_json_headers(object.get("headers"))?;
    headers.extend(args.headers.iter().map(|(key, value)| Header {
        key: key.clone(),
        value: Bytes::copy_from_slice(value.as_bytes()),
    }));
    if !headers.is_empty() {
        record = record.with_headers(headers);
    }
    apply_cli_key_partition(&mut record, args);
    Ok(record)
}

fn apply_cli_key_partition(record: &mut ProducerRecord, args: &ProduceArgs) {
    if let Some(key) = &args.key {
        record.key = Some(Bytes::copy_from_slice(key.as_bytes()));
    }
    if let Some(partition) = args.partition {
        record.partition = Some(partition);
    }
}

fn parse_json_headers(headers: Option<&Value>) -> Result<Vec<Header>, String> {
    let Some(headers) = headers else {
        return Ok(Vec::new());
    };
    match headers {
        Value::Null => Ok(Vec::new()),
        Value::Object(map) => Ok(map
            .iter()
            .map(|(key, value)| Header {
                key: key.clone(),
                value: Bytes::from(json_scalar_to_string(value)),
            })
            .collect()),
        Value::Array(items) => items
            .iter()
            .map(|item| {
                let object = item
                    .as_object()
                    .ok_or_else(|| "each header must be an object".to_string())?;
                let key = object
                    .get("key")
                    .and_then(Value::as_str)
                    .ok_or_else(|| "header key must be a string".to_string())?;
                let value = object
                    .get("value")
                    .map(json_scalar_to_string)
                    .unwrap_or_default();
                Ok(Header {
                    key: key.to_string(),
                    value: Bytes::from(value),
                })
            })
            .collect(),
        _ => Err("headers must be an object or an array".to_string()),
    }
}

fn json_scalar_to_string(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(input: InputFormat) -> ProduceArgs {
        ProduceArgs {
            topic: "events".to_string(),
            key: None,
            partition: None,
            headers: Vec::new(),
            input,
        }
    }

    #[test]
    fn json_record_supports_message_and_key() {
        let record = build_json_record(
            &args(InputFormat::Json),
            r#"{"key":"user1","message":"login event"}"#,
        )
        .unwrap();
        assert_eq!(record.topic, "events");
        assert_eq!(record.key.as_deref(), Some(b"user1".as_slice()));
        assert_eq!(record.value.as_deref(), Some(b"login event".as_slice()));
    }

    #[test]
    fn json_record_supports_tombstone_and_headers() {
        let record = build_json_record(
            &args(InputFormat::Json),
            r#"{"key":"user1","payload":null,"headers":{"event":"delete"}}"#,
        )
        .unwrap();
        assert!(record.value.is_none());
        assert_eq!(record.headers.len(), 1);
        assert_eq!(record.headers[0].key, "event");
        assert_eq!(record.headers[0].value.as_ref(), b"delete");
    }

    #[test]
    fn json_record_rejects_missing_value() {
        let err = build_json_record(&args(InputFormat::Json), r#"{"key":"user1"}"#)
            .expect_err("missing value must fail");
        assert!(err.contains("missing"), "unexpected: {err}");
    }
}
