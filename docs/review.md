# kfk 实现审查与优化建议

审查日期：2026-12-18  
审查范围：`kfk` 当前工作区，包含已完成的 `kafka_client 0.11` 适配修改。

## 总体评价

项目结构清晰，按 `cli` / `commands` / `client` / `config` 分层，整体约 2100 行代码；主题、生产消费、消费组、配置和补全命令都已具备基本功能。

当前主要问题集中在三类：

1. 部分 admin 操作没有正确处理底层返回的错误或结果字段；
2. 一些 CLI 参数被接受但实际没有生效；
3. 配置安全、退出码、输出格式和文档一致性仍有明显改进空间。

本次审查前已完成的 `kafka_client 0.11` 适配包括：

- `topic create` / `topic delete` 改用 `kafka_client::admin::AdminClient` 的 controller 路由与 `NOT_CONTROLLER` 重试；
- 错误信息显示 Kafka 错误名称、错误码和描述（例如 `NOT_CONTROLLER (error code 41)`）；
- `SASL_PLAINTEXT` 分支显式调用 `allow_plaintext_sasl()`；
- 适配 `producer` / `consumer` 返回 `Result`、`ConsumerRecord.value: Option<Bytes>`、`GroupOffset` 字段为 `Option<i64>` 等 API 变化。

---

## P0：正确性与安全问题

### 1. `node ls` 的 controller 标记错误

位置：`src/client/admin.rs:148-171`

当前逻辑把 metadata 返回的第一个 broker 标记为 controller，并额外执行了一次重复的 metadata refresh：

```rust
if let Some(controller) = result.first().cloned()
    && let Some(b) = result.iter_mut().find(|b| b.id == controller.id)
{
    b.is_controller = true;
}
```

应改为通过 `metadata().get_controller_id()` 获取真实 controller id，再匹配对应 broker；同时去掉重复的 refresh。

### 2. TLS 域名硬编码为 `"localhost"`，`--tls-insecure` 实际无效

位置：

- `src/client/factory.rs:124-136`
- `src/cli/args.rs` 中的 `tls_insecure`
- `src/config/model.rs` 中的 `TlsConfig`

所有 TLS 连接都固定使用：

```rust
domain: "localhost".to_string()
```

但 `kafka_client::TlsConfig.domain` 会用于 SNI 和证书主机名校验，连接真实 broker 时很可能因为证书域名不匹配而失败。

另外，kfk 的 `--tls-insecure` 没有传递到 `kafka_client::TlsConfig`，而当前 `kafka_client::TlsConfig` 也没有 insecure 字段。需要二选一：

1. 在 kafka_client 中补充 insecure 校验开关并让 kfk 正确传递；
2. 删除 `--tls-insecure` 及 README 中的相关说明。

建议同时增加 `--tls-domain`，或从 broker 地址自动推导证书域名。

### 3. 命令失败时进程退出码仍为 0

位置：

- `src/main.rs:31-80`
- 各 `commands/*.rs` 的 `handle_*` 函数

命令处理函数内部捕获错误后只调用 `output::print_err`，不返回错误；`main` 也不会根据执行结果设置退出码。线上 `kfk topic create` 失败时虽然输出 `ERROR: ...`，但 shell 仍看到成功，脚本无法判断。

建议让所有命令处理函数返回 `CliResult<()>`，由 `main` 统一打印错误并返回非零退出码；最好按设计文档区分配置错误、连接错误和一般错误。

### 4. Consumer group 相关错误被吞掉

位置：

- `src/client/admin.rs:174-232`
- `src/commands/group.rs:73-100`

具体问题：

- `group commit` 忽略 `commit_offsets()` 返回的逐分区 `OffsetCommitResult`，即使 broker 拒绝也打印成功；
- `list_groups()` 忽略 `GroupList.errors`；
- `fetch_group_offsets()` 忽略 `GroupOffsets.errors`；
- `describe_group()` 不检查 `AdminGroupDescription.error_code`，对不存在的 group 也会打印空结果。

这些位置需要显式检查返回结果；存在错误时应返回非零错误，至少不能把失败显示为成功。

### 5. 配置文件损坏被静默吞掉，且密码明文权限过宽

位置：`src/config/loader.rs:14-33`

当前代码：

```rust
let content = std::fs::read_to_string(&path).unwrap_or_default();
toml::from_str(&content).unwrap_or_default()
```

TOML 读取或解析失败时会直接退化为默认 `local` 集群；如果接下来执行 `config add-cluster`，还会用默认配置覆盖原文件，导致用户已有配置丢失。

另外，`save_config` 直接覆盖写入，未设置文件权限，`~/.kfk/config.toml` 中的 SASL 密码可能被同机其他用户读取。

建议：

- `load_config` 返回 `Result`，区分“文件不存在”和“文件损坏”；
- 使用临时文件 + rename 做原子写入；
- Unix 下目录权限 0700、配置文件权限 0600；
- SASL 密码支持环境变量或隐藏输入，避免出现在命令行参数和 shell history 中。

### 6. 多个 CLI 参数是静默 no-op

位置：

- `src/cli/args.rs` 的 `ProduceArgs.input`、`ConsumeArgs.headers`
- `src/commands/produce.rs`
- `src/commands/consume.rs`

目前以下参数没有实际效果：

- `produce --input json`：`InputFormat` 已定义但 produce 完全没读取，JSON 输入仍按文本逐行发送；
- `consume --header k:v`：`ConsumeArgs.headers` 定义了但没有做过滤；
- `consume --partition` 在 group 模式下被忽略；
- `--tls-insecure` 无效（见第 2 条）。

建议要么实现这些功能，要么在参数校验阶段明确报错或删除参数，避免用户误以为功能已生效。

---

## P1：一致性与体验优化

### 7. 配置优先级与文档不一致

位置：

- `src/config/mod.rs`
- `src/commands/config.rs`
- `docs/design.md`

问题包括：

- 设计文档声称支持 `KFK_BROKERS` 环境变量，但代码没有读取；
- 使用 `--cluster` 加载配置文件时，命令行传入的 `--security-protocol`、`--tls`、`--sasl-*` 全部被忽略；而 `--brokers` 临时模式会应用这些参数；
- `config add-cluster` 不会像临时模式那样根据 SASL 参数自动升级 security protocol；
- `config add-cluster --tls-insecure` 不会保存该设置；
- `config list` 把 `SASL_PLAINTEXT` 也显示成 `(TLS)`（`src/commands/config.rs:118-128`）。

建议统一配置解析优先级、参数覆盖规则和展示文案。

### 8. 输出格式体系不统一

位置：

- `src/cli/output.rs`
- `src/cli/args.rs` 的 `consume::OutputFormat`

`consume` 使用独立的 `Pretty/Text` 枚举；其他命令内部定义了 `Table/Json`，但 CLI 没有暴露 `--output json`，JSON 分支实际上是死代码。

`print_items` 在空结果时会直接输出 `No items found.`，即使将来支持 JSON 也不会输出 `[]`。

建议统一为全局 `-o/--output table|json|text`，并让所有命令的 DTO 都支持 JSON 输出，便于脚本处理。

### 9. 部分命令返回的数据不完整

位置：

- `src/client/admin.rs`

具体问题：

- `topic describe` 的 `configs` 永远是空数组；
- `group describe` 的 `coordinator` 和 member `assignment` 永远为空；
- `group ls` 的 `members` 永远是 0；
- `list_topics` 使用 metadata 全量列表，未过滤内部 topic，而 `kafka_client` 的 `admin().list_topics()` 已经过滤内部 topic。

建议优先复用 `kafka_client` 的 `list_topics`、`describe_topics`、`describe_configs` 等高层 API，减少手工组装。

### 10. 文档与实现漂移

README 和 `docs/design.md` 中描述但当前未完全实现或行为不一致的内容包括：

- `produce --input json`
- `consume --header`
- `topic create --config`
- consume 的数字 offset
- `--output json`
- `KFK_BROKERS` 环境变量
- 设计文档中的退出码约定

建议每完成一项修复就同步更新文档，或先删除尚未支持的功能描述。

---

## P2：性能与工程化

### 11. `consume --tail` 边界问题和清理流程

位置：`src/commands/consume.rs:79-149`

问题包括：

- `--tail 0` 会先进入等待消息的流程，永远不触发 `consumed >= 0` 的退出检查；
- 空 topic 上 `--tail N` 因为 `empty_polls` 只在 `consumed > 0` 后开始累计，会无限挂起；
- `poll_timeout` 出错只打印 `Poll error` 后 `break`，最终仍返回 `Ok(())`，退出码为 0；
- 达到 tail 数量时直接 `admin.close()` 返回，没有显式关闭 consumer，可能没有触发最终提交和离开 group 的完整流程；
- `--header` 过滤和 group 模式下的 `--partition` 处理未完成。

建议统一清理路径：先 `consumer.close()`，再关闭 client；出错时向上返回错误。

### 12. produce 性能与错误处理

位置：`src/commands/produce.rs:22-72`

问题包括：

- async 函数中使用同步 `std::io::stdin().read_line`，数据量大时会阻塞 tokio worker；可改用 `tokio::io::stdin` 或 `spawn_blocking`；
- 每条记录调用一次 `send().await`，吞吐量一般，可考虑批量 `send_batch`；
- `send` 失败只 `eprintln!`，最终仍可能返回成功；建议记录失败条数并在失败时返回错误。

### 13. 重复代码与无用依赖

位置：

- `src/client/admin.rs`
- `src/client/factory.rs:108-121`
- `Cargo.toml`

具体问题：

- `AdminClient::create_producer` 和 `factory::create_producer` 各有一份 producer 配置，factory 中的函数还是 `dead_code`，建议合并；
- `thiserror` 已声明依赖但未使用，应接入统一错误类型或移除；
- kfk 当前没有测试覆盖，建议至少为配置解析、错误格式化、tail 边界和输出格式化补充单元测试。

### 14. 性能优化点

- `show_offsets(None)` 对每个 group 串行调用 `fetch_group_offsets`（`src/commands/group.rs:127-139`），group 较多时较慢，可以限制并发数量或分批请求；
- `list_brokers` 的重复 metadata refresh、`list_topics` 的额外 refresh 可以合并；
- 长连接 consume 当前 metadata TTL 为 30 秒，可根据命令场景评估是否调整。

---

## 建议实施顺序

### 第一批：P0 正确性与安全

1. 修复 `list_brokers` 的 controller 判断并去掉重复 refresh；
2. 处理 TLS domain、`--tls-domain` 和 `--tls-insecure`；
3. 统一错误传播和进程退出码；
4. 补齐 consumer group 相关错误检查；
5. 改造配置加载错误处理、原子写入和文件权限。

### 第二批：CLI 一致性与功能补全

1. 实现或显式拒绝 `--input json`、`--header`、group 模式 `--partition`；
2. 统一全局输出格式，支持 JSON 输出；
3. 补齐 topic config、group coordinator/assignment、list members 等数据；
4. 同步 README 和设计文档。

### 第三批：性能与测试

1. 修复 `consume --tail` 边界和资源清理；
2. 改进 produce 的异步 stdin 和批量发送；
3. 并行化多 group offset 查询；
4. 清理重复代码、无用依赖并补充测试。

每次修改后建议继续验证：

```bash
cargo +stable clippy --target aarch64-unknown-linux-musl -- -D warnings
cargo +stable build --release --target aarch64-unknown-linux-musl
```
