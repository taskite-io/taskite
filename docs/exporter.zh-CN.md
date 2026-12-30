# Broker / PD 事件导出

## 配置入口

Broker 使用 `taskite.broker.exporters`，PD 使用 `taskite.pd.exporters`。两者都是以 exporter ID 为键的动态配置 Map，与 `backpressure` 同级。所有分区副本必须使用相同 ID、插件和参数。

打包的 `application-broker.yaml` / `application-placement-driver.yaml` 默认包含 `elasticsearch`，分别使用 `taskite-broker-record` / `taskite-pd-record` 前缀，连接 `http://localhost:9200`，只导出 EVENT。`dist/src/main/config/*.yaml.template` 提供空 Map 和完整注释示例。Spring 多配置源会合并 Map：高优先级 `exporters: {}` 不会清除低优先级已存在的 ID；部署时应在实际加载的配置源中移除不需要的条目，避免误认为空 Map 已停用默认 exporter。

```yaml
taskite:
  broker:
    exporters:
      elasticsearch:
        class-name: io.taskite.exporter.elasticsearch.ElasticsearchExporter
        start-positions: {}
        args:
          url: http://localhost:9200
          bulk-size: 1000
          bulk-bytes: 5242880
          response-bytes: 16777216
          flush-interval: PT1S
          request-timeout: PT10S
          retry-delay: PT1S
          retry-max-delay: PT30S
          blocked-retry-delay: PT30S
          index:
            prefix: taskite-broker-record
            schema-version: 1
            create-template: true
            command: false
            event: true
            rejection: false
            records:
              job: true
              job-batch: true
              job-yield: true
              incident: true
              variable: true
              variable-document: true
              command-distribution: true
              job-subscription: true
              job-subscription-deletion: true
```

PD 的配置形状相同，默认选择 topology、broker-registration、worker-registration、command-distribution、job-subscription、job-subscription-deletion、job-subscription-mirror、timer、job-yield、partition-change、member-change。未显式开启的类型不导出，内部 `EXPORTER_POSITION` 永不导出。Broker 不选择由 PD 持有的 timer。

外部插件可增加 `jar-path`；`args` 为插件参数，支持外部 YAML 和完整 `--taskite.pd.exporters.<id>...` / `--taskite.broker.exporters.<id>...` 命令行路径，不进入固定环境变量目录。认证参数为 `args.username` / `args.password`，不要把凭据放入 URL。可选 `index.retention` 使用 ILM，默认关闭；`enabled: true` 时需提供 `policy-name`。

## Taskite record 适配

- Job 导出 `subscriptionKey`，嵌套 JOB_BATCH 中同样使用 Job JSON 视图；变量为可检索对象。`JOB_BATCH.ACTIVATED` 保留激活历史。
- Variable / VariableDocument 使用 `jobKey`。Variable 的任意形状 value 转为稳定 JSON 文本，避免不同事件的 ES 类型冲突。
- 任务订阅包含 clusterId、tenantId、name、jobType、variables、retries 和 priority；订阅删除包含 subscriptionKey。订阅 variables 保持原有字符串形式。
- CommandDistribution 支持 Taskite 的订阅 payload、分发状态、目标列表和查询列表。订阅镜像具有独立模板。
- Timer 按 Taskite 的 name、type、expression、jobTypes、timeZone、occurrence 等字段导出。
- 开启 rejection 导出时，空 record 保留为 `{}`，避免空载荷阻塞导出位点。
- 外部 JSON 视图不改变既有 record 的 MessagePack、二进制编码、copy 或业务状态机。新增内部位点类型使用 Taskite 的 `ValueType.EXPORTER_POSITION=18`。

索引命名为 `<prefix>-v<schema-version>-<value_type>-yyyy-MM-dd`（UTC），文档 ID 为 `clusterKey:partitionId:position`。首次接受记录时安装全部已启用模板；固定 mapping 随模块打包。相同日志记录重投覆盖同一个文档。

## 确认、恢复与日志保留

只有 Leader 进行外部导出。外部确认通过 `UPDATE → UPDATED → Applier` 写入 Raft，按 clusterKey、partitionId、exporterId 隔离，校验前一确认位点和记录边界。Follower 通过复制更新位点；新 Leader 从持久位点继续，允许重复投递。

Bulk 必须 HTTP 响应合法且逐项成功才确认整批。部分失败、认证失败、mapping 错误或超限记录都不会跳过；重试保留原始批次内容。导出不会阻塞业务处理线程，但未确认记录会阻止安全快照推进，故障持续期间需关注日志增长与剩余磁盘。

快照包含 exporter manifest，校验确认水位与最后非内部记录边界。新 ID 遇到已裁剪历史会进入 `NEEDS_BOOTSTRAP`，不伪造历史确认；具有有效证明的其他 ID 继续运行。如果允许历史缺口，可配置 `start-positions: {1: 123}`，其中 123 必须是日志报告的该分区真实应用快照边界 C，不能使用 Raft index 或当前最新位点。PD 分区 ID 为 1。已有确认不会被该配置覆盖。

更换同一 ID 的过滤条件或索引 schema 不会补导已确认记录。移除 ID 会清理它的持久状态；重新加入仍须满足历史可读性要求。

## 指标与实现位置

Broker / PD Grafana 的 Exporters / PD Exporters 分组已接入持久位点、滞后、磁盘剩余、Bulk 吞吐、延迟、失败、缓冲和重试。`taskite_exporter_last_acknowledged_position` 表示外部确认，`taskite_exporter_position` 表示已应用的持久确认，两者不可替代。PD 指标带 `pd_node`，Broker 沿用 `broker` 标签。

主要代码：`exporter-api`、`exporters/exporter-runtime`、`exporters/exporter-elasticsearch`；宿主接入为 `BrokerPartitionServices` 和 `PlacementDriverRaftRuntime`。只读确认状态由 `PartitionStorage.getExporterState()` 提供，状态写入随处理事务提交。

真实 ES 验证使用 `-Dtaskite.es.integration=true -Dtaskite.es.url=http://localhost:9200` 启用 `ElasticsearchExporterIntegrationTest`；默认测试使用本地 HTTP 模拟端，不等同于真实 ES mapping 和搜索验收。

## 验证命令

导出器、位点存储、快照保护、Broker / PD 恢复和配置绑定的定向回归：

```shell
mvn -pl dist -am -Dfrontend.skip=true \
  -Dtest=RecordJsonMapperTest,ExporterStateTest,JRaftSnapshotStorageValidationTest,ExporterRepositoryTest,ExporterRuntimeTest,RecordDeliveryCursorTest,PlacementDriverExporterRuntimeTest,ConfigurationHierarchyTest,ElasticsearchExporterTest,ElasticsearchClientTest,ElasticsearchSchemaManagerTest,BatchRetryStateTest \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

真实 Elasticsearch 8.19.10 的模板安装、Bulk 写入和搜索验证：

```shell
mvn -pl exporters/exporter-elasticsearch -am \
  -Dtest=ElasticsearchExporterIntegrationTest \
  -Dtaskite.es.integration=true -Dtaskite.es.url=http://localhost:9200 \
  -Dsurefire.failIfNoSpecifiedTests=false test
```

集成测试使用独立的 `taskite-validation-*` 前缀，结束后仅清理该次测试创建的索引与模板。覆盖拓扑多态记录、嵌套 Job 激活、任意变量值，以及 Taskite 订阅、订阅删除、镜像、定时器和任务关联字段。
