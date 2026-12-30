# Taskite Exporter 指标

Broker 与 PD 共用指标实现，分别在 `monitor/grafana/broker.json` 的 Exporters 分组和 `monitor/grafana/pd.json` 的 PD Exporters 分组展示。

基础标签为 `cluster`、`partition`、`exporter`（分区级聚合指标无 exporter 标签），宿主附加 `broker` 或 `pd_node`。PD 使用 `cluster=placement-driver`、`partition=1`。标签不包含文档 ID、record key、URL、异常文本或凭据。

## 持久确认与运行状态

|                 Prometheus 指标                 |                         含义                         |
|-----------------------------------------------|----------------------------------------------------|
| `taskite_exporter_position`                   | 指定 exporter 的已应用持久确认位点，尚未确认时为 -1                   |
| `taskite_exporter_min_position`               | 当前全部必需 exporter ID 的最小持久确认位点                       |
| `taskite_exporter_committed_position`         | 分区已提交应用日志位置，包含内部位点记录                               |
| `taskite_exporter_lag`                        | 已提交位置与最慢持久确认位置之差，按 0 截断                            |
| `taskite_exporter_usable_disk_bytes`          | 分区数据文件系统可用空间，读取失败为 -1                              |
| `taskite_exporter_last_acknowledged_position` | Runtime 验证并接受的外部确认，尚不代表 UPDATED 已应用                |
| `taskite_exporter_delivery_retries_total`     | Runtime 配置、打开或交付重试次数，`stage=configure/open/export` |
| `taskite_exporter_active`                     | 有效 ACTIVE 角色、容器已打开并正常导出为 1；Follower、暂停、关闭及初始化失败为 0 |

Follower 不调用外部插件，持久位置随复制更新。插件加载失败时仍保留配置 ID 的水位指标和日志保留要求；空配置不注册 exporter 指标。`lag` 是日志坐标差，不能解释为待导出的文档数。

## Elasticsearch 请求与缓冲

|                              Prometheus 指标                               |                         类型与含义                          |
|--------------------------------------------------------------------------|--------------------------------------------------------|
| `taskite_elasticsearch_exporter_flush_duration_seconds`                  | Histogram；每次非空 Bulk 尝试及逐项校验耗时，`result=success/failure` |
| `taskite_elasticsearch_exporter_failed_flush_total`                      | Counter；失败 Bulk 尝试次数，带有限 reason 分类                     |
| `taskite_elasticsearch_exporter_bulk_size`                               | Summary；每次 Bulk 尝试操作数，含失败重试                            |
| `taskite_elasticsearch_exporter_buffer_bytes`                            | Gauge；缓冲完整 NDJSON 的 UTF-8 字节数，含 action 和换行             |
| `taskite_elasticsearch_exporter_buffer_records`                          | Gauge；缓冲尚未成功的操作数                                       |
| `taskite_elasticsearch_exporter_exported_records_total`                  | Counter；整批成功后增加操作数                                     |
| `taskite_elasticsearch_exporter_exported_bytes_total`                    | Counter；整批成功后增加 NDJSON 字节数                             |
| `taskite_elasticsearch_exporter_last_successful_flush_timestamp_seconds` | Gauge；最近一次非空整批成功的 Unix 时间秒数，此前为 0                      |

失败原因限定为 timeout、io、throttled、server、authentication、mapping、response、other。同一失败尝试只计一次。序列化和模板失败发生在 Bulk 之前，通过 delivery retries 和日志观察。

Histogram 导出 `_bucket`、`_count`、`_sum`；Summary 导出 `_count`、`_sum` 和 `_max`。flush 使用 1ms–30s 显式 SLO 桶，不启用自动分位数桶。

成功计数是写操作吞吐，重启或换主后的重复写入也计数，不是唯一文档数。一个 `JOB_BATCH.ACTIVATED` 文档计一个操作。过滤的记录不计入 ES 吞吐和缓冲；被接受的 QUERIED / LISTED EVENT 仍会计入实际写入。

运维可同时观察 active=1、缓冲持续非零、长时间无成功写入、高失败比例、持久位点停滞和磁盘空间。Follower、空闲和主动暂停需区别对待。看板未自动创建告警规则；阈值应结合生产负载确定。

配置与恢复约定见 [Broker / PD 事件导出](exporter.zh-CN.md)。
