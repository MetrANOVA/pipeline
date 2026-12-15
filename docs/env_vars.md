# Environment Variables

This document describes all environment variables used by the MetrANOVA Pipeline system. Variables are organized by component.

## General Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `DEBUG` | `false` | Enable debug logging. Set to `true` or `1` to enable |
| `PIPELINE_YAML` | (none) | Path to YAML pipeline configuration file. Required if not passed via `--pipeline` argument |

## Docker Compose Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `PIPELINE_ENV_FILE` | `.env` | Path to environment file to load for the generic `pipeline` service |
| `PIPELINE_REPLICAS` | `1` | Number of pipeline replicas to deploy |

## ClickHouse Connection

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_HOST` | `localhost` | ClickHouse server hostname |
| `CLICKHOUSE_PORT` | `8123` | ClickHouse server port (8123 for HTTP, 9440 for HTTPS) |
| `CLICKHOUSE_DATABASE` | `default` | ClickHouse database name |
| `CLICKHOUSE_USERNAME` | `default` | ClickHouse username |
| `CLICKHOUSE_PASSWORD` | (empty) | ClickHouse password |
| `CLICKHOUSE_SECURE` | `false` | Enable HTTPS connection |
| `CLICKHOUSE_CLUSTER_NAME` | (none) | ClickHouse cluster name for distributed operations |
| `CLICKHOUSE_SKIP_DB_CREATE` | `false` | Skip automatic database creation on startup |

## ClickHouse Table Names

### Data Tables

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_FLOW_TABLE` | `data_flow` | Network flow data table |
| `CLICKHOUSE_IF_TRAFFIC_TABLE` | `data_interface_traffic` | Interface traffic statistics table |
| `CLICKHOUSE_RAW_KAFKA_TABLE` | `data_kafka_message` | Raw Kafka messages table |

### Metadata Tables

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_IF_METADATA_TABLE` | `meta_interface` | Interface metadata table |
| `CLICKHOUSE_DEVICE_METADATA_TABLE` | `meta_device` | Device metadata table |
| `CLICKHOUSE_ORGANIZATION_METADATA_TABLE` | `meta_organization` | Organization metadata table |
| `CLICKHOUSE_CIRCUIT_METADATA_TABLE` | `meta_circuit` | Circuit metadata table |
| `CLICKHOUSE_AS_METADATA_TABLE` | `meta_as` | Autonomous System metadata table |
| `CLICKHOUSE_IP_METADATA_TABLE` | `meta_ip` | IP address metadata table |
| `CLICKHOUSE_APPLICATION_METADATA_TABLE` | `meta_application` | Application metadata table |
| `CLICKHOUSE_SCIREG_METADATA_TABLE` | `meta_ip_scireg` | Science Registry IP metadata table |
| `CLICKHOUSE_SCINET_METADATA_TABLE` | `meta_ip_scinet` | SCINet booth metadata table |
| `CLICKHOUSE_CRIC_IP_METADATA_TABLE` | `meta_ip_cric` | CRIC IP metadata table |

## ClickHouse Writer Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_BATCH_SIZE` | `1000` | Number of records to batch before inserting |
| `CLICKHOUSE_BATCH_TIMEOUT` | `30.0` | Maximum seconds to wait before flushing batch |
| `CLICKHOUSE_FLUSH_INTERVAL` | `0.1` | Interval in seconds between flush checks |

## ClickHouse Table Configuration

### Replication Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_REPLICATION` | `false` | Enable table replication |
| `CLICKHOUSE_REPLICA_PATH` | `/clickhouse/tables/{shard}/{database}/{table}` | ZooKeeper path for replicated tables |
| `CLICKHOUSE_REPLICA_NAME` | `{replica}` | Replica name identifier |

### Distributed Table Settings

Distributed tables are query routers (ClickHouse `Distributed` engine) that fan out reads to the local tables on every shard/replica in the cluster. They let tools like Grafana query a single table (e.g. `data_flow_distributed`) instead of wrapping reads in `clusterAllReplicas()`/`remote()`. Data is still inserted into the local tables; the Distributed companion is read-only. These are only created when `CLICKHOUSE_CLUSTER_NAME` is set **and** the relevant distributed flag is enabled.

`CLICKHOUSE_DISTRIBUTED` is the global default. When it is enabled (and a cluster is configured), Distributed companions are created for the **flow table** and its **materialized view** tables. Each has a per-table flag that overrides the global default (and a `*_DISTRIBUTED_TABLE` to override the generated name); MV flags follow the per-window pattern documented under [Per-Window Materialized View Settings](#per-window-materialized-view-settings).

Metadata tables are intentionally **not** distributed. They are reference tables that exist in full on every shard (so dictionary/JOIN enrichment resolves locally), and a `Distributed` union over them would return one copy of each row per shard. Query the local `meta_*` table directly - it is identical on every node. Other data tables (interface traffic, raw kafka, generic metrics) are likewise not distributed.

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_DISTRIBUTED` | `false` | Global default: create Distributed companion tables for the flow and MV tables (cluster only) |
| `CLICKHOUSE_DISTRIBUTED_SUFFIX` | `_distributed` | Suffix appended to a local table name to form the Distributed table name |
| `CLICKHOUSE_DISTRIBUTED_SHARDING_KEY` | `rand()` | Sharding key expression used in the `Distributed` engine definition |
| `CLICKHOUSE_FLOW_DISTRIBUTED` | (global default) | Create a Distributed companion for the flow table |
| `CLICKHOUSE_FLOW_DISTRIBUTED_TABLE` | `data_flow_distributed` | Override the flow Distributed table name |

### Table TTL Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_FLOW_TTL` | `30 DAY` | TTL for flow data table |
| `CLICKHOUSE_FLOW_TTL_COLUMN` | `start_time` | Column to use for flow TTL |
| `CLICKHOUSE_IF_TRAFFIC_TTL` | `180 DAY` | TTL for interface traffic table |
| `CLICKHOUSE_IF_TRAFFIC_TTL_COLUMN` | `start_time` | Column to use for interface traffic TTL |
| `CLICKHOUSE_METADATA_TTL` | (none) | TTL for metadata tables |

### Table Partitioning

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_FLOW_PARTITION_BY` | `toYYYYMMDD(start_time)` | Partition expression for flow table |
| `CLICKHOUSE_IF_TRAFFIC_PARTITION_BY` | `toYYYYMMDD(start_time)` | Partition expression for interface traffic table |

## ClickHouse Flow Processing

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_FLOW_TYPE` | `unknown` | Flow data type identifier |
| `CLICKHOUSE_FLOW_EXTENSIONS` | (none) | Comma-separated list of flow extensions to enable (e.g., `bgp,ipv4,ipv6,mpls`) |
| `CLICKHOUSE_FLOW_IP_REF_EXTENSIONS` | (none) | Comma-separated list of IP reference extensions (e.g., `scireg`) |
| `CLICKHOUSE_FLOW_IP_TO_AS_LOOKUP_ORDER` | `meta_ip` | Comma-separated preference order of IP metadata tables to use for AS lookups when AS is not provided in flow record (e.g., `meta_ip,meta_ip_scireg,meta_ip_cric`) |
| `CLICKHOUSE_FLOW_POLICY_AUTO_SCOPES` | `true` | Automatically determine policy scopes from BGP communities |
| `CLICKHOUSE_FLOW_POLICY_COMMUNITY_SCOPE_MAP` | (none) | Map BGP communities to policy scopes (format: `community:scope,community:scope`) |
| `CLICKHOUSE_FLOW_DROP_RESERVED_ASN` | `false` | Drop a flow (PMAcctFlowProcessor only) when its resolved src or dst AS number is unset or an IANA Special-Purpose AS Number that never identifies a real organization: `0`, `23456` (AS_TRANS), `64496`-`64511` (16-bit documentation), `64512`-`65534` (16-bit private use), `65535`, `65536`-`65551` (32-bit documentation), `4200000000`-`4294967294` (32-bit private use), or `4294967295`. Does NOT drop AS 112 (the AS112 project), which is real/routed despite also being special-purpose |

## ClickHouse Materialized Views

Materialized views provide pre-aggregated data for faster queries. Each materialized view type can have multiple aggregation windows defined.

### Flow Materialized View Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_FLOW_MV_BY_EDGE_AS` | (none) | Comma-separated list of aggregation windows for edge AS materialized views (e.g., `5m,1h,1d,1w`) |
| `CLICKHOUSE_FLOW_MV_BY_INTERFACE` | (none) | Comma-separated list of aggregation windows for interface materialized views (e.g., `5m,1h,1d`) |
| `CLICKHOUSE_FLOW_MV_BY_IP_VERSION` | (none) | Comma-separated list of aggregation windows for IP version materialized views (e.g., `1h,1d,1w`) |
| `CLICKHOUSE_FLOW_MV_ANONYMIZED` | (none) | Comma-separated list of aggregation windows for anonymized flow materialized views (e.g., `5m,1h,1d`) |

### Per-Window Materialized View Settings

For each materialized view type and aggregation window (replace `{MV_TYPE}` with `EDGE_AS`, `INTERFACE`, `IP_VERSION`, or `ANONYMIZED`, and `{WINDOW}` with the uppercase window like `5M`, `1H`, `1D`, `1W`, `1MO`, `1Y`):

| Variable Pattern | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_TABLE` | `data_flow_by_{type}_{window}` | Custom table name for the materialized view |
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_TTL` | `5 YEAR` | TTL for materialized view table |
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_TTL_COLUMN` | `start_time` | Column to use for TTL calculation |
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_PARTITION_BY` | `toYYYYMMDD(start_time)` | Partition expression for materialized view table |
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_POLICY_LEVEL` | `tlp:green` | Policy level override for aggregated data |
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_POLICY_SCOPE` | `comm:re` | Policy scope override (comma-separated list) |
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_POLICY_OVERRIDE` | `true` | Enable policy override for this materialized view |
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_DISTRIBUTED` | (global default) | Create a Distributed companion for this materialized view table (cluster only) |
| `CLICKHOUSE_FLOW_MV_BY_{MV_TYPE}_{WINDOW}_DISTRIBUTED_TABLE` | `data_flow_by_{type}_{window}_distributed` | Custom name for the Distributed companion table |

### Anonymized Materialized View IP Masking

The `ANONYMIZED` materialized view masks source, destination, and peer IP addresses by zeroing the host bits, preserving only a leading network prefix. The prefix lengths are configurable per aggregation window. Addresses are stored as IPv6, so IPv4 addresses are mapped to `::ffff:0:0/96` — an IPv4 `/N` corresponds to an IPv6 prefix of `96+N`. Multicast/reserved ranges (`224.0.0.0/4`, `ff00::/8`, `2002::/16`) are passed through unmasked.

| Variable Pattern | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_FLOW_MV_ANONYMIZED_{WINDOW}_IPV4_PREFIX` | `117` | IPv6 prefix length (leading bits preserved) when masking IPv4 addresses. Default `117` keeps `117 - 96 = 21` IPv4 host bits, i.e. an IPv4 `/21` |
| `CLICKHOUSE_FLOW_MV_ANONYMIZED_{WINDOW}_IPV6_PREFIX` | `48` | IPv6 prefix length (leading bits preserved) when masking IPv6 addresses, i.e. an IPv6 `/48` |


## ClickHouse Flow Stitching

`FlowStitchingProcessor` reconstructs full flow records from individual flow-cache export slices -- the netflow/sflow equivalent of Logstash's `aggregate` filter. Slices sharing the same fingerprint (device, source/destination IP and port, protocol, ingress/egress interface) are accumulated in memory and merged into a single record once the flow goes idle past `INACTIVITY_TIMEOUT` or exceeds `MAX_TIMEOUT`, rather than being written to ClickHouse as separate rows. A background sweep thread checks for idle/expired flows every `SWEEP_INTERVAL` seconds. The stitched record also carries `packets_per_second` and `bits_per_second` -- integer-truncated averages over the full flow (`packet_count`/`duration` and `bit_count`/`duration`, or `0` when duration is `0`), matching Logstash's aggregate filter. Every record also carries `flow_hash`, a stable 64-bit hash of its fingerprint tuple (device, source/destination IP and port, protocol, ingress/egress interface) -- the same fields used to stitch slices together -- so downstream queries can group or join rows belonging to the same flow without reconstructing that tuple themselves. Accumulator state is kept in memory only and any flow still accumulating at process restart is lost, not flushed.

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_FLOW_STITCH_ENABLED` | `false` | Master on/off switch. Off by default: when `false`, this processor never matches a message, creates no table, and starts no background sweep thread |
| `CLICKHOUSE_FLOW_STITCH_TABLE` | `data_flow_stitched` | Table for completed, stitched flow records |
| `CLICKHOUSE_FLOW_STITCH_TTL` | `5 YEAR` | TTL for the stitched flow table |
| `CLICKHOUSE_FLOW_STITCH_TTL_COLUMN` | `start_time` | Column to use for TTL calculation |
| `CLICKHOUSE_FLOW_STITCH_PARTITION_BY` | `toYYYYMMDD(start_time)` | Partition expression for the stitched flow table |
| `CLICKHOUSE_FLOW_STITCH_INACTIVITY_TIMEOUT` | `630` | Seconds of wall-clock inactivity before an in-progress flow is flushed as complete |
| `CLICKHOUSE_FLOW_STITCH_MAX_TIMEOUT` | `86400` | Maximum flow duration in seconds (event-time span between first and last slice); flows exceeding this are flushed even while still active |
| `CLICKHOUSE_FLOW_STITCH_SWEEP_INTERVAL` | `30` | Seconds between background sweeps that check for idle/expired flows |
| `CLICKHOUSE_FLOW_STITCH_ANONYMIZE` | `yes` | Whether to anonymize `src_ip`/`dst_ip`/`peer_ip` in stitched records (masking host bits per the prefix lengths below). `yes` by default, matching this processor's original behavior; set to `no` to write full, unmasked addresses instead |
| `CLICKHOUSE_FLOW_STITCH_IPV4_PREFIX` | `117` | IPv6 prefix length (leading bits preserved) when masking IPv4 addresses in stitched records, same scheme as the [anonymized materialized views](#anonymized-materialized-view-ip-masking). Has no effect when `CLICKHOUSE_FLOW_STITCH_ANONYMIZE=no` |
| `CLICKHOUSE_FLOW_STITCH_IPV6_PREFIX` | `48` | IPv6 prefix length (leading bits preserved) when masking IPv6 addresses in stitched records. Has no effect when `CLICKHOUSE_FLOW_STITCH_ANONYMIZE=no` |
| `CLICKHOUSE_FLOW_STITCH_MIN_BYTES` | `0` | Drop a completed flow instead of writing it if its total size is smaller than this many bytes. Accepts a bare byte count or a size with a binary-unit suffix (`K`/`KB`, `M`/`MB`, `G`/`GB`, `T`/`TB`, case-insensitive, 1024-based -- e.g. `10M`). `0` (default) keeps every flow, however small |
| `CLICKHOUSE_FLOW_STITCH_MIN_DURATION` | `0.1` | Drop a completed flow instead of writing it if its duration (seconds) is less than or equal to this value. Filters out single-sample/near-instant flows. `0` (or negative) disables this filter entirely, including for a literal duration-0 flow |

`FlowStitchingProcessor` is already wired into `pipelines/data_flow.yml`, alongside `PMAcctFlowProcessor`. It stays inert (no table, no thread, no matching) until `CLICKHOUSE_FLOW_STITCH_ENABLED=true` is set -- see `conf.example/envs/data_flow.env`, where these variables live alongside the rest of the flow pipeline's config. Compose only loads one pipeline-specific env file per pipeline (`PIPELINE_ENV_FILE`, alongside `base.env`), so these variables belong in that same file rather than a separate one that would never get loaded.

## ClickHouse Dictionary Settings

Dictionaries provide fast lookup capabilities for metadata enrichment. Each metadata type can have its own dictionary configuration.

### Application Dictionary

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_APPLICATION_DICTIONARY_ENABLED` | `true` | Enable application metadata dictionary creation |
| `CLICKHOUSE_APPLICATION_DICTIONARY_NAME` | `meta_application_dict` | Dictionary name for application lookups |
| `CLICKHOUSE_APPLICATION_DICTIONARY_LIFETIME_MIN` | `600` | Minimum cache lifetime in seconds (10 minutes) |
| `CLICKHOUSE_APPLICATION_DICTIONARY_LIFETIME_MAX` | `3600` | Maximum cache lifetime in seconds (1 hour) |

### AS Dictionary

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_AS_DICTIONARY_ENABLED` | `true` | Enable AS metadata dictionary creation |
| `CLICKHOUSE_AS_DICTIONARY_NAME` | `meta_as_dict` | Dictionary name for AS lookups |
| `CLICKHOUSE_AS_DICTIONARY_LIFETIME_MIN` | `600` | Minimum cache lifetime in seconds (10 minutes) |
| `CLICKHOUSE_AS_DICTIONARY_LIFETIME_MAX` | `3600` | Maximum cache lifetime in seconds (1 hour) |

## ClickHouse Metadata Processing

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_METADATA_FORCE_UPDATE` | `false` | Force metadata updates even if no changes detected |
| `CLICKHOUSE_AS_METADATA_EXTENSIONS` | (none) | Comma-separated list of AS metadata extensions (e.g., `peeringdb`) |
| `CLICKHOUSE_IF_METADATA_EXTENSIONS` | (none) | Comma-separated list of interface metadata extensions (e.g., `sap,vrtr,vrtr_interface`) |

## BMP Processor Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `BMP_PEER_DNS_LOOKUP` | `true` | Enable reverse-DNS lookups for `peer_hostname` in all BMP processors. Set to `false`, `0`, or `no` to disable and store the peer IP string instead. |

## BMP Route Views

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_BMP_ROUTE_MATERIALIZED_VIEWS` | `latest` | Comma-separated list of BMP route materialized views to create. Supported value: `latest`. Set empty to disable. |
| `CLICKHOUSE_BMP_ROUTE_VIEWS` | `adj_rib_in_pre,adj_rib_in_post` | Comma-separated list of regular BMP route views to create. Supported values: `adj_rib_in_pre`, `adj_rib_in_post`. Set empty to disable or provide one value to install only that view. |
| `CLICKHOUSE_BMP_ROUTE_TTL_COLUMN` | `export_time` | Timestamp column used as the basis for BMP route table TTL |
| `CLICKHOUSE_BMP_ROUTE_PARTITION_BY` | `toYYYYMMDD(export_time)` | Partition expression for the BMP route table |

## ClickHouse Processor Policy Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_POLICY_ORIGINATOR` | `unknown` | Default policy originator identifier |
| `CLICKHOUSE_POLICY_LEVEL` | `tlp:amber` | Default Traffic Light Protocol (TLP) level |
| `CLICKHOUSE_POLICY_SCOPE` | (none) | Default policy scope |

## ClickHouse Metric Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_METRIC_RESOURCE_NAME` | (none) | Resource name for metric identification |
| `METRANOVA_IF_TRAFFIC_INTERVAL` | `30` | Interface traffic collection interval in seconds |

## ClickHouse Consumer Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_CONSUMER_UPDATE_INTERVAL` | `-1` | Seconds between consumer updates (-1 to disable periodic updates) |
| `CLICKHOUSE_CONSUMER_TABLES` | (empty) | Comma-separated list of tables to consume. Supports key specifications (e.g., `table:key1:key2` or `table:@special_key`) |

## ClickHouse Cacher Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `CLICKHOUSE_CACHER_TABLES` | (empty) | Comma-separated list of tables to cache. Supports key specifications (e.g., `table:key1:key2:key3`) |
| `CLICKHOUSE_CACHER_MAX_SIZE` | `100000000` | Maximum number of cache entries (100 million) |
| `CLICKHOUSE_CACHER_MAX_TTL` | `86400` | Cache entry TTL in seconds (1 day) |
| `CLICKHOUSE_CACHER_REFRESH_INTERVAL` | `600` | Seconds between cache refresh operations |
| `CLICKHOUSE_RANGED_CACHER_CONFIGS` | (empty) | Comma-separated ranged mappings in the format `lookup_table:clickhouse_table:min_col:max_col:key_col:val_col` ( `clickhouse_table:min_col:max_col:key_col:val_col` is also supported) |
| `CLICKHOUSE_RANGED_CACHER_LOOKUP_TABLE` | `CLICKHOUSE_RANGED_CACHER_TABLE` | Fallback lookup-table alias used as the local cache key |
| `CLICKHOUSE_RANGED_CACHER_TABLE` | `meta_application_dict` | Fallback single ranged table name when `CLICKHOUSE_RANGED_CACHER_CONFIGS` is unset |
| `CLICKHOUSE_RANGED_CACHER_MIN_COLUMN` | `port_range_min` | Fallback minimum port column name |
| `CLICKHOUSE_RANGED_CACHER_MAX_COLUMN` | `port_range_max` | Fallback maximum port column name |
| `CLICKHOUSE_RANGED_CACHER_KEY_COLUMN` | `protocol` | Fallback key column name for the first cache key |
| `CLICKHOUSE_RANGED_CACHER_VAL_COLUMN` | `id` | Fallback value column name stored at `key -> port` |
| `CLICKHOUSE_RANGED_CACHER_KEY_COLUMN` | `protocol` | Fallback key column name (used when `CLICKHOUSE_RANGED_CACHER_KEY_COLUMN` is unset) |
| `CLICKHOUSE_RANGED_CACHER_ID_COLUMN` | `id` | Fallback value column name (used when `CLICKHOUSE_RANGED_CACHER_VAL_COLUMN` is unset) |

## Kafka Consumer Settings

### Connection

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Comma-separated list of Kafka broker addresses |
| `KAFKA_TOPIC` | `metranova_flow` | Kafka topic to consume |
| `KAFKA_CONSUMER_GROUP` | `ch-writer-group` | Consumer group ID |

### SASL/PLAIN Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_SASL_USERNAME` | (none) | SASL username for Kafka authentication |
| `KAFKA_SASL_PASSWORD` | (none) | SASL password for Kafka authentication |

When both `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD` are set, the connector uses SASL/PLAIN authentication. If `KAFKA_SSL_CA_LOCATION` exists, it uses `SASL_SSL`; otherwise it falls back to `SASL_PLAINTEXT`.

### SSL/TLS Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_SSL_CA_LOCATION` | `/app/conf/certificates/ca-cert` | Path to CA certificate file |
| `KAFKA_SSL_CERTIFICATE_LOCATION` | `/app/conf/certificates/client-cert` | Path to client certificate file |
| `KAFKA_SSL_KEY_LOCATION` | `/app/conf/certificates/client-key` | Path to client private key file |
| `KAFKA_SSL_KEY_PASSWORD` | (none) | Password for client private key |
| `KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM` | `https` | SSL endpoint verification algorithm |

### Consumer Tuning

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_AUTO_OFFSET_RESET` | `latest` | Offset reset policy (`earliest` or `latest`) |
| `KAFKA_ENABLE_AUTO_COMMIT` | `true` | Enable automatic offset commits |
| `KAFKA_AUTO_COMMIT_INTERVAL_MS` | `5000` | Auto commit interval in milliseconds |
| `KAFKA_SESSION_TIMEOUT_MS` | `30000` | Session timeout in milliseconds |
| `KAFKA_HEARTBEAT_INTERVAL_MS` | `10000` | Heartbeat interval in milliseconds |
| `KAFKA_MAX_POLL_INTERVAL_MS` | `300000` | Maximum poll interval in milliseconds |
| `KAFKA_FETCH_MIN_BYTES` | `1` | Minimum bytes to fetch per request |
| `KAFKA_FETCH_MAX_BYTES` | `52428800` | Maximum bytes to fetch per request (50MB) |

## Redis Connection

| Variable | Default | Description |
|----------|---------|-------------|
| `REDIS_HOST` | `localhost` | Redis server hostname |
| `REDIS_PORT` | `6379` | Redis server port |
| `REDIS_DB` | `0` | Redis database number |
| `REDIS_PASSWORD` | (none) | Redis password |

## Redis Consumer Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `REDIS_CONSUMER_UPDATE_INTERVAL` | `-1` | Seconds between consumer updates (-1 to disable) |
| `REDIS_CONSUMER_TABLES` | (empty) | Comma-separated list of Redis hash tables to consume |

## Redis Processor Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `REDIS_IF_METADATA_TABLE` | `meta_interface_cache` | Interface metadata cache table name |
| `REDIS_IF_METADATA_EXPIRES` | `86400` | Interface metadata cache expiration in seconds (1 day) |
| `REDIS_TELEGRAF_LOOKUP_TABLE_EXPIRES` | `86400` | Telegraf lookup table expiration in seconds (1 day) |

## HTTP Consumer Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `HTTP_CONSUMER_ENV_PREFIX` | (empty) | Environment variable prefix for HTTP consumer (allows multiple HTTP consumers) |
| `HTTP_CONSUMER_UPDATE_INTERVAL` | `-1` | Seconds between HTTP fetch operations (-1 to disable) |
| `HTTP_CONSUMER_URLS` | (empty) | Comma-separated list of URLs to fetch |
| `HTTP_TIMEOUT` | `30` | HTTP request timeout in seconds |
| `HTTP_SSL_VERIFY` | `false` | Enable SSL certificate verification |
| `HTTP_HEADERS` | (empty) | Additional HTTP headers (format: `Header1:Value1,Header2:Value2`) |

## File Consumer Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `FILE_CONSUMER_ENV_PREFIX` | (empty) | Environment variable prefix for file consumer (allows multiple file consumers) |
| `FILE_CONSUMER_UPDATE_INTERVAL` | `-1` | Seconds between file reads (-1 to disable periodic reading) |
| `FILE_CONSUMER_PATHS` | (empty) | Comma-separated list of file paths to read |
| `FILE_PROCESSORS` | (empty) | Comma-separated list of file processor classes |

## File Writer Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `PICKLE_FILE_DIRECTORY` | `caches` | Directory for pickle file output |
| `IP_FILE_USE_SIMPLE_FILE_NAME` | `true` | Use simplified file naming for IP cache files |

## IP Cacher Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `IP_CACHER_TABLES` | (empty) | Comma-separated list of tables to load into IP trie cache |
| `IP_CACHER_DIR` | `caches` | Directory containing IP trie cache files |
| `IP_CACHER_REFRESH_INTERVAL` | `600` | Seconds between IP cache refresh operations |

## CAIDA Organization/AS Metadata Consumer

| Variable | Default | Description |
|----------|---------|-------------|
| `CAIDA_ORG_AS_CONSUMER_UPDATE_INTERVAL` | `-1` | Seconds between CAIDA data updates |
| `CAIDA_ORG_AS_CONSUMER_AS_TABLE` | `meta_as` | AS metadata table name |
| `CAIDA_ORG_AS_CONSUMER_ORG_TABLE` | `meta_organization` | Organization metadata table name |
| `CAIDA_ORG_AS_CONSUMER_AS2ORG_FILE` | `/app/caches/caida_as_org2info.jsonl` | CAIDA AS-to-Org mapping file |
| `CAIDA_ORG_AS_CONSUMER_PEERINGDB_FILE` | `/app/caches/caida_peeringdb.json` | PeeringDB data file |
| `CAIDA_ORG_AS_CONSUMER_CUSTOM_AS_FILE` | (none) | Custom AS additions YAML file |
| `CAIDA_ORG_AS_CONSUMER_CUSTOM_ORG_FILE` | (none) | Custom organization additions YAML file |

## IP Geolocation Metadata Consumer

| Variable | Default | Description |
|----------|---------|-------------|
| `IP_GEO_CSV_CONSUMER_UPDATE_INTERVAL` | `-1` | Seconds between IP geolocation data updates |
| `IP_GEO_CSV_CONSUMER_TABLE` | `meta_ip` | IP metadata table name |
| `IP_GEO_CSV_CONSUMER_ASN_FILES` | `/app/caches/ip_geo_asn.csv` | Comma-separated list of ASN block CSV files |
| `IP_GEO_CSV_CONSUMER_LOCATION_FILES` | `/app/caches/ip_geo_location.csv` | Comma-separated list of location CSV files |
| `IP_GEO_CSV_CONSUMER_IP_BLOCK_FILES` | `/app/caches/ip_geo_ip_blocks.csv` | Comma-separated list of IP block CSV files |
| `IP_GEO_CSV_CONSUMER_CUSTOM_IP_FILE` | (none) | Custom IP additions YAML file |

## Telegraf Processor Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `TELEGRAF_IFMIB_NAME` | `snmp_if` | Telegraf measurement name for IF-MIB data |
| `TELEGRAF_IFMIB_IFNAME_LOOKUP_TABLE` | `ifindex_to_ifname` | Redis lookup table for ifIndex to ifName mapping |
| `TELEGRAF_IFMIB_USE_SHORT_DEVICE_NAME` | `true` | Use short hostname for device names |
| `TELEGRAF_MAPPINGS_PATH` | /app/conf/metranova_pipeline/telegraf_mappings.yml` | Path to Telegraf field mappings YAML file |

## Environment Variable Prefixes

Several consumers support environment variable prefixes to allow multiple instances with different configurations:

- **`HTTP_CONSUMER_ENV_PREFIX`**: Prepended to HTTP consumer variables (e.g., `SCIREG_HTTP_CONSUMER_URLS`)
- **`FILE_CONSUMER_ENV_PREFIX`**: Prepended to file consumer variables (e.g., `SCINET_FILE_CONSUMER_PATHS`)

## Example Usage

### Running a Flow Data Pipeline

```bash
export PIPELINE_YAML=/app/pipelines/data_flow.yml
export KAFKA_TOPIC=stardust_flow
export CLICKHOUSE_FLOW_TABLE=data_flow
export CLICKHOUSE_CACHER_TABLES=meta_as,meta_device:@loopback_ip
python bin/run.py
```

### Running with Docker Compose

```bash
PIPELINE_ENV_FILE=envs/data_flow.env docker compose run --rm pipeline
```

### Running Multiple Pipeline Replicas

```bash
PIPELINE_ENV_FILE=envs/data_flow.env PIPELINE_REPLICAS=10 docker compose up -d pipeline
```

## Table Specification Format

Several environment variables support special table specification formats for advanced key-based lookups:

### Basic Format

```
TABLE_NAME
```

Simple table name without any key specifications.

### Multi-Key Format

```
TABLE_NAME:key1:key2:key3
```

Specifies a composite key for lookups. The cacher/consumer will build keys by concatenating the specified field values with colons as separators.

**Example:**
```bash
CLICKHOUSE_CACHER_TABLES=meta_interface:device_id:flow_index:edge
```

This creates cache keys like `device123:5:true` for lookups.

### Array Key Prefix: `@`

```
TABLE_NAME:@array_field
```

The `@` prefix indicates key should be created for each item in an an array field.

**Example:**
```bash
CLICKHOUSE_CACHER_TABLES=meta_device:@loopback_ip
```

Grabs the array field loopback_ip and creates a key for each items in the array.

### Combining Multiple Table Specifications

You can specify multiple tables with different key formats in a comma-separated list:

```bash
CLICKHOUSE_CACHER_TABLES=meta_as,meta_device:@loopback_ip,meta_interface:device_id:flow_index:edge
```

This example:
1. Caches `meta_as` with default primary key
2. Caches `meta_device` with special `@loopback_ip` key
3. Caches `meta_interface` with composite key of `device_id:flow_index:edge`

### Applicable Variables

This table specification format is supported by:

- `CLICKHOUSE_CONSUMER_TABLES`
- `CLICKHOUSE_CACHER_TABLES`
- `IP_CACHER_TABLES`
