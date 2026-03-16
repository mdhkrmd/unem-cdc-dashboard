from __future__ import annotations

import json
import re
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import requests

from sink_registry import list_sink_targets


def _normalize_connector_runtime_status(status_data: Dict[str, Any]) -> str:
    state = "failed"
    conn_state = status_data.get("connector", {}).get("state", "").upper()
    tasks = status_data.get("tasks", [])

    if conn_state == "RUNNING":
        state = "running"
        for task in tasks:
            task_state = (task.get("state") or "").upper()
            if task_state == "FAILED":
                return "failed"
            if task_state == "PAUSED":
                state = "paused"
    elif conn_state == "PAUSED":
        state = "paused"
    elif conn_state == "FAILED":
        state = "failed"

    return state


def _infer_db_type(connector_name: str, connector_class: str) -> str:
    lower_name = connector_name.lower()
    lower_class = connector_class.lower()

    if "mirror" in lower_class:
        return "Kafka"
    if "postgres" in lower_name:
        return "PostgreSQL"
    if "mariadb" in lower_name:
        return "MariaDB"
    if "mysql" in lower_name:
        return "MySQL"
    if "mssql" in lower_name or "sqlserver" in lower_name:
        return "SQL Server"
    if "oracle" in lower_name:
        return "Oracle"
    if "clickhouse" in lower_name:
        return "ClickHouse"
    if "mongo" in lower_name:
        return "MongoDB"
    return "Unknown"


def _http_get_json(url: str, timeout: int = 10) -> Any:
    response = requests.get(url, timeout=timeout)
    response.raise_for_status()
    return response.json()


def _http_post_json(url: str, payload: Dict[str, Any], timeout: int = 15) -> Any:
    response = requests.post(url, json=payload, timeout=timeout)
    if response.status_code not in (200, 201):
        try:
            detail = response.json()
        except Exception:
            detail = response.text or "Unknown error"
        raise ValueError(f"Create connector gagal: {detail}")
    return response.json()


def _http_delete_json(url: str, timeout: int = 15) -> Any:
    response = requests.delete(url, timeout=timeout)
    if response.status_code not in (200, 202, 204):
        try:
            detail = response.json()
        except Exception:
            detail = response.text or "Unknown error"
        raise ValueError(f"Delete connector gagal: {detail}")

    if not response.text:
        return {"status": "accepted"}

    try:
        return response.json()
    except Exception:
        return {"message": response.text}


def list_connectors_tool(base_url: str) -> Dict[str, Any]:
    connectors_list = _http_get_json(f"{base_url}/connectors", timeout=10)
    result: List[Dict[str, Any]] = []

    for name in connectors_list:
        encoded_name = quote(str(name).strip(), safe="")
        status_data = _http_get_json(f"{base_url}/connectors/{encoded_name}/status", timeout=10)
        config_data = _http_get_json(f"{base_url}/connectors/{encoded_name}/config", timeout=10)

        connector_type = status_data.get("type", "source")
        connector_class = str(config_data.get("connector.class") or "")
        topic_prefix = (config_data.get("topic.prefix") or "").strip()
        table_include_list = (config_data.get("table.include.list") or "").strip()

        if connector_type == "source" and topic_prefix and table_include_list:
            topic = f"{topic_prefix}.{table_include_list}"
        else:
            topic = (
                config_data.get("topics")
                or config_data.get("topics.regex")
                or config_data.get("topic.prefix")
                or config_data.get("topic")
                or "-"
            )

        result.append(
            {
                "name": name,
                "type": connector_type,
                "dbType": _infer_db_type(str(name), connector_class),
                "connectorClass": connector_class,
                "topic": str(topic),
                "status": _normalize_connector_runtime_status(status_data),
            }
        )

    return {
        "count": len(result),
        "items": result,
    }


def get_connector_status_tool(base_url: str, connector_name: str) -> Dict[str, Any]:
    encoded_name = quote(connector_name.strip(), safe="")
    status_data = _http_get_json(f"{base_url}/connectors/{encoded_name}/status", timeout=10)
    return {
        "name": connector_name,
        "status": _normalize_connector_runtime_status(status_data),
        "details": status_data,
    }


def get_connector_config_tool(base_url: str, connector_name: str) -> Dict[str, Any]:
    encoded_name = quote(connector_name.strip(), safe="")
    config_data = _http_get_json(f"{base_url}/connectors/{encoded_name}/config", timeout=10)
    return {
        "name": connector_name,
        "config": config_data,
    }


def get_connector_trace_log_tool(base_url: str, connector_name: str) -> Dict[str, Any]:
    encoded_name = quote(connector_name.strip(), safe="")
    status_data = _http_get_json(f"{base_url}/connectors/{encoded_name}/status", timeout=10)

    traces: List[Dict[str, Any]] = []
    for task in status_data.get("tasks", []):
        trace = (task.get("trace") or "").strip()
        if not trace:
            continue
        traces.append(
            {
                "task": task.get("id"),
                "state": task.get("state"),
                "worker_id": task.get("worker_id"),
                "trace": trace,
            }
        )

    connector_trace = (status_data.get("connector", {}).get("trace") or "").strip()
    return {
        "name": connector_name,
        "status": _normalize_connector_runtime_status(status_data),
        "connectorTrace": connector_trace or None,
        "taskTraces": traces,
    }


def list_sink_targets_tool() -> Dict[str, Any]:
    items = list_sink_targets()
    return {
        "count": len(items),
        "items": items,
    }


def create_connector_tool(base_url: str, connector_name: str, config: Dict[str, Any]) -> Dict[str, Any]:
    if not connector_name.strip():
        raise ValueError("connector_name wajib diisi")
    if not config:
        raise ValueError("config wajib diisi")

    payload = {
        "name": connector_name.strip(),
        "config": config,
    }
    data = _http_post_json(f"{base_url}/connectors", payload, timeout=15)
    return {
        "message": f"Connector '{connector_name.strip()}' berhasil dibuat",
        "data": data,
    }


def delete_connector_tool(base_url: str, connector_name: str) -> Dict[str, Any]:
    normalized_name = connector_name.strip()
    if not normalized_name:
        raise ValueError("connector_name wajib diisi")

    encoded_name = quote(normalized_name, safe="")
    data = _http_delete_json(f"{base_url}/connectors/{encoded_name}", timeout=15)
    return {
        "message": f"Connector '{normalized_name}' berhasil dihapus",
        "data": data,
    }


def _required_fields_for_profile(profile: str) -> List[str]:
    profile_map = {
        "source_postgres": [
            "name",
            "connector.class",
            "database.hostname",
            "database.port",
            "database.user",
            "database.password",
            "database.dbname",
            "topic.prefix",
            "schema.include.list",
            "table.include.list",
        ],
        "source_mysql": [
            "name",
            "connector.class",
            "database.hostname",
            "database.port",
            "database.user",
            "database.password",
            "database.server.id",
            "topic.prefix",
            "table.include.list",
        ],
        "source_mssql": [
            "name",
            "connector.class",
            "database.hostname",
            "database.port",
            "database.user",
            "database.password",
            "database.names",
            "topic.prefix",
            "table.include.list",
        ],
        "source_oracle": [
            "name",
            "connector.class",
            "database.hostname",
            "database.port",
            "database.user",
            "database.password",
            "database.dbname",
            "topic.prefix",
            "table.include.list",
        ],
        "sink_jdbc": [
            "name",
            "connector.class",
            "topics",
            "connection.url",
            "connection.username",
            "connection.password",
            "insert.mode",
            "primary.key.mode",
            "primary.key.fields",
            "table.name.format",
        ],
        "sink_clickhouse": [
            "name",
            "connector.class",
            "topics",
            "hostname",
            "port",
            "database",
            "username",
            "password",
            "topic2TableMap",
        ],
        "sink_kafka_mirror": [
            "name",
            "connector.class",
            "tasks.max",
            "source.cluster.bootstrap.servers",
            "target.cluster.bootstrap.servers",
            "topics",
        ],
    }
    return profile_map.get(profile, [])


def validate_connector_config_tool(profile: str, config: Dict[str, Any]) -> Dict[str, Any]:
    required_fields = _required_fields_for_profile(profile)
    missing_fields = [
        field for field in required_fields if not str(config.get(field) or "").strip()
    ]
    warnings: List[str] = []

    connector_class = str(config.get("connector.class") or "")
    if profile.startswith("source_") and "debezium" not in connector_class.lower():
        warnings.append("Connector source CDC biasanya memakai class Debezium.")
    if profile == "sink_jdbc" and "JdbcSinkConnector" not in connector_class:
        warnings.append("Profile sink_jdbc biasanya memakai JdbcSinkConnector.")
    if profile == "sink_kafka_mirror" and "MirrorSourceConnector" not in connector_class:
        warnings.append("Profile sink_kafka_mirror biasanya memakai MirrorSourceConnector.")

    topics = str(config.get("topics") or "").strip()
    if profile.startswith("sink_") and not topics:
        warnings.append("Connector sink umumnya perlu field topics.")

    table_include_list = str(config.get("table.include.list") or "").strip()
    if profile.startswith("source_") and not table_include_list:
        warnings.append("Connector source CDC biasanya perlu table.include.list.")

    return {
        "profile": profile,
        "isValid": len(missing_fields) == 0,
        "missingFields": missing_fields,
        "warnings": warnings,
    }


def _extract_error_patterns(trace_text: str) -> List[str]:
    lower_trace = trace_text.lower()
    findings: List[str] = []

    if "connection refused" in lower_trace:
        findings.append("Target host/port tidak bisa dijangkau dari Kafka Connect.")
    if "authentication failed" in lower_trace or "login failed" in lower_trace:
        findings.append("Kemungkinan username/password salah atau user belum diberi akses yang cukup.")
    if "permission denied" in lower_trace or "not authorized" in lower_trace:
        findings.append("Ada indikasi privilege/authorization belum cukup.")
    if "timeout" in lower_trace:
        findings.append("Terjadi timeout; periksa network path, firewall, atau beban service.")
    if "unknown topic" in lower_trace or "topicauthorizationexception" in lower_trace:
        findings.append("Topic Kafka tidak ditemukan atau connector tidak punya hak akses ke topic tersebut.")
    if "schema" in lower_trace and "history" in lower_trace:
        findings.append("Masalah kemungkinan terkait schema history topic atau schema registry/history configuration.")
    if "replication" in lower_trace and "slot" in lower_trace:
        findings.append("Untuk PostgreSQL, cek replication slot/publication dan privilege REPLICATION.")
    if "cdc" in lower_trace and "not enabled" in lower_trace:
        findings.append("CDC pada source database kemungkinan belum di-enable.")
    if "table" in lower_trace and "not found" in lower_trace:
        findings.append("Table/include list kemungkinan salah atau object belum ada.")
    if "driver" in lower_trace and "class" in lower_trace:
        findings.append("Driver/connector class kemungkinan tidak tersedia pada worker Kafka Connect.")

    return findings


def diagnose_connector_issue_tool(base_url: str, connector_name: str) -> Dict[str, Any]:
    status_info = get_connector_status_tool(base_url, connector_name)
    config_info = get_connector_config_tool(base_url, connector_name)
    trace_info = get_connector_trace_log_tool(base_url, connector_name)

    all_traces = []
    if trace_info.get("connectorTrace"):
        all_traces.append(str(trace_info["connectorTrace"]))
    all_traces.extend(str(item.get("trace") or "") for item in trace_info.get("taskTraces", []))
    combined_trace = "\n\n".join(item for item in all_traces if item.strip())
    patterns = _extract_error_patterns(combined_trace)

    connector_class = str(config_info.get("config", {}).get("connector.class") or "")
    recommendations: List[str] = []
    if not patterns and status_info["status"] == "running":
        recommendations.append("Connector terlihat running; jika ada masalah data, cek topic output dan sink target.")
    if "JdbcSinkConnector" in connector_class:
        recommendations.append("Periksa connection.url, primary.key.fields, insert.mode, dan delete.enabled pada sink JDBC.")
    if "postgresql" in connector_class.lower():
        recommendations.append("Periksa publication, replication slot, wal_level=logical, dan privilege REPLICATION.")
    if "mysql" in connector_class.lower() or "mariadb" in connector_class.lower():
        recommendations.append("Periksa binlog, server-id, serta privilege REPLICATION SLAVE/CLIENT dan SELECT.")
    if "sqlserver" in connector_class.lower():
        recommendations.append("Periksa apakah CDC sudah enable di database/tabel dan user punya VIEW SERVER/DATABASE STATE.")
    if "oracle" in connector_class.lower():
        recommendations.append("Periksa mode connector Oracle, privilege LogMiner, supplemental logging, dan konfigurasi CDB/PDB.")
    if "clickhouse" in connector_class.lower():
        recommendations.append("Periksa topic2TableMap, hostname/port ClickHouse, dan user target sink.")
    if "mirror" in connector_class.lower():
        recommendations.append("Periksa source.cluster.bootstrap.servers, target.cluster.bootstrap.servers, dan topic yang direplikasi.")

    top_trace_excerpt = None
    if combined_trace:
        compact_trace = re.sub(r"\s+", " ", combined_trace).strip()
        top_trace_excerpt = compact_trace[:600]

    return {
        "name": connector_name,
        "status": status_info["status"],
        "connectorClass": connector_class,
        "findings": patterns,
        "recommendations": recommendations,
        "traceExcerpt": top_trace_excerpt,
        "hasTrace": bool(combined_trace),
    }


def generate_source_connector_config_tool(
    source_type: str,
    connector_name: str,
    host: str,
    port: str,
    database: str,
    username: str,
    password: str,
    schema: Optional[str] = None,
    table: Optional[str] = None,
    topic_prefix: Optional[str] = None,
) -> Dict[str, Any]:
    source_key = source_type.strip().lower()
    safe_topic_prefix = (topic_prefix or "dbz").strip() or "dbz"
    schema_name = (schema or "").strip()
    table_name = (table or "").strip()

    if source_key == "postgresql":
        return {
            "profile": "source_postgres",
            "config": {
                "name": connector_name,
                "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
                "database.hostname": host,
                "database.port": port or "5432",
                "database.user": username,
                "database.password": password,
                "database.dbname": database,
                "topic.prefix": safe_topic_prefix,
                "schema.include.list": schema_name or "public",
                "table.include.list": f"{schema_name or 'public'}.{table_name}" if table_name else "",
                "snapshot.mode": "initial",
                "plugin.name": "pgoutput",
            },
        }

    if source_key in {"mysql", "mariadb"}:
        connector_class = (
            "io.debezium.connector.mariadb.MariaDbConnector"
            if source_key == "mariadb"
            else "io.debezium.connector.mysql.MySqlConnector"
        )
        return {
            "profile": f"source_{source_key}",
            "config": {
                "name": connector_name,
                "connector.class": connector_class,
                "database.hostname": host,
                "database.port": port or ("3307" if source_key == "mariadb" else "3306"),
                "database.user": username,
                "database.password": password,
                "database.server.id": "184054",
                "database.include.list": database,
                "topic.prefix": safe_topic_prefix,
                "table.include.list": f"{database}.{table_name}" if table_name else "",
                "snapshot.mode": "initial",
            },
        }

    if source_key in {"sql server", "sqlserver", "mssql"}:
        return {
            "profile": "source_mssql",
            "config": {
                "name": connector_name,
                "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
                "database.hostname": host,
                "database.port": port or "1433",
                "database.user": username,
                "database.password": password,
                "database.names": database,
                "topic.prefix": safe_topic_prefix,
                "table.include.list": table_name,
                "snapshot.mode": "initial",
            },
        }

    if source_key == "oracle":
        return {
            "profile": "source_oracle",
            "config": {
                "name": connector_name,
                "connector.class": "io.debezium.connector.oracle.OracleConnector",
                "database.hostname": host,
                "database.port": port or "1521",
                "database.user": username,
                "database.password": password,
                "database.dbname": database,
                "topic.prefix": safe_topic_prefix,
                "table.include.list": table_name,
                "snapshot.mode": "initial",
            },
        }

    raise ValueError(f"Unsupported source type: {source_type}")


def generate_sink_connector_config_tool(
    sink_type: str,
    connector_name: str,
    topics: str,
    destination_host: str,
    destination_port: str,
    database: str,
    username: str,
    password: str,
    table_name: Optional[str] = None,
) -> Dict[str, Any]:
    sink_key = sink_type.strip().lower()

    if sink_key in {"postgresql", "mysql", "mariadb", "sql server", "sqlserver", "mssql", "oracle"}:
        jdbc_driver_map = {
            "postgresql": (
                "jdbc:postgresql",
                "org.postgresql.Driver",
                "org.hibernate.dialect.PostgreSQLDialect",
                "5432",
            ),
            "mysql": (
                "jdbc:mysql",
                "com.mysql.cj.jdbc.Driver",
                "org.hibernate.dialect.MySQLDialect",
                "3306",
            ),
            "mariadb": (
                "jdbc:mariadb",
                "org.mariadb.jdbc.Driver",
                "org.hibernate.dialect.MariaDBDialect",
                "3307",
            ),
            "sql server": (
                "jdbc:sqlserver",
                "com.microsoft.sqlserver.jdbc.SQLServerDriver",
                "org.hibernate.dialect.SQLServerDialect",
                "1433",
            ),
            "sqlserver": (
                "jdbc:sqlserver",
                "com.microsoft.sqlserver.jdbc.SQLServerDriver",
                "org.hibernate.dialect.SQLServerDialect",
                "1433",
            ),
            "mssql": (
                "jdbc:sqlserver",
                "com.microsoft.sqlserver.jdbc.SQLServerDriver",
                "org.hibernate.dialect.SQLServerDialect",
                "1433",
            ),
            "oracle": (
                "jdbc:oracle:thin:@",
                "oracle.jdbc.OracleDriver",
                "org.hibernate.dialect.OracleDialect",
                "1521",
            ),
        }
        prefix, driver, dialect, default_port = jdbc_driver_map[sink_key]
        if sink_key == "oracle":
            connection_url = f"{prefix}{destination_host}:{destination_port or default_port}/{database}"
        else:
            connection_url = f"{prefix}://{destination_host}:{destination_port or default_port}/{database}"

        return {
            "profile": "sink_jdbc",
            "config": {
                "name": connector_name,
                "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
                "tasks.max": "1",
                "topics": topics,
                "connection.url": connection_url,
                "connection.username": username,
                "connection.password": password,
                "connection.driver": driver,
                "hibernate.dialect": dialect,
                "insert.mode": "upsert",
                "delete.enabled": "true",
                "primary.key.mode": "record_key",
                "primary.key.fields": "id",
                "schema.evolution": "basic",
                "table.name.format": table_name or "cdc_sink_table",
            },
        }

    if sink_key == "clickhouse":
        mapped_table = table_name or "cdc_sink_table"
        return {
            "profile": "sink_clickhouse",
            "config": {
                "name": connector_name,
                "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
                "topics": topics,
                "hostname": destination_host,
                "port": destination_port or "8123",
                "database": database,
                "username": username,
                "password": password,
                "ssl": "false",
                "exactlyOnce": "false",
                "topic2TableMap": f"{topics}={mapped_table}",
            },
        }

    if sink_key in {"kafka", "mirror"}:
        return {
            "profile": "sink_kafka_mirror",
            "config": {
                "name": connector_name,
                "connector.class": "org.apache.kafka.connect.mirror.MirrorSourceConnector",
                "tasks.max": "1",
                "source.cluster.alias": "source",
                "target.cluster.alias": "sink",
                "source.cluster.bootstrap.servers": database,
                "target.cluster.bootstrap.servers": destination_host,
                "topics": topics,
            },
        }

    raise ValueError(f"Unsupported sink type: {sink_type}")


def lookup_cdc_docs_tool(topic: str) -> Dict[str, Any]:
    docs_map = {
        "postgresql": [
            "Role Debezium perlu LOGIN dan REPLICATION.",
            "wal_level harus logical.",
            "Grant CONNECT, USAGE schema, dan SELECT pada tabel yang akan di-capture.",
        ],
        "mysql": [
            "User Debezium perlu SELECT, SHOW DATABASES, REPLICATION SLAVE, dan REPLICATION CLIENT.",
            "Pastikan binlog aktif dan privilege sudah di-FLUSH.",
        ],
        "mariadb": [
            "Privilege dasarnya serupa MySQL: SELECT, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT.",
            "Pastikan source tabel sudah bisa diakses untuk initial snapshot.",
        ],
        "sql server": [
            "CDC harus di-enable lebih dulu oleh admin pada database dan tabel.",
            "Runtime user Debezium biasanya perlu VIEW SERVER STATE, VIEW DATABASE STATE, dan SELECT pada schema sumber serta cdc.",
        ],
        "oracle": [
            "Oracle biasanya memerlukan setup tambahan untuk LogMiner dan privilege session/object yang sesuai.",
            "Pastikan arsitektur CDB/PDB dan kebutuhan supplemental logging jelas sebelum deploy connector.",
        ],
        "clickhouse": [
            "Untuk sink ClickHouse, pastikan mapping topic ke tabel jelas dan connector memakai target host/port HTTP yang benar.",
        ],
    }

    normalized = topic.strip().lower()
    content = docs_map.get(normalized, [])

    return {
        "topic": topic,
        "references": content,
        "found": len(content) > 0,
    }


def create_source_connector_tool(
    base_url: str,
    source_type: str,
    connector_name: str,
    host: str,
    port: str,
    database: str,
    username: str,
    password: str,
    schema: Optional[str] = None,
    table: Optional[str] = None,
    topic_prefix: Optional[str] = None,
) -> Dict[str, Any]:
    generated = generate_source_connector_config_tool(
        source_type=source_type,
        connector_name=connector_name,
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        schema=schema,
        table=table,
        topic_prefix=topic_prefix,
    )
    validation = validate_connector_config_tool(generated["profile"], generated["config"])
    if not validation["isValid"]:
        raise ValueError(f"Draft source connector tidak valid: {validation}")
    created = create_connector_tool(base_url, connector_name, generated["config"])
    return {
        "draft": generated,
        "validation": validation,
        "created": created,
    }


def create_sink_connector_tool(
    base_url: str,
    sink_type: str,
    connector_name: str,
    topics: str,
    destination_host: str,
    destination_port: str,
    database: str,
    username: str,
    password: str,
    table_name: Optional[str] = None,
) -> Dict[str, Any]:
    generated = generate_sink_connector_config_tool(
        sink_type=sink_type,
        connector_name=connector_name,
        topics=topics,
        destination_host=destination_host,
        destination_port=destination_port,
        database=database,
        username=username,
        password=password,
        table_name=table_name,
    )
    validation = validate_connector_config_tool(generated["profile"], generated["config"])
    if not validation["isValid"]:
        raise ValueError(f"Draft sink connector tidak valid: {validation}")
    created = create_connector_tool(base_url, connector_name, generated["config"])
    return {
        "draft": generated,
        "validation": validation,
        "created": created,
    }


def build_tool_definitions() -> List[Dict[str, Any]]:
    return [
        {
            "type": "function",
            "function": {
                "name": "list_connectors",
                "description": "Ambil daftar connector Kafka Connect yang tersedia pada endpoint CDC.",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_connector_status",
                "description": "Ambil status detail sebuah connector berdasarkan nama connector.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "connector_name": {"type": "string"},
                    },
                    "required": ["connector_name"],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_connector_config",
                "description": "Ambil konfigurasi sebuah connector berdasarkan nama connector.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "connector_name": {"type": "string"},
                    },
                    "required": ["connector_name"],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "get_connector_trace_log",
                "description": "Ambil trace error/log yang tersedia dari status connector Kafka Connect.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "connector_name": {"type": "string"},
                    },
                    "required": ["connector_name"],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "diagnose_connector_issue",
                "description": "Analisis status, config, dan trace connector untuk memberi diagnosis awal serta rekomendasi troubleshooting.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "connector_name": {"type": "string"},
                    },
                    "required": ["connector_name"],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "list_sink_targets",
                "description": "Ambil daftar sink target yang terdaftar di registry backend.",
                "parameters": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "validate_connector_config",
                "description": "Validasi draft konfigurasi connector berdasarkan profile connector CDC.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "profile": {"type": "string"},
                        "config": {"type": "object"},
                    },
                    "required": ["profile", "config"],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "create_connector",
                "description": "Membuat connector baru langsung ke Kafka Connect menggunakan config yang sudah lengkap.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "connector_name": {"type": "string"},
                        "config": {"type": "object"},
                    },
                    "required": ["connector_name", "config"],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "delete_connector",
                "description": "Menghapus connector dari Kafka Connect berdasarkan nama connector.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "connector_name": {"type": "string"},
                    },
                    "required": ["connector_name"],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "generate_source_connector_config",
                "description": "Buat draft konfigurasi source connector Debezium berdasarkan input source database.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "source_type": {"type": "string"},
                        "connector_name": {"type": "string"},
                        "host": {"type": "string"},
                        "port": {"type": "string"},
                        "database": {"type": "string"},
                        "username": {"type": "string"},
                        "password": {"type": "string"},
                        "schema": {"type": "string"},
                        "table": {"type": "string"},
                        "topic_prefix": {"type": "string"},
                    },
                    "required": [
                        "source_type",
                        "connector_name",
                        "host",
                        "port",
                        "database",
                        "username",
                        "password",
                    ],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "create_source_connector",
                "description": "Generate, validasi, lalu buat source connector baru.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "source_type": {"type": "string"},
                        "connector_name": {"type": "string"},
                        "host": {"type": "string"},
                        "port": {"type": "string"},
                        "database": {"type": "string"},
                        "username": {"type": "string"},
                        "password": {"type": "string"},
                        "schema": {"type": "string"},
                        "table": {"type": "string"},
                        "topic_prefix": {"type": "string"},
                    },
                    "required": [
                        "source_type",
                        "connector_name",
                        "host",
                        "port",
                        "database",
                        "username",
                        "password",
                    ],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "generate_sink_connector_config",
                "description": "Buat draft konfigurasi sink connector berdasarkan target sink yang dipilih.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "sink_type": {"type": "string"},
                        "connector_name": {"type": "string"},
                        "topics": {"type": "string"},
                        "destination_host": {"type": "string"},
                        "destination_port": {"type": "string"},
                        "database": {"type": "string"},
                        "username": {"type": "string"},
                        "password": {"type": "string"},
                        "table_name": {"type": "string"},
                    },
                    "required": [
                        "sink_type",
                        "connector_name",
                        "topics",
                        "destination_host",
                        "destination_port",
                        "database",
                        "username",
                        "password",
                    ],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "create_sink_connector",
                "description": "Generate, validasi, lalu buat sink connector baru.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "sink_type": {"type": "string"},
                        "connector_name": {"type": "string"},
                        "topics": {"type": "string"},
                        "destination_host": {"type": "string"},
                        "destination_port": {"type": "string"},
                        "database": {"type": "string"},
                        "username": {"type": "string"},
                        "password": {"type": "string"},
                        "table_name": {"type": "string"},
                    },
                    "required": [
                        "sink_type",
                        "connector_name",
                        "topics",
                        "destination_host",
                        "destination_port",
                        "database",
                        "username",
                        "password",
                    ],
                    "additionalProperties": False,
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "lookup_cdc_docs",
                "description": "Ambil ringkasan dokumentasi CDC internal berdasarkan engine atau topik tertentu.",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "topic": {"type": "string"},
                    },
                    "required": ["topic"],
                    "additionalProperties": False,
                },
            },
        },
    ]


def execute_tool(tool_name: str, arguments: Dict[str, Any], base_url: str) -> Dict[str, Any]:
    if tool_name == "list_connectors":
        return list_connectors_tool(base_url)
    if tool_name == "get_connector_status":
        return get_connector_status_tool(base_url, connector_name=str(arguments["connector_name"]))
    if tool_name == "get_connector_config":
        return get_connector_config_tool(base_url, connector_name=str(arguments["connector_name"]))
    if tool_name == "get_connector_trace_log":
        return get_connector_trace_log_tool(base_url, connector_name=str(arguments["connector_name"]))
    if tool_name == "diagnose_connector_issue":
        return diagnose_connector_issue_tool(base_url, connector_name=str(arguments["connector_name"]))
    if tool_name == "list_sink_targets":
        return list_sink_targets_tool()
    if tool_name == "validate_connector_config":
        return validate_connector_config_tool(
            profile=str(arguments["profile"]),
            config=dict(arguments["config"]),
        )
    if tool_name == "create_connector":
        return create_connector_tool(
            base_url=base_url,
            connector_name=str(arguments["connector_name"]),
            config=dict(arguments["config"]),
        )
    if tool_name == "delete_connector":
        return delete_connector_tool(
            base_url=base_url,
            connector_name=str(arguments["connector_name"]),
        )
    if tool_name == "generate_source_connector_config":
        return generate_source_connector_config_tool(
            source_type=str(arguments["source_type"]),
            connector_name=str(arguments["connector_name"]),
            host=str(arguments["host"]),
            port=str(arguments["port"]),
            database=str(arguments["database"]),
            username=str(arguments["username"]),
            password=str(arguments["password"]),
            schema=arguments.get("schema"),
            table=arguments.get("table"),
            topic_prefix=arguments.get("topic_prefix"),
        )
    if tool_name == "create_source_connector":
        return create_source_connector_tool(
            base_url=base_url,
            source_type=str(arguments["source_type"]),
            connector_name=str(arguments["connector_name"]),
            host=str(arguments["host"]),
            port=str(arguments["port"]),
            database=str(arguments["database"]),
            username=str(arguments["username"]),
            password=str(arguments["password"]),
            schema=arguments.get("schema"),
            table=arguments.get("table"),
            topic_prefix=arguments.get("topic_prefix"),
        )
    if tool_name == "generate_sink_connector_config":
        return generate_sink_connector_config_tool(
            sink_type=str(arguments["sink_type"]),
            connector_name=str(arguments["connector_name"]),
            topics=str(arguments["topics"]),
            destination_host=str(arguments["destination_host"]),
            destination_port=str(arguments["destination_port"]),
            database=str(arguments["database"]),
            username=str(arguments["username"]),
            password=str(arguments["password"]),
            table_name=arguments.get("table_name"),
        )
    if tool_name == "create_sink_connector":
        return create_sink_connector_tool(
            base_url=base_url,
            sink_type=str(arguments["sink_type"]),
            connector_name=str(arguments["connector_name"]),
            topics=str(arguments["topics"]),
            destination_host=str(arguments["destination_host"]),
            destination_port=str(arguments["destination_port"]),
            database=str(arguments["database"]),
            username=str(arguments["username"]),
            password=str(arguments["password"]),
            table_name=arguments.get("table_name"),
        )
    if tool_name == "lookup_cdc_docs":
        return lookup_cdc_docs_tool(topic=str(arguments["topic"]))
    raise ValueError(f"Unsupported tool: {tool_name}")


def summarize_tool_result(tool_name: str, result: Dict[str, Any]) -> str:
    return json.dumps(
        {
            "tool": tool_name,
            "result": result,
        },
        ensure_ascii=False,
    )
