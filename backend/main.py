from fastapi import FastAPI, HTTPException, UploadFile, File, Form
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Dict, Any, List
from db_utils import get_connection, execute_query, fetch_table_data, fetch_table_columns
from urllib.parse import quote, urlparse
from sink_registry import (
    create_sink_target,
    delete_sink_target,
    get_sink_target,
    list_sink_targets,
    update_sink_target,
)
import os
import secrets
from pathlib import Path
from datetime import datetime


def _load_root_env() -> None:
    root_env_path = Path(__file__).resolve().parent.parent / ".env"
    if not root_env_path.exists():
        return

    for raw_line in root_env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)
        key = key.strip()
        if not key or key in os.environ:
            continue

        os.environ[key] = value.strip().strip('"').strip("'")


_load_root_env()

app = FastAPI(root_path="/api")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class ConnectionRequest(BaseModel):
    type: str
    host: str
    port: str
    database: str
    username: str
    password: str
    schema_name: Optional[str] = None
    table_name: Optional[str] = None


class QueryRequest(BaseModel):
    connection_details: ConnectionRequest
    query: str


class ConnectorConfigRequest(BaseModel):
    name: str
    config: Dict[str, Any]


class ConnectorUpdateRequest(BaseModel):
    config: Dict[str, Any]


class SinkTargetRequest(BaseModel):
    name: str
    deploymentMode: str
    connectUrl: Optional[str] = None
    bootstrapServers: Optional[str] = None
    description: Optional[str] = None
    outputFormat: str = "normal"
    isActive: bool = True


FLAT_JSON_TRANSFORM_CLASS = "com.cdc.connect.transforms.JsonDebeziumFlatten$Value"
FLAT_JSON_TRANSFORM_ALIAS = "jsonflatten"
CONNECT_SECRET_DEFAULT_EXTENSIONS = ".jks,.p12,.pfx,.pem,.crt,.cer"
CONNECT_SECRET_DEFAULT_MAX_BYTES = 10 * 1024 * 1024
CONNECT_SECRET_CHUNK_SIZE = 1024 * 1024
PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _connect_secret_upload_dir() -> Path:
    raw_path = os.getenv("CONNECT_SECRET_UPLOAD_DIR", "").strip()
    upload_dir = Path(raw_path) if raw_path else PROJECT_ROOT / "uploads" / "connect-secrets"
    if not upload_dir.is_absolute():
        upload_dir = PROJECT_ROOT / upload_dir
    return upload_dir.resolve()


def _connect_secret_base_path() -> str:
    base_path = os.getenv("CONNECT_SECRET_CONNECT_BASE_PATH", "/kafka/secrets/uploads").strip()
    if not base_path:
        base_path = "/kafka/secrets/uploads"
    if not base_path.startswith("/"):
        base_path = f"/{base_path}"
    return base_path.rstrip("/")


def _connect_secret_allowed_extensions() -> set[str]:
    raw_extensions = os.getenv(
        "CONNECT_SECRET_ALLOWED_EXTENSIONS", CONNECT_SECRET_DEFAULT_EXTENSIONS
    )
    return {
        item.strip().lower()
        for item in raw_extensions.split(",")
        if item.strip().startswith(".")
    }


def _connect_secret_max_upload_bytes() -> int:
    raw_value = os.getenv("CONNECT_SECRET_MAX_UPLOAD_BYTES", "").strip()
    if not raw_value:
        return CONNECT_SECRET_DEFAULT_MAX_BYTES
    try:
        return max(1, int(raw_value))
    except ValueError:
        return CONNECT_SECRET_DEFAULT_MAX_BYTES


def _connect_secret_extension(filename: str) -> str:
    extension = Path(filename or "").suffix.lower()
    if not extension or extension not in _connect_secret_allowed_extensions():
        raise HTTPException(
            status_code=400,
            detail="Unsupported secret file extension. Gunakan file .jks, .p12, .pfx, .pem, .crt, atau .cer.",
        )
    return extension


def _connect_secret_filename(cluster: str, store_kind: str, extension: str) -> str:
    timestamp = datetime.utcnow().strftime("%Y%m%dT%H%M%SZ")
    token = secrets.token_hex(4)
    return f"{cluster}-{store_kind}-{timestamp}-{token}{extension}"


async def _write_uploaded_secret_file(file: UploadFile, destination: Path, max_bytes: int) -> int:
    written = 0
    try:
        with destination.open("xb") as output_file:
            while True:
                chunk = await file.read(CONNECT_SECRET_CHUNK_SIZE)
                if not chunk:
                    break
                written += len(chunk)
                if written > max_bytes:
                    raise HTTPException(status_code=413, detail="Secret file terlalu besar")
                output_file.write(chunk)
    except FileExistsError:
        raise HTTPException(status_code=409, detail="Secret upload filename conflict. Coba ulangi upload.")
    except HTTPException:
        if destination.exists():
            destination.unlink()
        raise
    except Exception as exc:
        if destination.exists():
            destination.unlink()
        raise HTTPException(status_code=500, detail=f"Failed to upload secret file: {exc}")

    if written <= 0:
        if destination.exists():
            destination.unlink()
        raise HTTPException(status_code=400, detail="Secret file kosong")

    return written


def _kafka_connect_base_url(connect_url: Optional[str] = None) -> str:
    if connect_url and connect_url.strip():
        selected_url = connect_url.strip().rstrip("/")
    else:
        selected_url = os.getenv(
            "KAFKA_CONNECT_URL", "http://localhost:8083"
        ).rstrip("/")

    allowed_urls_raw = os.getenv("KAFKA_CONNECT_ALLOWED_URLS", "").strip()
    if allowed_urls_raw:
        allowed_urls = {
            item.strip().rstrip("/")
            for item in allowed_urls_raw.split(",")
            if item.strip()
        }
        if selected_url not in allowed_urls:
            raise HTTPException(
                status_code=400,
                detail="connect_url tidak diizinkan. Hubungi admin untuk whitelist endpoint ini.",
            )

    return selected_url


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


def _split_csv(value: Optional[str]) -> List[str]:
    return [item.strip() for item in str(value or "").split(",") if item.strip()]


def _split_topic_list(value: Optional[str]) -> List[str]:
    topics = []
    for item in _split_csv(value):
        if item and item not in topics:
            topics.append(item)
    return topics


def _parse_table_identifier(
    db_type: str, identifier: Optional[str], default_database: Optional[str] = None
) -> Dict[str, Optional[str]]:
    parts = [part.strip() for part in str(identifier or "").split(".") if part.strip()]
    default_db = (default_database or "").strip() or None

    if not parts:
        return {"database": default_db, "schema": None, "table": None}

    normalized_db_type = (db_type or "").lower()

    if normalized_db_type in {"mysql", "mariadb"}:
        if len(parts) >= 2:
            return {"database": parts[-2], "schema": None, "table": parts[-1]}
        return {"database": default_db, "schema": None, "table": parts[-1]}

    if len(parts) >= 3:
        return {"database": parts[-3], "schema": parts[-2], "table": parts[-1]}
    if len(parts) == 2:
        return {"database": default_db, "schema": parts[0], "table": parts[1]}
    return {"database": default_db, "schema": None, "table": parts[0]}


def _parse_jdbc_url(connection_url: Optional[str]) -> Dict[str, Optional[str]]:
    raw_url = str(connection_url or "").strip()
    if not raw_url:
        return {"host": None, "port": None, "database": None}

    normalized = raw_url
    if normalized.startswith("jdbc:"):
        normalized = normalized[5:]

    if normalized.lower().startswith("sqlserver://"):
        sqlserver_target = normalized[len("sqlserver://") :].lstrip("/")
        host_port_segment, *property_segments = sqlserver_target.split(";")

        host = host_port_segment.strip() or None
        port = None
        if host and ":" in host:
            possible_host, possible_port = host.rsplit(":", 1)
            if possible_port.isdigit():
                host = possible_host.strip() or None
                port = possible_port

        properties: Dict[str, str] = {}
        for segment in property_segments:
            if "=" not in segment:
                continue
            key, value = segment.split("=", 1)
            cleaned_key = key.strip().lower()
            cleaned_value = value.strip()
            if cleaned_key and cleaned_value:
                properties[cleaned_key] = cleaned_value

        return {
            "host": host,
            "port": port,
            "database": properties.get("databasename") or properties.get("database"),
        }

    if normalized.lower().startswith("oracle:thin:@"):
        oracle_target = normalized[len("oracle:thin:@") :].strip()

        if oracle_target.startswith("//"):
            parsed = urlparse(f"oracle:{oracle_target}")
            database_name = parsed.path.lstrip("/").split("?", 1)[0] if parsed.path else None
            port = None
            try:
                port = str(parsed.port) if parsed.port else None
            except ValueError:
                port = None

            return {
                "host": parsed.hostname,
                "port": port,
                "database": database_name or None,
            }

        if oracle_target.startswith("("):
            return {"host": None, "port": None, "database": None}

        sid_parts = [part.strip() for part in oracle_target.split(":") if part.strip()]
        if len(sid_parts) >= 3 and sid_parts[-2].isdigit():
            return {
                "host": sid_parts[-3],
                "port": sid_parts[-2],
                "database": sid_parts[-1],
            }

        return {"host": None, "port": None, "database": None}

    parsed = urlparse(normalized)
    database_name = parsed.path.lstrip("/").split("?", 1)[0] if parsed.path else None
    port = None
    try:
        port = str(parsed.port) if parsed.port else None
    except ValueError:
        port = None

    return {
        "host": parsed.hostname,
        "port": port,
        "database": database_name or None,
    }


def _schema_registry_base_url() -> str:
    return os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081").rstrip("/")


def _build_source_connection_request(
    db_type: str, connector_config: Dict[str, Any], table_meta: Dict[str, Optional[str]]
) -> Optional[Dict[str, str]]:
    host = str(connector_config.get("database.hostname") or "").strip()
    port = str(connector_config.get("database.port") or "").strip()
    username = str(connector_config.get("database.user") or "").strip()
    password = str(connector_config.get("database.password") or "").strip()

    if not (host and port and username):
        return None

    if (db_type or "").lower() == "oracle":
        database_name = (
            str(connector_config.get("database.pdb.name") or "").strip()
            or str(connector_config.get("database.dbname") or "").strip()
        )
    else:
        database_name = (
            table_meta.get("database")
            or str(connector_config.get("database.dbname") or "").strip()
            or (
                _split_csv(connector_config.get("database.include.list"))[0]
                if _split_csv(connector_config.get("database.include.list"))
                else ""
            )
        )

    if not database_name:
        return None

    return {
        "type": db_type,
        "host": host,
        "port": port,
        "database": database_name,
        "username": username,
        "password": password,
        "timeout_seconds": "3",
    }


def _build_sink_connection_request(
    db_type: str, connector_config: Dict[str, Any]
) -> Optional[Dict[str, str]]:
    if db_type == "ClickHouse":
        host = str(connector_config.get("hostname") or "").strip()
        port = str(connector_config.get("port") or "").strip()
        database_name = str(connector_config.get("database") or "").strip()
        username = str(connector_config.get("username") or "").strip()
        password = str(connector_config.get("password") or "").strip()

        if not (host and port and database_name and username):
            return None

        return {
            "type": db_type,
            "host": host,
            "port": port,
            "database": database_name,
            "username": username,
            "password": password,
            "timeout_seconds": "3",
        }

    jdbc_parts = _parse_jdbc_url(connector_config.get("connection.url"))
    host = str(jdbc_parts.get("host") or "").strip()
    port = str(jdbc_parts.get("port") or "").strip()
    database_name = str(jdbc_parts.get("database") or "").strip()
    username = str(connector_config.get("connection.username") or "").strip()
    password = str(connector_config.get("connection.password") or "").strip()

    if not (host and port and database_name and username):
        return None

    return {
        "type": db_type,
        "host": host,
        "port": port,
        "database": database_name,
        "username": username,
        "password": password,
        "timeout_seconds": "3",
    }


def _safe_fetch_columns(
    connection_request: Optional[Dict[str, str]],
    schema_name: Optional[str],
    table_name: Optional[str],
) -> List[str]:
    if not connection_request or not table_name:
        return []

    try:
        return fetch_table_columns(connection_request, schema_name, table_name)
    except Exception:
        return []


def _build_sample_value(column_name: str) -> Any:
    normalized = column_name.lower()
    if normalized.endswith("_id") or normalized == "id":
        return 1001
    if "email" in normalized:
        return "sample.user@example.com"
    if "name" in normalized:
        return "sample_value"
    if "date" in normalized:
        return "2026-04-21"
    if "time" in normalized or normalized.endswith("_at"):
        return "2026-04-21T10:00:00Z"
    if normalized.startswith("is_") or normalized.startswith("has_") or normalized.endswith("_flag"):
        return True
    if "salary" in normalized or "amount" in normalized or "total" in normalized:
        return 1500000
    return "sample_value"


def _fetch_topic_schema(topic_name: str) -> Dict[str, Any]:
    import json
    import requests

    base_url = _schema_registry_base_url()
    subjects_response = requests.get(f"{base_url}/subjects", timeout=5)
    subjects_response.raise_for_status()
    subjects = subjects_response.json()

    preferred_subjects = [
        f"{topic_name}-value",
        f"{topic_name}-key",
    ]

    matching_subject = next((subject for subject in preferred_subjects if subject in subjects), None)
    if not matching_subject:
        matching_subject = next((subject for subject in subjects if topic_name in subject), None)

    if not matching_subject:
        return {
            "subject": None,
            "fields": [],
            "rawSchema": None,
            "schemaSource": "unavailable",
        }

    latest_response = requests.get(
        f"{base_url}/subjects/{quote(matching_subject, safe='')}/versions/latest",
        timeout=5,
    )
    latest_response.raise_for_status()
    latest_payload = latest_response.json()

    schema_raw = latest_payload.get("schema")
    fields: List[Dict[str, Any]] = []
    if schema_raw:
        try:
            parsed_schema = json.loads(schema_raw)
            schema_fields = parsed_schema.get("fields") or []
            fields = [
                {
                    "name": field.get("name"),
                    "type": field.get("type"),
                }
                for field in schema_fields
                if field.get("name")
            ]
        except Exception:
            fields = []

    return {
        "subject": matching_subject,
        "fields": fields,
        "rawSchema": schema_raw,
        "schemaSource": "schema_registry",
    }


def _extract_source_topics(
    db_type: str, connector_config: Dict[str, Any]
) -> List[Dict[str, Optional[str]]]:
    topic_prefix = str(connector_config.get("topic.prefix") or "").strip()
    tables = _split_csv(connector_config.get("table.include.list"))
    database_list = _split_csv(connector_config.get("database.include.list"))
    default_database = database_list[0] if database_list else None

    result: List[Dict[str, Optional[str]]] = []

    if topic_prefix and tables:
        for table_name in tables:
            table_meta = _parse_table_identifier(db_type, table_name, default_database)
            result.append(
                {
                    "topic": f"{topic_prefix}.{table_name}",
                    "table_identifier": table_name,
                    "database": table_meta.get("database") or default_database,
                    "schema": table_meta.get("schema"),
                    "table": table_meta.get("table"),
                }
            )
        return result

    for topic in _split_topic_list(connector_config.get("topics")):
        result.append(
            {
                "topic": topic,
                "table_identifier": None,
                "database": default_database,
                "schema": None,
                "table": None,
            }
        )

    return result


def _extract_sink_targets(connector_config: Dict[str, Any]) -> List[Dict[str, Optional[str]]]:
    topics = _split_topic_list(connector_config.get("topics"))
    topic_map_entries = _split_csv(connector_config.get("topic2TableMap"))
    table_name_format = (
        str(connector_config.get("table.name.format") or "").strip()
        or str(connector_config.get("clickhouse.table.name.format") or "").strip()
        or None
    )
    mapping: Dict[str, str] = {}

    for entry in topic_map_entries:
        if "=" not in entry:
            continue
        topic_name, table_name = entry.split("=", 1)
        topic_name = topic_name.strip()
        table_name = table_name.strip()
        if topic_name and table_name:
            mapping[topic_name] = table_name

    result: List[Dict[str, Optional[str]]] = []
    for topic in topics:
        target_identifier = mapping.get(topic) or table_name_format or topic.split(".")[-1]
        target_meta = _parse_table_identifier("", target_identifier)
        result.append(
            {
                "topic": topic,
                "table_identifier": target_identifier,
                "schema": target_meta.get("schema"),
                "table": target_meta.get("table") or target_identifier,
            }
        )

    return result


def _build_mirror_lineage_graph(connect_url: Optional[str] = None) -> Dict[str, Any]:
    import requests

    pipelines: List[Dict[str, Any]] = []
    warnings: List[str] = []
    cluster_keys = set()
    connector_count = 0
    topic_pairs = set()

    connect_urls: List[str] = []
    if connect_url and connect_url.strip():
        connect_urls.append(_kafka_connect_base_url(connect_url))
    else:
        sink_targets = [
            item for item in list_sink_targets()
            if (item.get("deploymentMode") or "managed_connect") == "managed_connect" and (item.get("connectUrl") or "").strip()
        ]
        connect_urls.extend(
            [
                _kafka_connect_base_url(str(item.get("connectUrl") or "").strip())
                for item in sink_targets
            ]
        )

        if not connect_urls:
            connect_urls.append(_kafka_connect_base_url())

    deduped_connect_urls = list(dict.fromkeys(connect_urls))

    for base_url in deduped_connect_urls:
        parsed_base_url = urlparse(base_url)
        connect_host_port = parsed_base_url.netloc

        try:
            response = requests.get(f"{base_url}/connectors", timeout=10)
            response.raise_for_status()
        except Exception as exc:
            warnings.append(f"Gagal menghubungi Kafka Connect mirror {connect_host_port}: {exc}")
            continue

        for connector_name in response.json():
            status_resp = requests.get(f"{base_url}/connectors/{quote(connector_name, safe='')}/status", timeout=10)
            config_resp = requests.get(f"{base_url}/connectors/{quote(connector_name, safe='')}/config", timeout=10)

            if status_resp.status_code != 200 or config_resp.status_code != 200:
                warnings.append(f"Gagal mengambil metadata connector: {connector_name} @ {connect_host_port}")
                continue

            status_data = status_resp.json()
            connector_config = config_resp.json()
            connector_class = str(connector_config.get("connector.class") or "")

            if "mirror" not in connector_class.lower():
                continue

            connector_count += 1
            status = _normalize_connector_runtime_status(status_data)
            source_alias = str(connector_config.get("source.cluster.alias") or "source").strip() or "source"
            target_alias = str(connector_config.get("target.cluster.alias") or "target").strip() or "target"
            source_bootstrap = str(connector_config.get("source.cluster.bootstrap.servers") or "").strip()
            target_bootstrap = str(connector_config.get("target.cluster.bootstrap.servers") or "").strip()
            replication_policy = (
                str(connector_config.get("replication.policy.class") or "").strip()
                or "org.apache.kafka.connect.mirror.IdentityReplicationPolicy"
            )
            topic_names = _split_topic_list(connector_config.get("topics"))
            topics_regex = str(connector_config.get("topics.regex") or "").strip()

            if not topic_names and topics_regex:
                pipelines.append(
                    {
                        "connectorName": connector_name,
                        "status": status,
                        "connectEndpoint": connect_host_port,
                        "sourceCluster": {
                            "alias": source_alias,
                            "bootstrapServers": source_bootstrap,
                        },
                        "targetCluster": {
                            "alias": target_alias,
                            "bootstrapServers": target_bootstrap,
                        },
                        "sourceTopic": {
                            "name": topics_regex,
                            "clusterAlias": source_alias,
                            "bootstrapServers": source_bootstrap,
                        },
                        "targetTopic": {
                            "name": topics_regex,
                            "clusterAlias": target_alias,
                            "bootstrapServers": target_bootstrap,
                        },
                        "replicationPolicy": replication_policy,
                        "mode": "regex",
                    }
                )
                cluster_keys.add((source_alias, source_bootstrap))
                cluster_keys.add((target_alias, target_bootstrap))
                topic_pairs.add((source_alias, topics_regex, target_alias, topics_regex))
                continue

            for topic_name in topic_names:
                pipelines.append(
                    {
                        "connectorName": connector_name,
                        "status": status,
                        "connectEndpoint": connect_host_port,
                        "sourceCluster": {
                            "alias": source_alias,
                            "bootstrapServers": source_bootstrap,
                        },
                        "targetCluster": {
                            "alias": target_alias,
                            "bootstrapServers": target_bootstrap,
                        },
                        "sourceTopic": {
                            "name": topic_name,
                            "clusterAlias": source_alias,
                            "bootstrapServers": source_bootstrap,
                        },
                        "targetTopic": {
                            "name": topic_name,
                            "clusterAlias": target_alias,
                            "bootstrapServers": target_bootstrap,
                        },
                        "replicationPolicy": replication_policy,
                        "mode": "topics",
                    }
                )
                cluster_keys.add((source_alias, source_bootstrap))
                cluster_keys.add((target_alias, target_bootstrap))
                topic_pairs.add((source_alias, topic_name, target_alias, topic_name))

    return {
        "generatedAt": datetime.utcnow().isoformat() + "Z",
        "connectHostPort": ", ".join(urlparse(url).netloc for url in deduped_connect_urls),
        "pipelines": pipelines,
        "warnings": warnings,
        "stats": {
            "clusters": len(cluster_keys),
            "mirrorConnectors": connector_count,
            "topicFlows": len(topic_pairs),
        },
    }


def _build_lineage_graph(connect_url: Optional[str] = None) -> Dict[str, Any]:
    import requests

    base_url = _kafka_connect_base_url(connect_url)
    parsed_base_url = urlparse(base_url)
    connect_host_port = parsed_base_url.netloc
    response = requests.get(f"{base_url}/connectors", timeout=10)

    if response.status_code != 200:
        raise HTTPException(status_code=500, detail="Failed to fetch connectors")

    nodes: List[Dict[str, Any]] = []
    edges: List[Dict[str, Any]] = []
    pipelines: List[Dict[str, Any]] = []
    warnings: List[str] = []
    node_index: Dict[str, Dict[str, Any]] = {}

    def upsert_node(node: Dict[str, Any]) -> None:
        existing = node_index.get(node["id"])
        if existing:
            for key in ("connectorNames", "statuses", "columns"):
                incoming = node.get(key) or []
                if incoming:
                    merged = list(dict.fromkeys([*(existing.get(key) or []), *incoming]))
                    existing[key] = merged
            for key, value in node.items():
                if key in {"connectorNames", "statuses", "columns"}:
                    continue
                if value not in (None, "", []):
                    existing[key] = value
            return

        node_copy = {**node}
        node_copy["connectorNames"] = list(dict.fromkeys(node_copy.get("connectorNames") or []))
        node_copy["statuses"] = list(dict.fromkeys(node_copy.get("statuses") or []))
        node_copy["columns"] = list(dict.fromkeys(node_copy.get("columns") or []))
        node_index[node["id"]] = node_copy
        nodes.append(node_copy)

    def add_edge(source_id: str, target_id: str, label: str) -> None:
        edge_id = f"{source_id}->{target_id}"
        if any(edge["id"] == edge_id for edge in edges):
            return
        edges.append({"id": edge_id, "source": source_id, "target": target_id, "label": label})

    for connector_name in response.json():
        try:
            status_resp = requests.get(f"{base_url}/connectors/{quote(connector_name, safe='')}/status", timeout=10)
            config_resp = requests.get(f"{base_url}/connectors/{quote(connector_name, safe='')}/config", timeout=10)

            if status_resp.status_code != 200 or config_resp.status_code != 200:
                warnings.append(f"Gagal mengambil metadata connector: {connector_name}")
                continue

            status_data = status_resp.json()
            connector_config = config_resp.json()
            connector_type = status_data.get("type", "source")
            connector_class = str(connector_config.get("connector.class") or "")
            db_type = _infer_connector_db_type(connector_name, connector_class, connector_config)
            status = _normalize_connector_runtime_status(status_data)

            if connector_type == "source":
                source_topics = _extract_source_topics(db_type, connector_config)
                for item in source_topics:
                    topic_name = str(item.get("topic") or "").strip()
                    if not topic_name:
                        continue

                    table_meta = _parse_table_identifier(db_type, item.get("table_identifier"), item.get("database"))
                    source_connection = _build_source_connection_request(db_type, connector_config, table_meta)
                    columns = _safe_fetch_columns(source_connection, table_meta.get("schema"), table_meta.get("table"))

                    source_node_id = f"source:{db_type}:{table_meta.get('database') or 'unknown'}:{table_meta.get('schema') or '-'}:{table_meta.get('table') or connector_name}"
                    topic_node_id = f"topic:{topic_name}"

                    upsert_node(
                        {
                            "id": source_node_id,
                            "layer": "source",
                            "kind": "table",
                            "label": table_meta.get("table") or connector_name,
                            "database": table_meta.get("database"),
                            "schema": table_meta.get("schema"),
                            "table": table_meta.get("table"),
                            "dbType": db_type,
                            "connectorNames": [connector_name],
                            "statuses": [status],
                            "columns": columns[:8],
                        }
                    )
                    upsert_node(
                        {
                            "id": topic_node_id,
                            "layer": "topic",
                            "kind": "topic",
                            "label": topic_name,
                            "topic": topic_name,
                            "connectorNames": [connector_name],
                            "statuses": [status],
                            "columns": columns[:8],
                        }
                    )
                    add_edge(source_node_id, topic_node_id, connector_name)
                    pipelines.append(
                        {
                            "sourceConnector": connector_name,
                            "sourceTable": table_meta,
                            "topic": topic_name,
                            "status": status,
                        }
                    )
            elif connector_type == "sink":
                sink_targets = _extract_sink_targets(connector_config)
                sink_connection = _build_sink_connection_request(db_type, connector_config)
                sink_database = (
                    (sink_connection or {}).get("database")
                    or _parse_jdbc_url(connector_config.get("connection.url")).get("database")
                )

                for item in sink_targets:
                    topic_name = str(item.get("topic") or "").strip()
                    if not topic_name:
                        continue

                    columns = _safe_fetch_columns(
                        sink_connection, item.get("schema"), item.get("table")
                    )

                    sink_node_id = f"sink:{db_type}:{sink_database or 'unknown'}:{item.get('schema') or '-'}:{item.get('table') or connector_name}"
                    topic_node_id = f"topic:{topic_name}"

                    upsert_node(
                        {
                            "id": topic_node_id,
                            "layer": "topic",
                            "kind": "topic",
                            "label": topic_name,
                            "topic": topic_name,
                            "connectorNames": [connector_name],
                            "statuses": [status],
                            "columns": [],
                        }
                    )
                    upsert_node(
                        {
                            "id": sink_node_id,
                            "layer": "sink",
                            "kind": "table",
                            "label": item.get("table") or connector_name,
                            "database": sink_database,
                            "schema": item.get("schema"),
                            "table": item.get("table"),
                            "dbType": db_type,
                            "connectorNames": [connector_name],
                            "statuses": [status],
                            "columns": columns[:8],
                        }
                    )
                    add_edge(topic_node_id, sink_node_id, connector_name)
                    pipelines.append(
                        {
                            "sinkConnector": connector_name,
                            "targetTable": {
                                "database": sink_database,
                                "schema": item.get("schema"),
                                "table": item.get("table"),
                            },
                            "topic": topic_name,
                            "status": status,
                        }
                    )
        except Exception as exc:
            warnings.append(f"Gagal membangun lineage connector {connector_name}: {exc}")
            continue

    return {
        "generatedAt": datetime.utcnow().isoformat() + "Z",
        "connectHostPort": connect_host_port,
        "nodes": nodes,
        "edges": edges,
        "pipelines": pipelines,
        "warnings": warnings,
        "stats": {
            "sources": len([node for node in nodes if node.get("layer") == "source"]),
            "topics": len([node for node in nodes if node.get("layer") == "topic"]),
            "sinks": len([node for node in nodes if node.get("layer") == "sink"]),
            "connectors": len({name for node in nodes for name in node.get("connectorNames", [])}),
        },
    }


def _build_topic_details(topic_name: str, connect_url: Optional[str] = None) -> Dict[str, Any]:
    graph = _build_lineage_graph(connect_url)
    topic_nodes = [
        node for node in graph.get("nodes", [])
        if node.get("layer") == "topic" and (node.get("topic") == topic_name or node.get("label") == topic_name)
    ]

    if not topic_nodes:
        raise HTTPException(status_code=404, detail="Topic tidak ditemukan di graph lineage")

    topic_node = topic_nodes[0]
    topic_node_id = topic_node["id"]
    node_map = {node["id"]: node for node in graph.get("nodes", [])}
    upstream_nodes = [
        node_map[edge["source"]]
        for edge in graph.get("edges", [])
        if edge.get("target") == topic_node_id and edge.get("source") in node_map
    ]
    downstream_nodes = [
        node_map[edge["target"]]
        for edge in graph.get("edges", [])
        if edge.get("source") == topic_node_id and edge.get("target") in node_map
    ]

    fields: List[Dict[str, Any]] = []
    raw_schema = None
    schema_source = "generated"
    schema_subject = None

    try:
        schema_result = _fetch_topic_schema(topic_name)
        fields = schema_result.get("fields") or []
        raw_schema = schema_result.get("rawSchema")
        schema_source = schema_result.get("schemaSource") or "generated"
        schema_subject = schema_result.get("subject")
    except Exception:
        fields = []

    if not fields:
        fallback_columns = (
            topic_node.get("columns")
            or next((node.get("columns") or [] for node in upstream_nodes if node.get("columns")), [])
            or next((node.get("columns") or [] for node in downstream_nodes if node.get("columns")), [])
        )
        fields = [{"name": column, "type": "unknown"} for column in fallback_columns]
        schema_source = "connector_columns"

    sample_payload = {
        field["name"]: _build_sample_value(field["name"])
        for field in fields
        if field.get("name")
    }

    return {
        "topic": topic_name,
        "schemaSource": schema_source,
        "schemaSubject": schema_subject,
        "fields": fields,
        "rawSchema": raw_schema,
        "samplePayload": sample_payload,
        "upstream": upstream_nodes,
        "downstream": downstream_nodes,
        "connectorNames": topic_node.get("connectorNames") or [],
    }


def _infer_connector_db_type(name: str, connector_class: str, connector_config: Dict[str, Any]) -> str:
    lower_name = name.lower()
    lower_class = connector_class.lower()
    connection_url = str(connector_config.get("connection.url") or "").lower()
    connection_driver = str(connector_config.get("connection.driver") or "").lower()
    hibernate_dialect = str(connector_config.get("hibernate.dialect") or "").lower()
    database_include_list = str(connector_config.get("database.include.list") or "").lower()
    connector_hint_space = " ".join([lower_class, connection_url, connection_driver, hibernate_dialect])

    search_space = " ".join(
        [
            lower_name,
            lower_class,
            connection_url,
            connection_driver,
            hibernate_dialect,
            database_include_list,
        ]
    )

    if "mirror" in lower_class:
        return "Kafka"
    if "sqlserver" in connector_hint_space or "sql server" in connector_hint_space or "mssql" in connector_hint_space:
        return "SQL Server"
    if "oracle" in connector_hint_space:
        return "Oracle"
    if "postgresql" in connector_hint_space or "postgres" in connector_hint_space or "citus" in connector_hint_space:
        return "PostgreSQL"
    if "mariadb" in connector_hint_space:
        return "MariaDB"
    if "mysql" in connector_hint_space:
        return "MySQL"
    if "mariadb" in search_space:
        return "MariaDB"
    if "citus" in search_space:
        return "PostgreSQL"
    if "postgres" in search_space or "postgresql" in search_space:
        return "PostgreSQL"
    if "mssql" in search_space or "sqlserver" in search_space or "sql server" in search_space:
        return "SQL Server"
    if "oracle" in search_space:
        return "Oracle"
    if "mysql" in search_space:
        return "MySQL"
    if "clickhouse" in search_space:
        return "ClickHouse"
    if "mongo" in search_space:
        return "MongoDB"

    return "Unknown"


def _connector_uses_flat_json(connector_config: Dict[str, Any]) -> bool:
    transforms = str(connector_config.get("transforms") or "").lower()
    transform_aliases = {item.strip() for item in transforms.split(",") if item.strip()}
    flatten_type = str(connector_config.get("transforms.jsonFlatten.type") or "").lower()

    return (
        FLAT_JSON_TRANSFORM_ALIAS in transform_aliases
        or FLAT_JSON_TRANSFORM_CLASS.lower() == flatten_type
        or "jsondebeziumflatten" in flatten_type
    )


def _detect_kafka_sink_output_format(connector_config: Dict[str, Any]) -> str:
    return "flat" if _connector_uses_flat_json(connector_config) else "normal"


def _fetch_connector_plugins(base_url: str) -> List[Dict[str, Any]]:
    import requests

    try:
        response = requests.get(
            f"{base_url}/connector-plugins",
            params={"connectorsOnly": "false"},
            timeout=5,
        )
    except requests.RequestException as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Gagal mengecek plugin Kafka Connect di {base_url}: {exc}",
        )

    if response.status_code != 200:
        try:
            error_detail = response.json()
        except Exception:
            error_detail = response.text or "Failed to fetch connector plugins"
        raise HTTPException(status_code=response.status_code, detail=error_detail)

    plugins = response.json()
    return plugins if isinstance(plugins, list) else []


def _has_connector_plugin(base_url: str, class_name: str) -> bool:
    normalized_class_name = class_name.strip().lower()
    if not normalized_class_name:
        return False

    return any(
        str(plugin.get("class") or "").strip().lower() == normalized_class_name
        for plugin in _fetch_connector_plugins(base_url)
        if isinstance(plugin, dict)
    )


def _validate_flat_json_plugin(connector_config: Dict[str, Any], base_url: str) -> None:
    if not _connector_uses_flat_json(connector_config):
        return

    if _has_connector_plugin(base_url, FLAT_JSON_TRANSFORM_CLASS):
        return

    raise HTTPException(
        status_code=400,
        detail=(
            "Kafka Connect target belum memiliki plugin Flat JSON "
            f"({FLAT_JSON_TRANSFORM_CLASS}). Install plugin di Kafka Connect target, "
            "atau gunakan Add Source Flat JSON Configuration lalu pilih Normal JSON."
        ),
    )


def _fetch_sink_target_runtime(sink_target: Dict[str, Any]) -> Dict[str, Any]:
    deployment_mode = sink_target.get("deploymentMode") or "managed_connect"
    connect_url = sink_target.get("connectUrl")

    base_result = {
        **sink_target,
        "endpointStatus": "unconfigured",
        "connectorStatus": "not_managed",
        "connectorCount": 0,
        "mirrorConnectors": [],
        "lastCheckedAt": None,
        "statusMessage": "Sink target belum memakai Kafka Connect.",
    }

    if deployment_mode == "broker_only":
        return base_result

    if not connect_url:
        return {
            **base_result,
            "connectorStatus": "connect_not_configured",
            "statusMessage": "Kafka Connect URL belum dikonfigurasi.",
        }

    try:
        import requests

        base_url = _kafka_connect_base_url(connect_url)
        response = requests.get(f"{base_url}/connectors", timeout=5)
        response.raise_for_status()

        connector_names = response.json()
        mirror_connectors = []
        overall_status = "not_found"

        for name in connector_names:
            status_resp = requests.get(f"{base_url}/connectors/{quote(name, safe='')}/status", timeout=5)
            config_resp = requests.get(f"{base_url}/connectors/{quote(name, safe='')}/config", timeout=5)
            if status_resp.status_code != 200 or config_resp.status_code != 200:
                continue

            status_data = status_resp.json()
            config_data = config_resp.json()
            connector_class = (config_data.get("connector.class") or "").lower()
            if "mirror" not in connector_class:
                continue

            connector_status = _normalize_connector_runtime_status(status_data)
            mirror_connectors.append(
                {
                    "name": name,
                    "status": connector_status,
                    "topics": config_data.get("topics") or config_data.get("topics.regex") or "-",
                    "outputFormat": _detect_kafka_sink_output_format(config_data),
                }
            )

        if mirror_connectors:
            statuses = {item["status"] for item in mirror_connectors}
            if "failed" in statuses:
                overall_status = "failed"
            elif "paused" in statuses:
                overall_status = "paused"
            elif statuses == {"running"}:
                overall_status = "running"
            else:
                overall_status = "unknown"

        return {
            **sink_target,
            "endpointStatus": "reachable",
            "connectorStatus": overall_status,
            "connectorCount": len(mirror_connectors),
            "mirrorConnectors": mirror_connectors,
            "lastCheckedAt": __import__("datetime").datetime.utcnow().isoformat() + "Z",
            "statusMessage": "Status sink berhasil diambil dari Kafka Connect.",
        }
    except Exception as exc:
        return {
            **sink_target,
            "endpointStatus": "unreachable",
            "connectorStatus": "unknown",
            "connectorCount": 0,
            "mirrorConnectors": [],
            "lastCheckedAt": __import__("datetime").datetime.utcnow().isoformat() + "Z",
            "statusMessage": f"Gagal menghubungi Kafka Connect: {exc}",
        }


@app.post("/connect")
def test_connection(request: ConnectionRequest):
    try:
        conn = get_connection(request.dict())
        conn.close()
        return {"message": "Connection successful"}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/sink-targets")
def get_sink_targets():
    try:
        return [_fetch_sink_target_runtime(item) for item in list_sink_targets()]
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/sink-targets/{sink_target_id}")
def get_sink_target_detail(sink_target_id: str):
    try:
        return _fetch_sink_target_runtime(get_sink_target(sink_target_id))
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/sink-targets")
def create_sink_target_endpoint(request: SinkTargetRequest):
    try:
        if request.deploymentMode not in {"managed_connect", "broker_only"}:
            raise HTTPException(
                status_code=400,
                detail="deploymentMode harus managed_connect atau broker_only",
            )

        if request.deploymentMode == "managed_connect" and not (request.connectUrl or "").strip():
            raise HTTPException(
                status_code=400,
                detail="connectUrl wajib diisi untuk managed_connect",
            )

        if request.outputFormat not in {"normal", "flat"}:
            raise HTTPException(
                status_code=400,
                detail="outputFormat harus normal atau flat",
            )

        item = create_sink_target(request.model_dump())
        return _fetch_sink_target_runtime(item)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.put("/sink-targets/{sink_target_id}")
def update_sink_target_endpoint(sink_target_id: str, request: SinkTargetRequest):
    try:
        if request.deploymentMode not in {"managed_connect", "broker_only"}:
            raise HTTPException(
                status_code=400,
                detail="deploymentMode harus managed_connect atau broker_only",
            )

        if request.deploymentMode == "managed_connect" and not (request.connectUrl or "").strip():
            raise HTTPException(
                status_code=400,
                detail="connectUrl wajib diisi untuk managed_connect",
            )

        if request.outputFormat not in {"normal", "flat"}:
            raise HTTPException(
                status_code=400,
                detail="outputFormat harus normal atau flat",
            )

        item = update_sink_target(sink_target_id, request.model_dump())
        return _fetch_sink_target_runtime(item)
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/sink-targets/{sink_target_id}")
def delete_sink_target_endpoint(sink_target_id: str):
    try:
        delete_sink_target(sink_target_id)
        return {"message": "Sink target berhasil dihapus"}
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/table-data")
def get_table_data(request: ConnectionRequest):
    if not request.table_name:
        raise HTTPException(status_code=400, detail="Table name is required")

    try:
        data = fetch_table_data(request.dict(), request.schema_name, request.table_name)
        return data
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.post("/execute-query")
def execute_sql_query(request: QueryRequest):
    try:
        result = execute_query(request.connection_details.dict(), request.query)
        return result
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/connectors")
def get_connectors(connect_url: Optional[str] = None):
    try:
        import requests

        base_url = _kafka_connect_base_url(connect_url)
        parsed_base_url = urlparse(base_url)
        connect_host_port = parsed_base_url.netloc
        response = requests.get(f"{base_url}/connectors")
        if response.status_code != 200:
            raise HTTPException(status_code=500, detail="Failed to fetch connectors")

        connectors_list = response.json()
        result = []

        for name in connectors_list:
            status_resp = requests.get(f"{base_url}/connectors/{name}/status")
            if status_resp.status_code == 200:
                status_data = status_resp.json()
                connector_type = status_data.get("type", "source")  # Default to source
                config_resp = requests.get(f"{base_url}/connectors/{name}/config")
                connector_config = (
                    config_resp.json() if config_resp.status_code == 200 else {}
                )
                connector_class = connector_config.get("connector.class", "")
                topic_prefix = (connector_config.get("topic.prefix") or "").strip()
                table_include_list = (
                    connector_config.get("table.include.list") or ""
                ).strip()

                if connector_type == "source" and topic_prefix and table_include_list:
                    topic = f"{topic_prefix}.{table_include_list}"
                else:
                    topic = (
                        connector_config.get("topics")
                        or connector_config.get("topics.regex")
                        or connector_config.get("topic.prefix")
                        or connector_config.get("topic")
                        or "-"
                    )

                db_type = _infer_connector_db_type(name, connector_class, connector_config)

                # Normalize state
                state = "failed"
                # Check connector state
                conn_state = status_data.get("connector", {}).get("state", "").upper()
                # Check tasks state - if any task is FAILED, overall is FAILED. If all RUNNING, then RUNNING.
                tasks = status_data.get("tasks", [])

                if conn_state == "RUNNING":
                    state = "running"
                    for task in tasks:
                        if task.get("state") == "FAILED":
                            state = "failed"
                            break
                        elif task.get("state") == "PAUSED":
                            state = "paused"
                elif conn_state == "PAUSED":
                    state = "paused"
                elif conn_state == "FAILED":
                    state = "failed"

                result.append(
                    {
                        "name": name,
                        "type": connector_type,
                        "dbType": db_type,
                        "connectorClass": connector_class,
                        "topic": str(topic),
                        "connectHostPort": connect_host_port,
                        "status": state,
                    }
                )

        return result
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/connectors/plugin-check")
def check_connector_plugin(
    connect_url: Optional[str] = None,
    class_name: str = FLAT_JSON_TRANSFORM_CLASS,
):
    try:
        base_url = _kafka_connect_base_url(connect_url)
        plugin_class = (class_name or "").strip()
        if not plugin_class:
            raise HTTPException(status_code=400, detail="class_name wajib diisi")

        return {
            "connectUrl": base_url,
            "className": plugin_class,
            "available": _has_connector_plugin(base_url, plugin_class),
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/lineage/graph")
def get_lineage_graph(connect_url: Optional[str] = None):
    try:
        return _build_lineage_graph(connect_url)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/lineage/mirror-graph")
def get_mirror_lineage_graph(connect_url: Optional[str] = None):
    try:
        return _build_mirror_lineage_graph(connect_url)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/lineage/topic-details")
def get_lineage_topic_details(topic: str, connect_url: Optional[str] = None):
    try:
        normalized_topic = (topic or "").strip()
        if not normalized_topic:
            raise HTTPException(status_code=400, detail="Query parameter 'topic' wajib diisi")
        return _build_topic_details(normalized_topic, connect_url)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/connectors/secrets/upload")
async def upload_connector_secret(
    file: UploadFile = File(...),
    cluster: str = Form(...),
    store_kind: str = Form(...),
):
    normalized_cluster = cluster.strip().lower()
    normalized_store_kind = store_kind.strip().lower()

    if normalized_cluster not in {"source", "target"}:
        raise HTTPException(status_code=400, detail="cluster harus source atau target")

    if normalized_store_kind not in {"truststore", "keystore"}:
        raise HTTPException(status_code=400, detail="store_kind harus truststore atau keystore")

    extension = _connect_secret_extension(file.filename or "")
    upload_dir = _connect_secret_upload_dir()
    try:
        upload_dir.mkdir(parents=True, exist_ok=True)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Upload directory tidak bisa dibuat: {exc}")

    upload_root = upload_dir.resolve()
    generated_filename = _connect_secret_filename(
        normalized_cluster, normalized_store_kind, extension
    )
    destination = (upload_root / generated_filename).resolve()

    if destination.parent != upload_root:
        raise HTTPException(status_code=400, detail="Invalid upload path")

    if not os.access(upload_root, os.W_OK):
        raise HTTPException(status_code=500, detail="Upload directory tidak writable")

    size = await _write_uploaded_secret_file(
        file, destination, _connect_secret_max_upload_bytes()
    )
    connect_base_path = _connect_secret_base_path()

    return {
        "filename": generated_filename,
        "connectPath": f"{connect_base_path}/{generated_filename}",
        "size": size,
        "cluster": normalized_cluster,
        "storeKind": normalized_store_kind,
    }


@app.post("/connectors")
def create_connector(
    request: ConnectorConfigRequest, connect_url: Optional[str] = None
):
    try:
        import requests

        connector_name = request.name.strip()
        if not connector_name:
            raise HTTPException(status_code=400, detail="Connector name is required")

        if not isinstance(request.config, dict) or not request.config:
            raise HTTPException(status_code=400, detail="Connector config is required")

        payload = {"name": connector_name, "config": request.config}

        base_url = _kafka_connect_base_url(connect_url)
        _validate_flat_json_plugin(request.config, base_url)
        response = requests.post(f"{base_url}/connectors", json=payload)

        if response.status_code not in (200, 201):
            try:
                error_detail = response.json()
            except Exception:
                error_detail = response.text or "Failed to create connector"
            raise HTTPException(status_code=response.status_code, detail=error_detail)

        return {
            "message": f"Connector '{connector_name}' created successfully",
            "data": response.json(),
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.delete("/connectors/{connector_name}")
def delete_connector(connector_name: str, connect_url: Optional[str] = None):
    try:
        import requests

        normalized_name = connector_name.strip()
        if not normalized_name:
            raise HTTPException(status_code=400, detail="Connector name is required")

        encoded_name = quote(normalized_name, safe="")
        base_url = _kafka_connect_base_url(connect_url)
        response = requests.delete(f"{base_url}/connectors/{encoded_name}")

        if response.status_code not in (200, 202, 204):
            try:
                error_detail = response.json()
            except Exception:
                error_detail = response.text or "Failed to delete connector"
            raise HTTPException(status_code=response.status_code, detail=error_detail)

        return {"message": f"Connector '{normalized_name}' deleted successfully"}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/connectors/{connector_name}/config")
def get_connector_config(connector_name: str, connect_url: Optional[str] = None):
    try:
        import requests

        normalized_name = connector_name.strip()
        if not normalized_name:
            raise HTTPException(status_code=400, detail="Connector name is required")

        encoded_name = quote(normalized_name, safe="")
        base_url = _kafka_connect_base_url(connect_url)
        response = requests.get(f"{base_url}/connectors/{encoded_name}/config")

        if response.status_code != 200:
            try:
                error_detail = response.json()
            except Exception:
                error_detail = response.text or "Failed to fetch connector config"
            raise HTTPException(status_code=response.status_code, detail=error_detail)

        return {
            "name": normalized_name,
            "config": response.json(),
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/connectors/{connector_name}/status")
def get_connector_status(connector_name: str, connect_url: Optional[str] = None):
    try:
        import requests

        normalized_name = connector_name.strip()
        if not normalized_name:
            raise HTTPException(status_code=400, detail="Connector name is required")

        encoded_name = quote(normalized_name, safe="")
        base_url = _kafka_connect_base_url(connect_url)
        response = requests.get(f"{base_url}/connectors/{encoded_name}/status")

        if response.status_code != 200:
            try:
                error_detail = response.json()
            except Exception:
                error_detail = response.text or "Failed to fetch connector status"
            raise HTTPException(status_code=response.status_code, detail=error_detail)

        return response.json()
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.put("/connectors/{connector_name}/config")
def update_connector_config(
    connector_name: str,
    request: ConnectorUpdateRequest,
    connect_url: Optional[str] = None,
):
    try:
        import requests

        normalized_name = connector_name.strip()
        if not normalized_name:
            raise HTTPException(status_code=400, detail="Connector name is required")

        if not isinstance(request.config, dict) or not request.config:
            raise HTTPException(status_code=400, detail="Connector config is required")

        encoded_name = quote(normalized_name, safe="")
        base_url = _kafka_connect_base_url(connect_url)
        _validate_flat_json_plugin(request.config, base_url)
        response = requests.put(
            f"{base_url}/connectors/{encoded_name}/config", json=request.config
        )

        if response.status_code not in (200, 201):
            try:
                error_detail = response.json()
            except Exception:
                error_detail = response.text or "Failed to update connector config"
            raise HTTPException(status_code=response.status_code, detail=error_detail)

        return {
            "message": f"Connector '{normalized_name}' updated successfully",
            "data": response.json(),
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


def _control_connector(
    connector_name: str, action: str, connect_url: Optional[str] = None
):
    try:
        import requests

        normalized_name = connector_name.strip()
        if not normalized_name:
            raise HTTPException(status_code=400, detail="Connector name is required")

        encoded_name = quote(normalized_name, safe="")
        base_url = _kafka_connect_base_url(connect_url)
        response = requests.put(f"{base_url}/connectors/{encoded_name}/{action}")

        if response.status_code not in (200, 202, 204):
            try:
                error_detail = response.json()
            except Exception:
                error_detail = response.text or f"Failed to {action} connector"
            raise HTTPException(status_code=response.status_code, detail=error_detail)

        response_payload = None
        if response.text:
            try:
                response_payload = response.json()
            except Exception:
                response_payload = response.text

        result = {
            "message": f"Connector '{normalized_name}' {action} request accepted",
        }

        if response_payload is not None:
            result["data"] = response_payload

        return result
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.put("/connectors/{connector_name}/pause")
def pause_connector(connector_name: str, connect_url: Optional[str] = None):
    return _control_connector(connector_name, "pause", connect_url)


@app.put("/connectors/{connector_name}/resume")
def resume_connector(connector_name: str, connect_url: Optional[str] = None):
    return _control_connector(connector_name, "resume", connect_url)


@app.post("/connectors/{connector_name}/restart")
def restart_connector(connector_name: str, connect_url: Optional[str] = None):
    try:
        import requests

        normalized_name = connector_name.strip()
        if not normalized_name:
            raise HTTPException(status_code=400, detail="Connector name is required")

        encoded_name = quote(normalized_name, safe="")
        base_url = _kafka_connect_base_url(connect_url)
        response = requests.post(f"{base_url}/connectors/{encoded_name}/restart")

        if response.status_code not in (200, 202, 204):
            try:
                error_detail = response.json()
            except Exception:
                error_detail = response.text or "Failed to restart connector"
            raise HTTPException(status_code=response.status_code, detail=error_detail)

        response_payload = None
        if response.text:
            try:
                response_payload = response.json()
            except Exception:
                response_payload = response.text

        result = {
            "message": f"Connector '{normalized_name}' restart request accepted",
        }

        if response_payload is not None:
            result["data"] = response_payload

        return result
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
