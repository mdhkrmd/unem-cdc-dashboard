from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import Optional, Dict, Any, List
from db_utils import get_connection, execute_query, fetch_table_data
from urllib.parse import quote, urlparse
import os

app = FastAPI()


def _cors_allowed_origins() -> List[str]:
    configured = os.getenv("CORS_ALLOWED_ORIGINS", "").strip()
    if not configured:
        return ["*"]
    origins = [item.strip() for item in configured.split(",") if item.strip()]
    return origins or ["*"]


app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_allowed_origins(),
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


def _kafka_connect_base_url(connect_url: Optional[str] = None) -> str:
    default_url = os.getenv(
        "KAFKA_CONNECT_URL",
        "http://kconnect.cdc-engine-lineage.svc.cluster.local:8083",
    ).rstrip("/")

    if connect_url and connect_url.strip():
        selected_url = connect_url.strip().rstrip("/")
    else:
        selected_url = default_url

    allowed_urls_raw = os.getenv("KAFKA_CONNECT_ALLOWED_URLS", "").strip()
    if allowed_urls_raw:
        allowed_urls = {
            item.strip().rstrip("/")
            for item in allowed_urls_raw.split(",")
            if item.strip()
        }
    else:
        allowed_urls = {default_url}

    if selected_url not in allowed_urls:
        raise HTTPException(
            status_code=400,
            detail="connect_url tidak diizinkan. Hubungi admin untuk whitelist endpoint ini.",
        )

    return selected_url


@app.post("/connect")
def test_connection(request: ConnectionRequest):
    try:
        conn = get_connection(request.dict())
        conn.close()
        return {"message": "Connection successful"}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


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

                # Infer DB type from name (simple heuristic)
                db_type = "Unknown"
                lower_name = name.lower()
                lower_class = connector_class.lower()
                if "mirror" in lower_class:
                    db_type = "Kafka"
                elif "postgres" in lower_name:
                    db_type = "PostgreSQL"
                elif "mariadb" in lower_name:
                    db_type = "MariaDB"
                elif "mysql" in lower_name:
                    db_type = "MySQL"
                elif "mssql" in lower_name or "sqlserver" in lower_name:
                    db_type = "SQL Server"
                elif "oracle" in lower_name:
                    db_type = "Oracle"
                elif "clickhouse" in lower_name:
                    db_type = "ClickHouse"
                elif "mongo" in lower_name:
                    db_type = "MongoDB"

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
