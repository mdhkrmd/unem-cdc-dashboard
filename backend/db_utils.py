import psycopg2
import mysql.connector
import pymssql
import importlib
import re
from typing import Dict, Any, List, Optional


_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_@$#]*$")


def _sanitize_identifier(identifier: str, db_type: Optional[str]) -> str:
    cleaned = (identifier or "").strip()
    if not cleaned:
        raise ValueError("Identifier cannot be empty")

    parts = [part.strip() for part in cleaned.split(".")]
    if not all(parts):
        raise ValueError(f"Invalid identifier: {identifier}")

    for part in parts:
        if not _IDENTIFIER_PATTERN.match(part):
            raise ValueError(f"Invalid identifier: {identifier}")

    if db_type == "SQL Server":
        return ".".join(f"[{part}]" for part in parts)
    return ".".join(parts)


def _normalize_query_for_db(config: Dict[str, Any], query: str) -> str:
    db_type = str(config.get("type") or "")
    normalized_query = (query or "").strip()

    if not normalized_query:
        return query

    if db_type == "Oracle":
        limit_match = re.search(
            r"\s+limit\s+(\d+)\s*;?\s*$", normalized_query, flags=re.IGNORECASE
        )
        if not limit_match:
            return query

        if not re.match(r"^\s*select\b", normalized_query, flags=re.IGNORECASE):
            return query

        limit_value = limit_match.group(1)
        query_without_limit = normalized_query[: limit_match.start()].rstrip()
        return f"{query_without_limit} FETCH FIRST {limit_value} ROWS ONLY"

    if db_type != "SQL Server":
        return query

    limit_match = re.search(
        r"\s+limit\s+(\d+)\s*;?\s*$", normalized_query, flags=re.IGNORECASE
    )
    if not limit_match:
        return query

    if not re.match(r"^\s*select\b", normalized_query, flags=re.IGNORECASE):
        return query

    limit_value = limit_match.group(1)
    query_without_limit = normalized_query[: limit_match.start()].rstrip()

    if re.match(r"^\s*select\s+distinct\b", query_without_limit, flags=re.IGNORECASE):
        converted = re.sub(
            r"^\s*select\s+distinct\b",
            f"SELECT DISTINCT TOP {limit_value}",
            query_without_limit,
            count=1,
            flags=re.IGNORECASE,
        )
    else:
        converted = re.sub(
            r"^\s*select\b",
            f"SELECT TOP {limit_value}",
            query_without_limit,
            count=1,
            flags=re.IGNORECASE,
        )

    return converted


def get_connection(config: Dict[str, Any]):
    db_type = str(config.get("type") or "")
    host = str(config.get("host") or "")
    port = str(config.get("port") or "")
    database = str(config.get("database") or "")
    username = str(config.get("username") or "")
    password = str(config.get("password") or "")
    timeout_raw = str(config.get("timeout_seconds") or "").strip()
    timeout_seconds = int(timeout_raw) if timeout_raw.isdigit() else None

    if db_type == "PostgreSQL":
        connect_args = {
            "host": host,
            "port": port,
            "dbname": database,
            "user": username,
            "password": password,
        }
        if timeout_seconds is not None:
            connect_args["connect_timeout"] = timeout_seconds
        return psycopg2.connect(**connect_args)
    elif db_type == "MySQL":
        connect_args = {
            "host": host,
            "port": port,
            "database": database,
            "user": username,
            "password": password,
        }
        if timeout_seconds is not None:
            connect_args["connection_timeout"] = timeout_seconds
        return mysql.connector.connect(**connect_args)
    elif db_type == "MariaDB":
        connect_args = {
            "host": host,
            "port": port,
            "database": database,
            "user": username,
            "password": password,
        }
        if timeout_seconds is not None:
            connect_args["connection_timeout"] = timeout_seconds
        return mysql.connector.connect(**connect_args)
    elif db_type == "SQL Server":
        connect_args = {
            "server": host,
            "port": port,
            "database": database,
            "user": username,
            "password": password,
        }
        if timeout_seconds is not None:
            connect_args["login_timeout"] = timeout_seconds
            connect_args["timeout"] = timeout_seconds
        return pymssql.connect(**connect_args)
    elif db_type == "Oracle":
        try:
            oracledb = importlib.import_module("oracledb")
        except ModuleNotFoundError:
            raise ValueError(
                "Oracle driver belum terpasang. Install package 'oracledb' di backend."
            )

        dsn = f"{host}:{port}/{database}"
        connect_args = {"user": username, "password": password, "dsn": dsn}
        if timeout_seconds is not None:
            connect_args["tcp_connect_timeout"] = timeout_seconds
        return oracledb.connect(**connect_args)
    elif db_type == "ClickHouse":
        try:
            clickhouse_connect = importlib.import_module("clickhouse_connect")
        except ModuleNotFoundError:
            raise ValueError(
                "ClickHouse driver belum terpasang. Install package 'clickhouse-connect' di backend."
            )

        connect_args = {
            "host": host,
            "port": int(port),
            "username": username,
            "password": password,
            "database": database,
        }
        if timeout_seconds is not None:
            connect_args["connect_timeout"] = timeout_seconds
            connect_args["send_receive_timeout"] = timeout_seconds
        return clickhouse_connect.get_client(**connect_args)
    else:
        raise ValueError(f"Unsupported database type: {db_type}")


def execute_query(config: Dict[str, Any], query: str) -> Dict[str, Any]:
    conn = None
    try:
        conn = get_connection(config)
        db_type = str(config.get("type") or "")

        if db_type == "ClickHouse":
            clickhouse_query = getattr(conn, "query")
            result = clickhouse_query(_normalize_query_for_db(config, query))
            columns = list(result.column_names or [])
            rows_data = [list(row) for row in (result.result_rows or [])]

            if columns:
                return {"columns": columns, "rows": rows_data}
            return {"columns": [], "rows": [], "message": "Query executed successfully"}

        cursor = conn.cursor()
        cursor.execute(_normalize_query_for_db(config, query))

        if cursor.description:
            columns = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall() or []
            # Convert rows to list of lists for JSON serialization
            rows_data = [list(row) for row in rows]
            return {"columns": columns, "rows": rows_data}
        else:
            conn.commit()
            return {"columns": [], "rows": [], "message": "Query executed successfully"}

    except Exception as e:
        raise e
    finally:
        if conn:
            conn.close()


def fetch_table_data(
    config: Dict[str, Any], schema: Optional[str], table: str, limit: int = 100
) -> List[Dict[str, Any]]:
    conn = None
    try:
        conn = get_connection(config)
        db_type = str(config.get("type") or "")
        safe_limit = max(1, min(int(limit), 1000))
        safe_table = _sanitize_identifier(table, db_type)
        safe_schema = _sanitize_identifier(schema, db_type) if schema else None
        table_name = f"{safe_schema}.{safe_table}" if safe_schema else safe_table

        if db_type == "ClickHouse":
            query = f"SELECT * FROM {table_name} LIMIT {safe_limit}"
            clickhouse_query = getattr(conn, "query")
            result = clickhouse_query(query)
            columns = list(result.column_names or [])
            rows = result.result_rows or []

            return [dict(zip(columns, row)) for row in rows]

        cursor = conn.cursor()

        if db_type == "SQL Server":
            query = f"SELECT TOP {safe_limit} * FROM {table_name}"
        elif db_type == "Oracle":
            query = f"SELECT * FROM {table_name} FETCH FIRST {safe_limit} ROWS ONLY"
        else:
            query = f"SELECT * FROM {table_name} LIMIT {safe_limit}"

        cursor.execute(query)

        if cursor.description:
            columns = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall() or []

            result = []
            for row in rows:
                item = dict(zip(columns, row))
                result.append(item)
            return result
        return []

    except Exception as e:
        raise e
    finally:
        if conn:
            conn.close()


def fetch_table_columns(
    config: Dict[str, Any], schema: Optional[str], table: str
) -> List[str]:
    conn = None
    try:
        conn = get_connection(config)
        db_type = str(config.get("type") or "")
        safe_table = (table or "").strip()
        safe_schema = (schema or "").strip() or None

        if not safe_table:
            raise ValueError("Table name is required")

        if db_type == "ClickHouse":
            table_name = _sanitize_identifier(safe_table, db_type)
            schema_name = _sanitize_identifier(safe_schema, db_type) if safe_schema else None
            qualified_name = f"{schema_name}.{table_name}" if schema_name else table_name
            clickhouse_query = getattr(conn, "query")
            result = clickhouse_query(f"DESCRIBE TABLE {qualified_name}")
            return [str(row[0]) for row in (result.result_rows or [])]

        cursor = conn.cursor()

        if db_type in {"MySQL", "MariaDB"}:
            database_name = safe_schema or str(config.get("database") or "").strip()
            cursor.execute(
                """
                SELECT COLUMN_NAME
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
                """,
                (database_name, safe_table),
            )
        elif db_type == "PostgreSQL":
            cursor.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
                """,
                (safe_schema or "public", safe_table),
            )
        elif db_type == "SQL Server":
            cursor.execute(
                """
                SELECT COLUMN_NAME
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
                ORDER BY ORDINAL_POSITION
                """,
                (safe_schema or "dbo", safe_table),
            )
        elif db_type == "Oracle":
            cursor.execute(
                """
                SELECT COLUMN_NAME
                FROM ALL_TAB_COLUMNS
                WHERE OWNER = :owner AND TABLE_NAME = :table_name
                ORDER BY COLUMN_ID
                """,
                {
                    "owner": (safe_schema or str(config.get("username") or "")).upper(),
                    "table_name": safe_table.upper(),
                },
            )
        else:
            return []

        rows = cursor.fetchall() or []
        return [str(row[0]) for row in rows]
    except Exception as e:
        raise e
    finally:
        if conn:
            conn.close()
