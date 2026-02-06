import psycopg2
import mysql.connector
import pymssql
from typing import Dict, Any, List, Optional

def get_connection(config: Dict[str, Any]):
    db_type = config.get("type")
    
    if db_type == "PostgreSQL":
        return psycopg2.connect(
            host=config.get("host"),
            port=config.get("port"),
            dbname=config.get("database"),
            user=config.get("username"),
            password=config.get("password")
        )
    elif db_type == "MySQL":
        return mysql.connector.connect(
            host=config.get("host"),
            port=config.get("port"),
            database=config.get("database"),
            user=config.get("username"),
            password=config.get("password")
        )
    elif db_type == "SQL Server":
        return pymssql.connect(
            server=config.get("host"),
            port=config.get("port"),
            database=config.get("database"),
            user=config.get("username"),
            password=config.get("password")
        )
    else:
        raise ValueError(f"Unsupported database type: {db_type}")

def execute_query(config: Dict[str, Any], query: str) -> Dict[str, Any]:
    conn = None
    try:
        conn = get_connection(config)
        cursor = conn.cursor()
        cursor.execute(query)
        
        if cursor.description:
            columns = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall()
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

def fetch_table_data(config: Dict[str, Any], schema: Optional[str], table: str, limit: int = 100) -> List[Dict[str, Any]]:
    conn = None
    try:
        conn = get_connection(config)
        cursor = conn.cursor()
        
        table_name = f"{schema}.{table}" if schema else table
        query = f"SELECT * FROM {table_name} LIMIT {limit}"
        
        cursor.execute(query)
        
        if cursor.description:
            columns = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall()
            
            result = []
            for row in rows:
                item = {}
                for i, col in enumerate(columns):
                    item[col] = row[i]
                result.append(item)
            return result
        return []
            
    except Exception as e:
        raise e
    finally:
        if conn:
            conn.close()
