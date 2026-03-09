export interface Connector {
    name: string;
    type: "source" | "sink";
    status:
        | "running"
        | "paused"
        | "failed"
        | "unknown"
        | "not_managed"
        | "connect_not_configured"
        | "not_found";
    dbType: string;
    connectorClass?: string;
    topic?: string;
    connectHostPort?: string;
}

export const mockConnectors: Connector[] = [
    { name: "postgres-source-connector", type: "source", dbType: "PostgreSQL", status: "running" },
    { name: "mysql-source-connector", type: "source", dbType: "MySQL", status: "running" },
    { name: "mssql-connector-v1", type: "source", dbType: "SQL Server", status: "paused" },
    { name: "postgres-sink-connector", type: "sink", dbType: "PostgreSQL", status: "running" },
    { name: "postgres-sink-connector-v1", type: "sink", dbType: "PostgreSQL", status: "failed" },
    { name: "postgres-sink-connector-mysql", type: "sink", dbType: "PostgreSQL", status: "running" },
];

export interface DatabaseConfig {
    type: string;
    host: string;
    port: string;
    database: string;
    username: string;
    password: string;
    schema?: string;
    table?: string;
}

export const defaultSourceConfig = {
    name: "mysql-source-connector",
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "database.hostname": "172.18.0.1",
    "database.port": "3307",
    "database.user": "root",
    "database.password": "root_password",
    "database.dbname": "source_db",
    "database.server.id": "184054",
    "topic.prefix": "dbserver1",
    "schema.include.list": "source_db",
    "table.include.list": "source_db.customers",
    "transforms": "openlineage",
    "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
    "snapshot.mode": "initial",
    "snapshot.include.collection.list": "source_db.customers",
    "snapshot.fetch.size": "1024",
    "slot.name": "",
    "plugin.name": "",
    "publication.name": "",
};

export const defaultSinkConfig = {
    name: "postgres-sink-connector",
    "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
    "tasks.max": "1",
    "topics": "dbserver1.source_db.customers",
    "connection.url": "jdbc:postgresql://172.18.0.1:5433/sink_db",
    "connection.username": "postgres",
    "connection.password": "postgres_password",
    "insert.mode": "upsert",
    "delete.enabled": "true",
    "primary.key.mode": "record_key",
    "primary.key.fields": "id",
    "schema.evolution": "basic",
    "table.name.format": "customers",
    "batch.size": "1000",
};

export interface TableRow {
    id: number;
    [key: string]: string | number | boolean | null;
}

export const mockSourceTableData: TableRow[] = Array.from({ length: 50 }, (_, i) => ({
    id: i + 1,
    first_name: ["Alice", "Bob", "Charlie", "Diana", "Eve", "Frank", "Grace", "Henry"][i % 8],
    last_name: ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis"][i % 8],
    email: `user${i + 1}@example.com`,
    created_at: new Date(2024, 0, 1 + i).toISOString().split("T")[0],
    is_active: i % 3 !== 0,
}));

export const mockSinkTableData: TableRow[] = Array.from({ length: 35 }, (_, i) => ({
    id: i + 1,
    first_name: ["Alice", "Bob", "Charlie", "Diana", "Eve", "Frank", "Grace"][i % 7],
    last_name: ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller"][i % 7],
    email: `user${i + 1}@example.com`,
    synced_at: new Date(2024, 0, 2 + i).toISOString().split("T")[0],
    is_active: i % 4 !== 0,
}));

export const mockQueryResult = {
    columns: ["id", "first_name", "last_name", "email"],
    rows: [
        [1, "Alice", "Smith", "alice@example.com"],
        [2, "Bob", "Johnson", "bob@example.com"],
        [3, "Charlie", "Williams", "charlie@example.com"],
        [4, "Diana", "Brown", "diana@example.com"],
        [5, "Eve", "Jones", "eve@example.com"],
    ],
};
