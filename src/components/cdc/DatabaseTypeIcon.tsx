type DatabaseTypeInput = string;

const dbMeta = {
  postgresql: { label: "PostgreSQL", short: "PG", className: "bg-sky-500/15 text-sky-700" },
  mysql: { label: "MySQL", short: "MY", className: "bg-orange-500/15 text-orange-700" },
  mariadb: { label: "MariaDB", short: "MA", className: "bg-amber-500/15 text-amber-700" },
  sqlserver: { label: "SQL Server", short: "MS", className: "bg-emerald-500/15 text-emerald-700" },
  oracle: { label: "Oracle", short: "OR", className: "bg-rose-500/15 text-rose-700" },
  clickhouse: { label: "ClickHouse", short: "CH", className: "bg-yellow-500/15 text-yellow-700" },
} as const;

const normalizeDbType = (value: DatabaseTypeInput) => {
  const normalized = value.toLowerCase();
  if (normalized.includes("postgres") || normalized.includes("citus")) return "postgresql";
  if (normalized.includes("mariadb")) return "mariadb";
  if (normalized.includes("mysql")) return "mysql";
  if (normalized.includes("mssql") || normalized.includes("sql server") || normalized.includes("sqlserver")) {
    return "sqlserver";
  }
  if (normalized.includes("oracle")) return "oracle";
  if (normalized.includes("clickhouse")) return "clickhouse";
  return null;
};

export function DatabaseTypeLabel({ type }: { type: DatabaseTypeInput }) {
  const key = normalizeDbType(type);

  if (!key) {
    return <span className="text-sm">{type}</span>;
  }

  const meta = dbMeta[key];

  return (
    <span className="inline-flex items-center gap-2">
      <span
        className={`inline-flex h-5 min-w-5 items-center justify-center rounded-full px-1 text-[10px] font-semibold ${meta.className}`}
      >
        {meta.short}
      </span>
      <span>{meta.label}</span>
    </span>
  );
}
