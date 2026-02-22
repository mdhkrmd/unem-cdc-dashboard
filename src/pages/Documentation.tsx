import { useState } from "react";
import { Header } from "@/components/cdc/Header";
import { Accordion, AccordionContent, AccordionItem, AccordionTrigger } from "@/components/ui/accordion";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { toast } from "@/hooks/use-toast";
import { BookOpenText, Check, Copy, Database, ShieldCheck, Workflow } from "lucide-react";

type CommandBlock = {
  title: string;
  sql: string;
  status: "required" | "optional";
};

type DocSection = {
  id: string;
  title: string;
  summary: string;
  steps: string[];
  blocks: CommandBlock[];
  notes: string[];
};

const sections: DocSection[] = [
  {
    id: "postgresql",
    title: "PostgreSQL (Debezium Source)",
    summary: "Gunakan role khusus Debezium untuk memastikan akses CDC terkontrol, aman, dan mudah diaudit.",
    steps: [
      "Buat role Debezium dan berikan akses minimum untuk koneksi, schema, dan membaca tabel.",
      "Jika throughput tinggi, sesuaikan parameter WAL agar proses streaming CDC lebih stabil.",
      "Jika publication dibuat otomatis oleh Debezium, tambahkan hak CREATE di level database.",
    ],
    blocks: [
      {
        title: "Runtime minimum",
        status: "required",
        sql: `CREATE ROLE debezium WITH LOGIN PASSWORD '***' REPLICATION;
GRANT CONNECT ON DATABASE <nama_db> TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;

GRANT ALL PRIVILEGES ON DATABASE <nama_db> TO debezium;`,
      },
      {
        title: "Ubah WAL Size",
        status: "optional",
        sql: `ALTER SYSTEM SET max_wal_senders = 35;
ALTER SYSTEM SET wal_level = 'logical';
ALTER SYSTEM SET log_statement = 'all';
ALTER SYSTEM SET log_min_duration_statement = 0;
ALTER SYSTEM SET max_wal_size = '5GB';
ALTER SYSTEM SET wal_keep_size = '2GB';`,
      },
      {
        title: "Grant privileges",
        status: "optional",
        sql: `GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO debezium;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO debezium;`,
      },
      {
        title: "Jika Debezium membuat publication",
        status: "optional",
        sql: `GRANT CREATE ON DATABASE appdb TO debezium;`,
      },
    ],
    notes: [
      "Butuh REPLICATION untuk replication slot dan stream WAL.",
      "Jika publication dibuat manual oleh admin, hak CREATE bisa dihindari.",
    ],
  },
  {
    id: "mysql",
    title: "MySQL (Debezium Source)",
    summary: "Pastikan user Debezium memiliki akses snapshot awal serta kemampuan membaca binlog secara berkelanjutan.",
    steps: [
      "Buat user Debezium khusus, lalu beri privilege runtime minimum global.",
      "Berikan akses tabel sumber yang akan dipantau CDC.",
      "Setelah grant selesai, lakukan FLUSH PRIVILEGES agar perubahan aktif.",
    ],
    blocks: [
      {
        title: "Runtime minimum umum",
        status: "required",
        sql: `CREATE USER 'debezium'@'%' IDENTIFIED BY '***';
GRANT SELECT, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
GRANT ALL PRIVILEGES ON test_cdc_source.orders TO 'debezium'@'%';

GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
GRANT REPLICATION CLIENT ON *.* TO 'debezium'@'%';

FLUSH PRIVILEGES;`,
      },
    ],
    notes: ["Debezium membaca binlog dan melakukan SELECT saat initial snapshot."],
  },
  {
    id: "mariadb",
    title: "MariaDB (Debezium Source)",
    summary: "Skema hak akses sejalan dengan MySQL: membaca snapshot awal dan log replikasi untuk perubahan data.",
    steps: [
      "Buat user Debezium dan berikan privilege minimum global.",
      "Berikan akses pada tabel yang menjadi sumber CDC.",
      "Aktifkan perubahan grant melalui FLUSH PRIVILEGES.",
    ],
    blocks: [
      {
        title: "Runtime minimum umum",
        status: "required",
        sql: `CREATE USER 'debezium'@'%' IDENTIFIED BY '***';
GRANT SELECT, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
GRANT ALL PRIVILEGES ON test_cdc_source.orders TO 'debezium'@'%';

GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
GRANT REPLICATION CLIENT ON *.* TO 'debezium'@'%';

FLUSH PRIVILEGES;`,
      },
    ],
    notes: ["Sama prinsipnya dengan MySQL: binlog + snapshot read."],
  },
  {
    id: "sql-server",
    title: "SQL Server (Debezium Source)",
    summary: "CDC SQL Server memerlukan aktivasi awal oleh sysadmin, kemudian akun Debezium diberi hak baca yang relevan.",
    steps: [
      "Lakukan enable CDC pada database dan tabel satu kali dari akun berprivilege tinggi.",
      "Siapkan login/user Debezium dan grant hak server-level + database-level.",
      "Verifikasi status CDC, tracking table, dan SQL Server Agent sebelum konektor dijalankan.",
    ],
    blocks: [
      {
        title: "Setup/admin (sekali, oleh sysadmin)",
        status: "required",
        sql: `EXEC sys.sp_cdc_enable_db;
EXEC sys.sp_cdc_enable_table 
  @source_schema = 'dbo',
  @source_name   = 'orders',
  @role_name     = 'dbz_reader';`,
      },
      {
        title: "Runtime akun Debezium",
        status: "required",
        sql: `GRANT VIEW SERVER STATE TO [debezium_login];

CREATE USER [debezium_user] FOR LOGIN [debezium_login];
GRANT VIEW DATABASE STATE TO [debezium_user];
GRANT SELECT ON SCHEMA::dbo TO [debezium_user];
GRANT SELECT ON SCHEMA::cdc TO [debezium_user];
EXEC sp_addrolemember N'dbz_reader', N'debezium_user';`,
      },
      {
        title: "Cek CDC enabled dan status tabel",
        status: "required",
        sql: `SELECT name, is_cdc_enabled FROM sys.databases 
WHERE name = 'TestDatabase'

SELECT name, is_cdc_enabled FROM sys.databases 
WHERE name = 'sink_mssql'

select name,type,type_desc,is_tracked_by_cdc from sys.tables 
WHERE name = 'orders_sink'`,
      },
      {
        title: "Enable SQL Agent dan validasi akhir",
        status: "optional",
        sql: `EXEC xp_servicecontrol 'QUERYSTATE', 'SQLServerAgent';

SELECT servicename, status_desc FROM sys.dm_server_services 
WHERE servicename = 'SQL Server Agent (MSSQLSERVER)';

SELECT name, is_cdc_enabled
FROM sys.databases
WHERE name = 'TestDatabase';

SELECT s.name AS schema_name, t.name AS table_name, t.is_tracked_by_cdc
FROM sys.tables t
JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE s.name = 'dbo' AND t.name = 'orders_sink';

EXEC sys.sp_cdc_help_change_data_capture;`,
      },
    ],
    notes: [
      "Enable CDC wajib dilakukan dulu oleh akun dengan hak akses tinggi.",
      "Runtime Debezium cukup baca CDC artifacts dan tabel sumber.",
    ],
  },
  {
    id: "oracle",
    title: "Oracle (Debezium Source, umum: LogMiner)",
    summary: "Oracle memerlukan konfigurasi lebih rinci karena sensitif terhadap arsitektur CDB/PDB dan mekanisme LogMiner.",
    steps: [
      "Buat user connector, berikan session/object privilege dasar, dan atur quota.",
      "Jalankan grant CDC sebagai SYSTEM/SYS pada container yang sesuai.",
      "Aktifkan supplemental logging agar perubahan row dapat ditangkap secara lengkap.",
      "Jika memakai common user (root), pastikan grant CONTAINER=ALL dan lanjutkan grant pada PDB.",
    ],
    blocks: [
      {
        title: "Runtime minimum praktis (LogMiner)",
        status: "required",
        sql: `CREATE USER ORACLECDC IDENTIFIED BY "YourPassword123";
GRANT CREATE SESSION, CREATE TABLE, CREATE TRIGGER TO ORACLECDC;
ALTER USER ORACLECDC QUOTA UNLIMITED ON USERS;`,
      },
      {
        title: "Grant akses CDC (jalankan sebagai SYSTEM/SYS)",
        status: "required",
        sql: `ALTER SESSION SET CONTAINER = XEPDB1;

GRANT CREATE SESSION TO ORACLECDC;
GRANT CREATE TABLE TO ORACLECDC;
GRANT CREATE TRIGGER TO ORACLECDC;
GRANT UNLIMITED TABLESPACE TO ORACLECDC;

GRANT SELECT_CATALOG_ROLE TO ORACLECDC;
GRANT EXECUTE_CATALOG_ROLE TO ORACLECDC;
GRANT LOGMINING TO ORACLECDC;
GRANT SELECT ANY TRANSACTION TO ORACLECDC;
GRANT FLASHBACK ANY TABLE TO ORACLECDC;
GRANT SELECT ANY TABLE TO ORACLECDC;`,
      },
      {
        title: "Supplemental logging (wajib CDC)",
        status: "required",
        sql: `ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
ALTER TABLE ORACLECDC.ORDERS ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;`,
      },
      {
        title: "Root (common user) + grant di PDB",
        status: "optional",
        sql: `SHOW CON_NAME;
CREATE USER C##DBZ IDENTIFIED BY "StrongPass123";
GRANT CREATE SESSION, SET CONTAINER, LOGMINING TO C##DBZ CONTAINER=ALL;
GRANT SELECT_CATALOG_ROLE TO C##DBZ CONTAINER=ALL;
GRANT EXECUTE_CATALOG_ROLE TO C##DBZ CONTAINER=ALL;
GRANT SELECT ANY TRANSACTION TO C##DBZ CONTAINER=ALL;
GRANT FLASHBACK ANY TABLE TO C##DBZ CONTAINER=ALL;
GRANT SELECT ANY TABLE TO C##DBZ CONTAINER=ALL;

ALTER SESSION SET CONTAINER = XEPDB1;
GRANT CREATE SESSION TO C##DBZ;
GRANT SELECT ON ORACLECDC.ORDERS TO C##DBZ;`,
      },
    ],
    notes: [
      "Oracle lebih rumit dan sensitif terhadap versi serta arsitektur (CDB/PDB, LogMiner).",
      "Untuk beberapa kasus, lebih baik menjalankan query akses dari console: sqlplus / as sysdba.",
    ],
  },
  {
    id: "clickhouse",
    title: "ClickHouse (OLAP target/sink)",
    summary: "Dalam arsitektur Debezium, ClickHouse umumnya digunakan sebagai sink untuk kebutuhan analitik.",
    steps: [
      "Jika ClickHouse sebagai target ingest, beri hak INSERT dan hak DDL bila auto-create/evolve aktif.",
      "Jika untuk analitik read-only, cukup beri hak SELECT.",
      "Alternatif lain: gunakan user CDC khusus dan cek hasil grant setelah konfigurasi.",
    ],
    blocks: [
      {
        title: "ClickHouse sebagai target ingest",
        status: "required",
        sql: `CREATE USER debezium_sink IDENTIFIED WITH sha256_password BY '***';
GRANT INSERT ON analytics.* TO debezium_sink;
GRANT CREATE TABLE, ALTER TABLE, DROP TABLE ON analytics.* TO debezium_sink;
GRANT SELECT ON analytics.* TO debezium_sink;

GRANT SELECT ON analytics.* TO analyst_ro;`,
      },
      {
        title: "Alternatif user CDC",
        status: "optional",
        sql: `CREATE USER IF NOT EXISTS cdc_user IDENTIFIED WITH plaintext_password BY 'strong_password';
GRANT SELECT, INSERT, UPDATE, DELETE ON clickhouse_cdc.orders TO cdc_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON clickhouse_cdc.orders_cdc TO cdc_user;
GRANT SHOW TABLES, CREATE TABLE ON clickhouse_cdc.* TO cdc_user;
SHOW GRANTS FOR cdc_user;`,
      },
    ],
    notes: ["Debezium bukan source connector ClickHouse; biasanya ClickHouse dipakai sebagai sink via Kafka Connect sink connector."],
  },
];

const preExecutionChecklist = [
  "Konfirmasi database mana yang digunakan (source/sink) dan versi engine database-nya.",
  "Siapkan akun admin/sysadmin bila ada langkah setup yang membutuhkan privilege tinggi.",
  "Ganti placeholder seperti <nama_db>, nama schema, nama tabel, dan password sesuai environment client.",
  "Pastikan perubahan dilakukan di environment yang benar (dev / staging / production).",
  "Simpan hasil query grant dan screenshot/verifikasi sebagai bukti implementasi.",
];

const safetyTips = [
  "Utamakan akun khusus Debezium/CDC, jangan memakai akun aplikasi utama.",
  "Gunakan password kuat dan rotasi credential sesuai kebijakan keamanan client.",
  "Berikan privilege minimum terlebih dahulu, lalu tambahkan hanya jika konektor memang memerlukan.",
  "Lakukan uji koneksi dan snapshot pada data non-kritis sebelum aktivasi penuh di production.",
];

const dbVisualMap: Record<string, { short: string; className: string }> = {
  postgresql: { short: "PG", className: "bg-sky-500/15 text-sky-700 dark:text-sky-300" },
  mysql: { short: "MY", className: "bg-orange-500/15 text-orange-700 dark:text-orange-300" },
  mariadb: { short: "MA", className: "bg-amber-500/15 text-amber-700 dark:text-amber-300" },
  "sql-server": { short: "MS", className: "bg-emerald-500/15 text-emerald-700 dark:text-emerald-300" },
  oracle: { short: "OR", className: "bg-rose-500/15 text-rose-700 dark:text-rose-300" },
  clickhouse: { short: "CH", className: "bg-yellow-500/15 text-yellow-700 dark:text-yellow-300" },
};

function DatabaseGlyph({ id }: { id: string }) {
  const meta = dbVisualMap[id] ?? { short: "DB", className: "bg-muted text-muted-foreground" };

  return (
    <span
      className={`inline-flex h-5 min-w-5 items-center justify-center rounded-full px-1 text-[10px] font-semibold ${meta.className}`}
      aria-hidden="true"
    >
      {meta.short}
    </span>
  );
}

function QueryBlock({ title, sql, status }: CommandBlock) {
  const [isCopied, setIsCopied] = useState(false);

  const copyQuery = async () => {
    try {
      await navigator.clipboard.writeText(sql);
      setIsCopied(true);
      toast({
        title: "Query berhasil disalin",
        description: `${title} siap ditempel di SQL client Anda.`,
      });
      setTimeout(() => setIsCopied(false), 1800);
    } catch {
      toast({
        title: "Gagal menyalin query",
        description: "Silakan salin manual dari blok query.",
        variant: "destructive",
      });
    }
  };

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <p className="text-sm font-semibold text-foreground">{title}</p>
          <Badge
            variant="outline"
            className={
              status === "required"
                ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300"
                : "border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-300"
            }
          >
            {status === "required" ? "Required" : "Optional"}
          </Badge>
        </div>
        <Button type="button" variant="outline" size="sm" className="h-8 px-2.5 text-xs" onClick={copyQuery}>
          {isCopied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
          {isCopied ? "Tersalin" : "Copy Query"}
        </Button>
      </div>
      <pre className="overflow-x-auto rounded-lg border border-border/80 bg-background/80 p-4">
        <code className="font-mono text-xs leading-6 text-foreground sm:text-sm">{sql}</code>
      </pre>
    </div>
  );
}

const Documentation = () => {
  const [activeFilter, setActiveFilter] = useState<string>("all");
  const [openSections, setOpenSections] = useState<string[]>([]);

  const visibleSections = activeFilter === "all" ? sections : sections.filter((section) => section.id === activeFilter);
  const allVisibleExpanded =
    visibleSections.length > 0 && visibleSections.every((section) => openSections.includes(section.id));

  const handleCopyAll = async (section: DocSection) => {
    const mergedQueries = section.blocks.map((block) => `-- ${block.title}\n${block.sql}`).join("\n\n");

    try {
      await navigator.clipboard.writeText(mergedQueries);
      toast({
        title: "Seluruh query berhasil disalin",
        description: `Semua query ${section.title} siap digunakan.`,
      });
    } catch {
      toast({
        title: "Gagal menyalin seluruh query",
        description: "Silakan salin manual dari setiap blok query.",
        variant: "destructive",
      });
    }
  };

  const handleFilterChange = (id: string) => {
    setActiveFilter(id);
    if (id !== "all") {
      setOpenSections((current) => (current.includes(id) ? current : [...current, id]));
      setTimeout(() => {
        const target = document.getElementById(`doc-section-${id}`);
        target?.scrollIntoView({ behavior: "smooth", block: "start" });
      }, 80);
      return;
    }
    setTimeout(() => {
      const target = document.getElementById("documentation-content");
      target?.scrollIntoView({ behavior: "smooth", block: "start" });
    }, 80);
  };

  const toggleVisibleSections = () => {
    if (allVisibleExpanded) {
      const visibleIds = new Set(visibleSections.map((section) => section.id));
      setOpenSections((current) => current.filter((id) => !visibleIds.has(id)));
      return;
    }

    setOpenSections((current) => {
      const merged = new Set([...current, ...visibleSections.map((section) => section.id)]);
      return Array.from(merged);
    });
  };

  return (
    <div className="min-h-screen bg-background">
      <Header />

      <main className="container mx-auto max-w-7xl space-y-8 px-6 py-8">
        <section className="relative overflow-hidden rounded-2xl border border-border/70 bg-card p-6 shadow-sm sm:p-8">
          <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(circle_at_top_right,hsl(var(--primary)/0.16),transparent_46%),radial-gradient(circle_at_bottom_left,hsl(var(--accent)/0.18),transparent_42%)]" />
          <div className="relative space-y-4">
            <Badge variant="secondary" className="gap-1.5 rounded-full px-3 py-1 text-[11px] uppercase tracking-[0.14em]">
              <BookOpenText className="h-3.5 w-3.5" />
              CDC Access Documentation
            </Badge>
            <div className="space-y-2">
              <h2 className="text-2xl font-semibold tracking-tight text-foreground sm:text-3xl">
                Panduan Hak Akses Database untuk CDC
              </h2>
              <p className="max-w-3xl text-sm leading-6 text-muted-foreground sm:text-base">
                Halaman ini merangkum langkah pemberian hak akses untuk berbagai database source dan sink pada implementasi
                CDC. Seluruh query penting dari dokumen asli tetap dipertahankan, lalu disusun ulang agar lebih terstruktur,
                konsisten, dan mudah diikuti oleh tim client.
              </p>
            </div>
          </div>
        </section>

        <section className="grid gap-4 md:grid-cols-3">
          <Card className="border-border/70 bg-card/70 backdrop-blur-sm">
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-base">
                <ShieldCheck className="h-4 w-4 text-primary" />
                Prinsip Akses
              </CardTitle>
            </CardHeader>
            <CardContent>
              <CardDescription className="text-sm leading-6 text-muted-foreground">
                Terapkan prinsip least privilege: mulai dari akses minimum, lalu tingkatkan hanya jika diperlukan runtime.
              </CardDescription>
            </CardContent>
          </Card>

          <Card className="border-border/70 bg-card/70 backdrop-blur-sm">
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-base">
                <Database className="h-4 w-4 text-primary" />
                Cakupan Database
              </CardTitle>
            </CardHeader>
            <CardContent>
              <CardDescription className="text-sm leading-6 text-muted-foreground">
                PostgreSQL, MySQL, MariaDB, SQL Server, Oracle, dan ClickHouse.
              </CardDescription>
            </CardContent>
          </Card>

          <Card className="border-border/70 bg-card/70 backdrop-blur-sm">
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-base">
                <Workflow className="h-4 w-4 text-primary" />
                Cara Pakai
              </CardTitle>
            </CardHeader>
            <CardContent>
              <CardDescription className="text-sm leading-6 text-muted-foreground">
                Pilih database terkait, ikuti urutan langkah, lalu jalankan query sesuai environment yang digunakan.
              </CardDescription>
            </CardContent>
          </Card>
        </section>

        <section className="space-y-4 rounded-2xl border border-border/70 bg-card p-4 shadow-sm sm:p-6">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <h3 className="text-base font-semibold text-foreground">Navigasi cepat dokumentasi</h3>
              <p className="text-sm text-muted-foreground">Pilih database untuk fokus membaca atau tampilkan semua section.</p>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Badge variant="outline" className="border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300">
                Required
              </Badge>
              <Badge variant="outline" className="border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-300">
                Optional
              </Badge>
              <Button type="button" size="sm" variant="outline" onClick={toggleVisibleSections}>
                <span className={`inline-block transition-transform ${allVisibleExpanded ? "rotate-180" : "rotate-0"}`}>𝐕</span>
                {allVisibleExpanded ? "Collapse visible" : "Expand visible"}
              </Button>
            </div>
          </div>

          <div className="flex flex-wrap gap-2">
            <Button
              type="button"
              size="sm"
              variant={activeFilter === "all" ? "default" : "outline"}
              onClick={() => handleFilterChange("all")}
            >
              Semua database
            </Button>
            {sections.map((section) => (
              <Button
                key={section.id}
                type="button"
                size="sm"
                variant={activeFilter === section.id ? "default" : "outline"}
                onClick={() => handleFilterChange(section.id)}
              >
                <DatabaseGlyph id={section.id} />
                {section.title.split("(")[0].trim()}
              </Button>
            ))}
          </div>
        </section>

        <section className="grid gap-4 lg:grid-cols-[1.2fr_0.8fr]">
          <Card className="border-border/70 bg-card/80">
            <CardHeader>
              <CardTitle className="text-lg">Checklist Sebelum Eksekusi</CardTitle>
              <CardDescription>
                Checklist singkat ini membantu tim client memastikan query dijalankan pada konteks yang benar.
              </CardDescription>
            </CardHeader>
            <CardContent>
              <ul className="space-y-2 text-sm text-muted-foreground">
                {preExecutionChecklist.map((item) => (
                  <li key={item} className="flex items-start gap-2 leading-6">
                    <span className="mt-1 h-1.5 w-1.5 rounded-full bg-primary" />
                    <span>{item}</span>
                  </li>
                ))}
              </ul>
            </CardContent>
          </Card>

          <Card className="border-border/70 bg-card/80">
            <CardHeader>
              <CardTitle className="text-lg">Catatan Penggunaan</CardTitle>
              <CardDescription>
                Penjelasan agar dokumentasi tetap aman digunakan di berbagai environment.
              </CardDescription>
            </CardHeader>
            <CardContent className="space-y-4">
              <div className="rounded-lg border border-border/70 bg-background/60 p-3">
                <p className="text-xs font-semibold uppercase tracking-wide text-foreground">Placeholder</p>
                <p className="mt-1 text-sm leading-6 text-muted-foreground">
                  Nilai seperti <code className="font-mono text-xs">&lt;nama_db&gt;</code>, username, schema, dan password harus
                  diganti sesuai standar naming client.
                </p>
              </div>
              <div className="rounded-lg border border-border/70 bg-background/60 p-3">
                <p className="text-xs font-semibold uppercase tracking-wide text-foreground">Praktik Aman</p>
                <ul className="mt-2 space-y-1.5 text-sm leading-6 text-muted-foreground">
                  {safetyTips.map((tip) => (
                    <li key={tip}>- {tip}</li>
                  ))}
                </ul>
              </div>
            </CardContent>
          </Card>
        </section>

        <section id="documentation-content" className="rounded-2xl border border-border/70 bg-card p-4 shadow-sm sm:p-6">
          <Accordion type="multiple" value={openSections} onValueChange={setOpenSections} className="space-y-2">
            {visibleSections.map((section) => (
              <AccordionItem
                key={section.id}
                id={`doc-section-${section.id}`}
                value={section.id}
                className="rounded-xl border border-border/70 px-4 data-[state=open]:bg-muted/30 sm:px-6"
              >
                <AccordionTrigger className="py-5 text-left hover:no-underline">
                  <div className="space-y-1">
                    <p className="flex items-center gap-2 text-base font-semibold text-foreground">
                      <DatabaseGlyph id={section.id} />
                      {section.title}
                    </p>
                    <p className="text-sm font-normal text-muted-foreground">{section.summary}</p>
                  </div>
                </AccordionTrigger>
                <AccordionContent className="space-y-6 pb-6">
                  <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-dashed border-border/70 bg-background/50 px-3 py-2">
                    <p className="text-xs text-muted-foreground">
                      {section.blocks.length} blok query tersedia untuk {section.title}
                    </p>
                    <Button type="button" variant="secondary" size="sm" className="h-8 px-2.5 text-xs" onClick={() => handleCopyAll(section)}>
                      <Copy className="h-3.5 w-3.5" />
                      Copy All Queries
                    </Button>
                  </div>

                  <div className="space-y-3 rounded-lg border border-border/70 bg-background/60 p-4">
                    <p className="text-sm font-semibold text-foreground">Langkah implementasi</p>
                    <ol className="space-y-2 pl-5 text-sm leading-6 text-muted-foreground">
                      {section.steps.map((step) => (
                        <li key={step} className="list-decimal">
                          {step}
                        </li>
                      ))}
                    </ol>
                  </div>

                  <div className="space-y-5">
                    {section.blocks.map((block) => (
                      <QueryBlock key={`${section.id}-${block.title}`} title={block.title} sql={block.sql} status={block.status} />
                    ))}
                  </div>

                  <div className="space-y-2 rounded-lg border border-primary/30 bg-primary/5 p-4">
                    <p className="text-sm font-semibold text-foreground">Catatan penting</p>
                    <ul className="space-y-1.5 text-sm leading-6 text-muted-foreground">
                      {section.notes.map((note) => (
                        <li key={note}>- {note}</li>
                      ))}
                    </ul>
                  </div>
                </AccordionContent>
              </AccordionItem>
            ))}
          </Accordion>
        </section>
      </main>

      <footer className="border-t border-border py-6 text-center text-xs text-muted-foreground">
        CDC Dashboard — Change Data Capture Management
      </footer>
    </div>
  );
};

export default Documentation;
