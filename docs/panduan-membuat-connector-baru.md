# Panduan Membuat Connector Baru

Dokumen ini disusun berdasarkan implementasi yang ada di project `unem-cdc-dashboard`. Fokusnya adalah membantu pengguna baru membuat connector melalui UI, tanpa harus membaca source code lebih dulu.

Bahasan utama pada panduan ini meliputi:

1. `Source Configuration Flat JSON`
2. `Source Configuration`
3. `Sink Configuration`
4. `Add Sink Kafka Configuration`

## 1. Tujuan Panduan

Panduan ini ditujukan untuk membantu Anda:

- memahami menu yang dipakai saat menambah connector baru,
- mengetahui field yang perlu diisi terlebih dahulu,
- membedakan kapan memakai source biasa, source flat, sink database, atau sink Kafka,
- menghindari kesalahan umum saat pertama kali mencoba.

## 2. Hal yang Perlu Disiapkan

Sebelum mulai, pastikan beberapa hal berikut sudah tersedia:

1. Aplikasi dashboard dapat diakses.
2. Kafka Connect tujuan sudah aktif.
3. Plugin connector yang dibutuhkan sudah terpasang di Kafka Connect.
4. Database source atau sink bisa diakses dari environment Kafka Connect.
5. Anda sudah mengetahui nama database, schema, tabel, topic, hostname, port, username, dan password yang akan dipakai.

Catatan penting:

- Menu `Add Connector` memakai endpoint Kafka Connect default dari backend, yaitu variabel environment `KAFKA_CONNECT_URL`.
- Menu `Add Sink Kafka` berbeda. Pada menu ini Anda memilih sendiri host dan port Kafka Connect yang akan dipakai.
- Jika backend memakai whitelist `KAFKA_CONNECT_ALLOWED_URLS`, endpoint Kafka Connect yang dimasukkan harus termasuk dalam daftar yang diizinkan.

## 3. Mengenal Menu yang Dipakai

Di halaman daftar connector, ada dua area utama yang perlu Anda kenali:

1. `Add Connector`
   Dipakai untuk membuat source connector dan sink connector database.

2. `Add Sink Kafka`
   Dipakai untuk membuat sink Kafka berbasis `MirrorSourceConnector`, yaitu replikasi topic dari satu cluster Kafka ke cluster Kafka lain.

Pada menu `Add Connector`, tersedia tiga tab:

1. `Source Configuration Flat JSON`
2. `Source Configuration`
3. `Sink Configuration`

## 4. Panduan `Source Configuration Flat JSON`

### 4.1 Kapan menu ini dipakai

Gunakan tab ini saat Anda ingin membuat **source connector dengan output yang lebih flat** atau lebih mudah dikonsumsi downstream.

Poin penting yang perlu dipahami:

- Walaupun nama tab-nya `Flat JSON`, input tetap dilakukan melalui form, bukan dengan menulis JSON mentah.
- Form ini menyiapkan pola source connector yang diarahkan ke output flat melalui konfigurasi transform tambahan.
- Pada bagian field tambahan, sistem sudah menyiapkan nilai default seperti `transforms`, `Flatten`, dan `JsonConverter`.

### 4.2 Database source yang didukung

Pada implementasi saat ini, tab ini mendukung source:

- PostgreSQL
- MySQL
- MariaDB
- SQL Server
- Oracle

### 4.3 Langkah membuat connector

1. Buka halaman daftar connector.
2. Klik tombol `Add Connector`.
3. Pilih tab `Source Configuration Flat JSON`.
4. Pilih jenis database source yang sesuai.
5. Isi field wajib yang muncul di form.
6. Buka bagian `Field Tambahan (Opsional)` bila Anda perlu meninjau atau menyesuaikan transform flat yang sudah disiapkan.
7. Klik `Apply Configuration`.
8. Setelah berhasil, cek apakah connector baru sudah muncul di daftar connector.

### 4.4 Field yang umumnya perlu diisi

Hampir semua source akan meminta informasi inti berikut:

- `name`
- `connector.class`
- `database.hostname`
- `database.port`
- `database.user`
- `database.password`
- `topic.prefix`
- `table.include.list`

Tambahan field penting per engine:

- PostgreSQL:
  `database.dbname`, `schema.include.list`, `snapshot.mode`, `snapshot.include.collection.list`
- MySQL dan MariaDB:
  `tasks.max`, `database.server.id`, `database.include.list`, `snapshot.mode`
- SQL Server:
  `database.names`, `database.encrypt`, `snapshot.mode`
- Oracle:
  `tasks.max`, `database.dbname`, `database.pdb.name`, `schema.include.list`, `snapshot.mode`

### 4.5 Hal yang perlu diperhatikan

- `name` harus unik agar tidak bentrok dengan connector lain di Kafka Connect.
- `connector.class` pada UI dalam kondisi terkunci. Anda bisa membukanya jika memang perlu mengubah kelas connector secara manual.
- `table.include.list` harus mengikuti format engine yang dipakai.
- `topic.prefix` akan memengaruhi nama topic hasil CDC.
- Untuk PostgreSQL, default `publication.autocreate.mode` di form adalah `disabled`. Artinya publication biasanya perlu disiapkan terlebih dahulu di database.

### 4.6 Contoh konfigurasi ringkas

Contoh referensi di repo:

- `config-debezium/source-mysql-flat.json`

Contoh ringkas:

```json
{
  "name": "mysql-source-connector-flat",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "tasks.max": "1",
    "database.hostname": "76.13.198.32",
    "database.port": "3306",
    "database.user": "dbuser",
    "database.password": "dbpassword",
    "topic.prefix": "dbzflat2",
    "database.include.list": "cdc_source",
    "table.include.list": "cdc_source.orders_flat_json",
    "snapshot.mode": "initial",
    "transforms": "unwrap,flatten",
    "transforms.flatten.type": "org.apache.kafka.connect.transforms.Flatten$Value"
  }
}
```

## 5. Panduan `Source Configuration`

### 5.1 Kapan menu ini dipakai

Gunakan tab ini saat Anda ingin membuat **source connector standar** untuk menangkap perubahan data dari database ke Kafka.

Menu ini cocok dipakai jika Anda ingin:

- memakai format source CDC biasa,
- mempertahankan konfigurasi Debezium yang lebih umum,
- menyesuaikan source per engine tanpa pola flat khusus.

### 5.2 Database source yang didukung

Source yang tersedia pada form ini:

- PostgreSQL
- MySQL
- MariaDB
- SQL Server
- Oracle

### 5.3 Langkah membuat connector

1. Buka halaman daftar connector.
2. Klik `Add Connector`.
3. Pilih tab `Source Configuration`.
4. Pilih jenis database source.
5. Isi field wajib sesuai engine.
6. Jika perlu, buka `Field Tambahan (Opsional)` untuk mengatur parameter lanjutan seperti `transforms`, `plugin.name`, `publication.autocreate.mode`, atau pengaturan schema history.
7. Klik `Apply Configuration`.
8. Setelah berhasil, cek daftar connector dan status connector.

### 5.4 Penjelasan field yang paling penting

- `name`
  Nama connector di Kafka Connect. Gunakan nama yang jelas dan konsisten.
- `connector.class`
  Menentukan plugin source yang dipakai.
- `topic.prefix`
  Prefix untuk topic hasil CDC.
- `table.include.list`
  Menentukan tabel yang dipantau connector.
- `snapshot.mode`
  Menentukan apakah connector mengambil snapshot awal atau hanya perubahan baru.
- `schema.history.internal.kafka.bootstrap.servers`
  Broker Kafka untuk schema history internal Debezium.
- `schema.history.internal.kafka.topic`
  Topic Kafka untuk menyimpan schema history.

Pilihan `snapshot.mode` yang tersedia pada UI:

- `initial`
- `initial_only`
- `never`

### 5.5 Tips per database

- PostgreSQL:
  Perhatikan `slot.name`, `publication.name`, dan `publication.autocreate.mode`.
- MySQL dan MariaDB:
  Pastikan `database.server.id` unik dan tidak bentrok dengan instance lain.
- SQL Server:
  Cek nilai `database.names` dan `database.encrypt` sesuai environment.
- Oracle:
  Pastikan `database.dbname` dan `database.pdb.name` tidak tertukar.

### 5.6 Contoh konfigurasi ringkas

Contoh referensi di repo:

- `config-debezium/source-mysql.json`
- `config-debezium/source-postgres.json`
- `config-debezium/source-oracle.json`

Contoh ringkas:

```json
{
  "name": "mysql-source",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "tasks.max": "1",
    "database.hostname": "76.13.192.106",
    "database.port": "3310",
    "database.user": "cdc_user",
    "database.password": "cdc_password",
    "topic.prefix": "mysql",
    "database.include.list": "inventory",
    "table.include.list": "inventory.employees",
    "snapshot.mode": "initial",
    "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
    "schema.history.internal.kafka.topic": "schema-changes.inventory"
  }
}
```

## 6. Panduan `Sink Configuration`

### 6.1 Kapan menu ini dipakai

Gunakan tab ini saat Anda ingin membuat **sink connector dari Kafka ke database target**.

Contohnya:

- topic Kafka dari source MySQL dikirim ke PostgreSQL,
- topic Kafka dari source Oracle dikirim ke SQL Server,
- topic Kafka dipakai untuk sink ke ClickHouse.

### 6.2 Database sink yang didukung

Pada implementasi saat ini, form sink mendukung:

- PostgreSQL
- MySQL
- MariaDB
- SQL Server
- Oracle
- ClickHouse

### 6.3 Langkah membuat connector

1. Buka halaman daftar connector.
2. Klik `Add Connector`.
3. Pilih tab `Sink Configuration`.
4. Pilih jenis database sink.
5. Isi field wajib yang muncul.
6. Jika target Anda adalah PostgreSQL, MySQL, MariaDB, SQL Server, atau Oracle, isi bagian koneksi terstruktur terlebih dahulu.
7. Periksa `Connection URL` yang dibuat otomatis oleh sistem.
8. Jika perlu, buka `Field Tambahan (Opsional)` untuk menyesuaikan parameter seperti `batch.size`, `hibernate.*`, converter, atau transform.
9. Klik `Apply Configuration`.
10. Verifikasi connector muncul dan statusnya berjalan dengan baik.

### 6.4 Field yang paling sering dipakai

Field inti sink database:

- `name`
- `connector.class`
- `tasks.max`
- `topics`
- `connection.username`
- `connection.password`
- `insert.mode`
- `delete.enabled`
- `primary.key.mode`
- `primary.key.fields`
- `schema.evolution`
- `table.name.format`

### 6.5 Penjelasan bagian koneksi sink

Untuk sink PostgreSQL, MySQL, MariaDB, SQL Server, dan Oracle, UI memakai pola koneksi terstruktur:

1. Isi `IP / Host`
2. Isi `Port`
3. Isi nama database atau service
4. Sistem akan membuat `connection.url` secara otomatis

Khusus PostgreSQL:

- ada field `Schema` opsional,
- bila diisi, nilainya akan masuk sebagai `currentSchema` pada JDBC URL.

Khusus MySQL, MariaDB, dan SQL Server:

- tersedia tombol `Advanced Connection Options`,
- bagian ini dipakai untuk opsi tambahan seperti `useSSL`, `serverTimezone`, `encrypt`, atau `trustServerCertificate`.

### 6.6 Catatan khusus untuk ClickHouse

Jika memilih sink ClickHouse:

- Anda tidak mengisi `connection.url` seperti sink JDBC biasa.
- Anda akan mengisi field seperti `hostname`, `port`, `ssl`, `database`, `username`, dan `password`.
- Field `Target Table` sangat penting. Dari field ini, aplikasi akan membentuk:
  - `topic2TableMap`
  - `clickhouse.table.name.format`
  - `table.name.format`

### 6.7 Hal yang perlu diperhatikan

- `topics` harus benar-benar sesuai dengan topic yang sudah ada di Kafka.
- `primary.key.fields` harus sesuai dengan nama kolom key pada event CDC.
- Jika source berasal dari Oracle, perhatikan huruf besar dan kecil nama kolom. Pada beberapa kasus, uppercase perlu dipertahankan.
- Beberapa default tersembunyi untuk sink MySQL, MariaDB, dan Oracle akan tetap dikirim ke backend, misalnya driver dan dialect JDBC. Jadi Anda tidak perlu menambahkannya lagi secara manual di field utama.

### 6.8 Contoh konfigurasi ringkas

Contoh referensi di repo:

- `config-debezium/sink-postgres.json`
- `config-debezium/sink-mysql.json`
- `config-debezium/sink-oracle.json`
- `config-debezium/sink-clickhouse.json`

Contoh ringkas:

```json
{
  "name": "postgres-sink-connector",
  "config": {
    "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
    "tasks.max": "1",
    "topics": "mysql.inventory.employees",
    "connection.url": "jdbc:postgresql://76.13.192.106:5433/postgres",
    "connection.username": "sink_citus",
    "connection.password": "password",
    "insert.mode": "upsert",
    "delete.enabled": "true",
    "primary.key.mode": "record_key",
    "primary.key.fields": "id",
    "schema.evolution": "basic",
    "table.name.format": "employees_sink"
  }
}
```

## 7. Panduan `Add Sink Kafka Configuration`

### 7.1 Kapan menu ini dipakai

Gunakan menu ini saat Anda ingin mengirim topic dari satu cluster Kafka ke cluster Kafka lain menggunakan `MirrorSourceConnector`.

Ini cocok dipakai jika:

- Anda punya Kafka source utama,
- Anda ingin topic tertentu diteruskan ke another Kafka,
- sink Anda bukan database, tetapi cluster Kafka lain.

### 7.2 Perbedaan penting dibanding `Add Connector`

Pada menu ini ada dua proses yang terjadi:

1. Sink target Kafka didaftarkan terlebih dahulu ke registry backend.
2. Setelah itu, connector `MirrorSourceConnector` dibuat ke Kafka Connect yang Anda pilih.

Jadi, menu ini bukan hanya membuat connector, tetapi juga menyimpan informasi sink Kafka agar bisa dikenali oleh dashboard.

### 7.3 Langkah membuat sink Kafka

1. Buka bagian `List All Sink Kafka Connectors`.
2. Klik tombol `Add Sink Kafka`.
3. Isi `Nama Sink Target`.
4. Isi `IP Kafka Connect`.
5. Isi `Port Kafka Connect`.
6. Isi field wajib konfigurasi connector.
7. Jika perlu, buka bagian `Field Tambahan (Opsional)`.
8. Klik `Apply Configuration`.
9. Verifikasi sink Kafka baru muncul di daftar.

### 7.4 Field wajib yang perlu diisi

Field yang wajib pada form ini:

- `sinkTargetName`
- `name`
- `connector.class`
- `tasks.max`
- `source.cluster.alias`
- `target.cluster.alias`
- `source.cluster.bootstrap.servers`
- `target.cluster.bootstrap.servers`
- `topics`
- `key.converter`
- `value.converter`

### 7.5 Field opsional yang umum dipakai

Beberapa field tambahan yang sudah disiapkan di form:

- `emit.heartbeats.enabled`
- `refresh.topics.enabled`
- `refresh.topics.interval.seconds`
- `sync.topic.configs.enabled`
- `sync.topic.acls.enabled`
- `replication.policy.class`

Default yang dipakai form saat ini sudah cukup aman untuk memulai, terutama jika Anda hanya ingin mereplikasi topic tanpa modifikasi nama topic.

### 7.6 Validasi yang perlu Anda tahu

Sebelum form dikirim, aplikasi akan memeriksa hal-hal berikut:

- nama sink target tidak boleh kosong,
- host Kafka Connect harus valid,
- port Kafka Connect harus berada pada rentang `1-65535`,
- field wajib connector tidak boleh kosong.

Selain itu, backend juga akan memeriksa:

- `deploymentMode` harus valid,
- `connectUrl` harus terisi untuk mode `managed_connect`,
- nama sink target tidak boleh duplikat.

### 7.7 Contoh konfigurasi ringkas

Contoh referensi di repo:

- `config-debezium/new-sink-kafka-mirror.json`

Contoh ringkas:

```json
{
  "name": "send-to-vps",
  "config": {
    "connector.class": "org.apache.kafka.connect.mirror.MirrorSourceConnector",
    "tasks.max": "1",
    "source.cluster.alias": "source",
    "target.cluster.alias": "sink",
    "source.cluster.bootstrap.servers": "76.13.192.106:19092",
    "target.cluster.bootstrap.servers": "76.13.192.106:29092",
    "topics": "source.flat.cdc_source.orders",
    "key.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
    "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
    "emit.heartbeats.enabled": "true",
    "replication.policy.class": "org.apache.kafka.connect.mirror.IdentityReplicationPolicy"
  }
}
```

### 7.8 Catatan praktis

- Jika tujuan Anda adalah sink ke Kafka lain, gunakan menu ini, bukan `Sink Configuration`.
- Jika proses pendaftaran sink target berhasil tetapi pembuatan connector gagal, entri sink target bisa saja sudah terlanjur tersimpan di backend. Dalam kondisi seperti ini, rapikan datanya sebelum mencoba ulang agar daftar sink tetap bersih.
- Jika endpoint Kafka Connect tidak masuk whitelist backend, proses pembuatan connector akan ditolak walaupun host dan port yang dimasukkan sudah benar.

## 8. Langkah Verifikasi Setelah Membuat Connector

Setelah membuat connector baru, lakukan pengecekan sederhana berikut:

1. Pastikan connector muncul di daftar.
2. Buka status connector jika tersedia.
3. Pastikan tidak ada error autentikasi database.
4. Pastikan topic source atau topic sink sesuai dengan yang direncanakan.
5. Jika sink database dipakai, cek apakah data mulai masuk ke tabel target.
6. Jika sink Kafka dipakai, cek apakah topic muncul di cluster Kafka target.

## 9. Kesalahan yang Paling Sering Terjadi

Beberapa kendala yang paling sering muncul saat pertama kali mencoba:

1. Salah memilih menu.
   `Source Configuration`, `Sink Configuration`, dan `Add Sink Kafka` punya tujuan yang berbeda.

2. Salah format nama tabel.
   Format `table.include.list` bisa berbeda antar database.

3. Nama connector sudah pernah dipakai.
   Kafka Connect akan menolak nama yang duplikat.

4. Topic belum ada atau salah nama.
   Ini sering terjadi pada sink connector.

5. `connection.url` tidak sesuai.
   Terutama pada sink database jika host, port, atau nama database salah.

6. Schema history belum benar.
   Umum terjadi pada source Debezium.

7. Endpoint Kafka Connect tidak sesuai environment.
   Ini sering terjadi saat berpindah antara server lokal, VPS, atau cluster lain.

## 10. Referensi Teknis di Repo

Jika nanti Anda ingin melacak implementasinya langsung di project, file-file berikut adalah referensi utamanya:

- `src/components/cdc/ConnectorList.tsx`
- `src/components/cdc/ConfigurationForm.tsx`
- `src/components/cdc/KafkaSinkConfigurationForm.tsx`
- `backend/main.py`
- `backend/sink_registry.py`
- folder `config-debezium/`

## 11. Penutup

Jika Anda baru pertama kali membuat connector, saran paling aman adalah:

1. mulai dari satu tabel dulu,
2. gunakan nama connector yang sederhana dan jelas,
3. pakai topic yang mudah dikenali,
4. verifikasi hasilnya sebelum menambah transform atau optimasi lanjutan.

Dengan alur seperti itu, proses troubleshooting biasanya jauh lebih ringan, dan Anda bisa lebih cepat memahami hubungan antara source, Kafka topic, dan sink yang dibuat.
