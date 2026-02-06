

# CDC (Change Data Capture) Website

Website modern dan minimalis untuk mengelola Change Data Capture connectors, menghubungkan source & sink database, serta mengeksekusi query.

---

## 1. Layout & Navigasi
- Header dengan judul "CDC Website" dan toggle Dark/Light mode
- Desain single-page, scroll vertikal dengan section-section yang jelas
- Warna minimalis, typography bersih, spacing yang nyaman
- Responsive layout

---

## 2. List All Connector (Section Pertama)
- Tabel menampilkan daftar connector yang tersedia (mock data berdasarkan contoh: postgres-sink-connector-v1, mysql-source-connector, dll)
- Kolom: Nama Connector, Tipe, Status, dan Actions
- Tombol **Edit** dan **Delete** di setiap baris
- Tombol **Add Connector** di atas tabel
- Data menggunakan mock/dummy untuk saat ini

---

## 3. Connect Database (Section Kedua — Layout 2 Kolom)
Dibagi menjadi 2 sisi kiri-kanan:

### Kiri: Connect Source Database
- Dropdown **Type**: PostgreSQL, MySQL, SQL Server
- Input fields: Host, Port, Database, Username, Password
- Tombol **Connect**

### Kanan: Connect Sink Database  
- Dropdown **Type**: PostgreSQL, MySQL, SQL Server
- Input fields: Host, Port, Database, Username, Password
- Tombol **Connect**

---

## 4. Configuration (Section Ketiga — Layout 2 Kolom)
Setiap sisi memiliki input fields terpisah:

### Source Configuration (Kiri)
Input fields untuk setiap property: name, connector.class, database.hostname, database.port, database.user, database.password, database.dbname, slot.name, plugin.name, publication.name, topic.prefix, schema.include.list, table.include.list, transforms, snapshot.mode, snapshot.include.collection.list, snapshot.fetch.size, dll.

### Sink Configuration (Kanan)
Input fields untuk: name, connector.class, tasks.max, topics, connection.url, connection.username, connection.password, insert.mode, delete.enabled, primary.key.mode, primary.key.fields, schema.evolution, table.name.format, batch.size, dll.

Default values sesuai contoh di gambar referensi.

---

## 5. Show Table Data (Section Keempat — Layout 2 Kolom)
- **Kiri**: Tombol "Show The Source Table Data" → menampilkan tabel data source (mock data)
- **Kanan**: Tombol "Show The Sink Table Data" → menampilkan tabel data sink (mock data)
- Tabel dengan fitur **pagination**, **sorting**, dan **search**

---

## 6. Query Executor (Section Terakhir — Layout 2 Kolom)
- **Kiri**: Text area untuk menulis SQL query source + tombol **Execute**
- **Kanan**: Text area untuk menulis SQL query sink + tombol **Execute**
- Hasil eksekusi ditampilkan di bawah text area (mock response untuk saat ini)

---

## Catatan Teknis
- Semua data menggunakan mock/dummy data terlebih dahulu
- Dark/Light mode toggle menggunakan next-themes
- UI components menggunakan shadcn/ui yang sudah terinstall
- Desain modern, minimalis, dan clean

