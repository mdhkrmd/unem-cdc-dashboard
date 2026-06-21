# Langkah Deploy di VPS atau VM

Panduan ini ditujukan untuk menjalankan `unem-cdc-dashboard` di VPS atau VM berbasis Linux dengan Docker Compose. Bahasanya saya buat ringkas dan rapi supaya tetap nyaman diikuti, terutama kalau nanti dipakai sebagai panduan operasional.

Fokus utama README ini adalah **deploy web dashboard**. Jadi, asumsi dasarnya adalah endpoint Kafka Connect yang akan dipakai dashboard sudah tersedia, baik di server yang sama maupun di server lain.

## 1. Persiapan Server

Sebelum mulai, pastikan beberapa hal berikut sudah siap:

1. VPS atau VM Linux sudah bisa diakses.
2. Docker Engine sudah terpasang.
3. Docker Compose plugin sudah terpasang.
4. Port `8085/tcp` dibuka di firewall atau security group.
5. Anda sudah mengetahui URL Kafka Connect yang akan dipakai dashboard, misalnya `http://<IP-KAFKA-CONNECT>:8083`.

Catatan singkat:

- Frontend dashboard akan dibuka dari port `8085`.
- Backend tidak dibuka langsung ke publik, karena diakses lewat frontend melalui path `/api`.

## 2. Salin Project ke Server

Jika project belum ada di server, clone terlebih dahulu:

```sh
cd /opt
git clone <url-repository> unem-cdc-dashboard
cd unem-cdc-dashboard
```

Kalau source code sudah ada di server, cukup masuk ke folder project:

```sh
cd /path/ke/unem-cdc-dashboard
```

## 3. Atur Environment

Buat file `.env` di root project agar backend tahu harus mengarah ke Kafka Connect yang mana.

Contoh isi `.env`:

```sh
KAFKA_CONNECT_URL=http://<IP-KAFKA-CONNECT>:8083
```

Penjelasan singkat:

- `KAFKA_CONNECT_URL` adalah endpoint default Kafka Connect yang dipakai saat menu `Add Connector` dijalankan dari dashboard.
- Jika nanti endpoint Kafka Connect berubah, cukup ubah nilai di `.env`, lalu jalankan ulang servicenya.

### Catatan SSL/SASL Kafka Sink

Saat membuat Sink Kafka dengan protocol `SSL` atau `SASL_SSL`, field truststore/keystore location adalah path di container Kafka Connect, bukan path browser/laptop. Contoh dev memakai `/kafka/secrets/source.truststore.jks` karena folder `secrets` di-mount ke `/kafka/secrets` pada container Connect.

Untuk client lain, siapkan JKS milik client di folder yang di-mount ke Kafka Connect, lalu isi location sesuai path container tersebut, misalnya `/kafka/client-secrets/client-a/source.truststore.jks`.

Untuk menghindari raw password di connector config, pilih `Credential Input Mode` = `ConfigProvider Reference` di form Kafka Sink dan gunakan reference seperti:

```text
${file:/kafka/secrets/source.properties:sasl.jaas.config}
${file:/kafka/secrets/source.properties:truststore.password}
${file:/kafka/secrets/target.properties:sasl.jaas.config}
${file:/kafka/secrets/target.properties:truststore.password}
```

Kafka Connect worker harus mengaktifkan FileConfigProvider (`CONFIG_PROVIDERS=file` dan `CONFIG_PROVIDERS_FILE_CLASS=org.apache.kafka.common.config.provider.FileConfigProvider` untuk image Debezium). File properties harus sudah tersedia di container Connect sebelum connector dibuat.

Jika ingin upload truststore/keystore dari UI, backend menyimpan file ke `uploads/connect-secrets` lalu Kafka Connect harus me-mount directory yang sama sebagai `/kafka/secrets/uploads`. Setelah upload sukses, UI otomatis mengisi location seperti `/kafka/secrets/uploads/source-truststore-....jks`. Manual path tetap bisa dipakai.

## 4. Build dan Jalankan Aplikasi

Setelah environment siap, jalankan:

```sh
docker compose up -d --build
```

Perintah ini akan:

1. membangun image backend,
2. membangun image frontend,
3. menjalankan kedua service dalam mode background.

## 5. Verifikasi Container

Setelah proses build selesai, cek apakah service sudah berjalan:

```sh
docker compose ps
```

Kalau ingin melihat log singkat:

```sh
docker compose logs backend --tail=50
docker compose logs frontend --tail=50
```

Kalau ada kendala saat startup, biasanya paling cepat terlihat dari log backend atau frontend.

## 6. Uji Akses Dashboard

Untuk pengecekan cepat dari terminal:

```sh
curl -I http://<IP-VPS-ATAU-VM>:8085
```

Kalau hasilnya normal, buka dari browser:

```text
http://<IP-VPS-ATAU-VM>:8085
```

Catatan:

- Frontend akan meneruskan request API ke backend melalui konfigurasi Nginx internal.
- Jadi, dalam deploy standar ini Anda tidak perlu membuka port backend `8000` ke publik.

## 7. Verifikasi Koneksi ke Kafka Connect

Walaupun dashboard sudah terbuka, tetap penting untuk memastikan backend bisa menjangkau Kafka Connect yang Anda set di `.env`.

Beberapa hal yang perlu dicek:

1. URL Kafka Connect benar.
2. Port Kafka Connect bisa diakses dari server dashboard.
3. Tidak ada firewall internal yang memblokir koneksi.

Kalau di dashboard daftar connector kosong atau gagal membuat connector baru, biasanya langkah ini yang perlu dicek lebih dulu.

## 8. Update Aplikasi

Kalau nanti ada perubahan code dan Anda ingin deploy ulang versi terbaru, langkah amannya seperti ini:

```sh
git pull
docker compose up -d --build
```

Pendekatan ini cukup praktis karena:

- container lama akan diperbarui,
- image akan dibangun ulang,
- service tetap memakai pola deploy yang sama.

## 9. Restart, Stop, dan Hapus Service

Perintah yang paling sering dipakai:

```sh
# restart service
docker compose restart

# stop service tanpa menghapus container
docker compose stop

# stop dan hapus container
docker compose down
```

Kalau Anda hanya ingin refresh setelah ubah `.env`, biasanya `docker compose up -d --build` sudah cukup.

## 10. Jika Ingin Memakai Domain atau Reverse Proxy

Kalau dashboard nanti ingin diakses lewat domain, alurnya tetap sederhana:

1. arahkan domain ke IP VPS atau VM,
2. pasang reverse proxy di depan service ini,
3. forward request ke `http://127.0.0.1:8085` atau ke port yang Anda expose.

Dengan pola ini:

- sertifikat TLS lebih mudah diatur,
- akses user jadi lebih rapi,
- port internal tidak perlu banyak dibuka ke publik.

## 11. Opsi Tambahan: Menjalankan Kafka dan Kafka Connect di VM yang Sama

Repo ini juga menyediakan file `docker-compose.connect.yml`. File ini bisa dipakai kalau Anda ingin menyalakan environment Kafka dan Kafka Connect langsung di VM yang sama.

Tetapi ada satu catatan penting:

- pada file tersebut, nilai `KAFKA_ADVERTISED_LISTENERS` masih memakai contoh IP tertentu,
- jadi sebelum dijalankan, Anda perlu menyesuaikannya dulu dengan IP atau hostname server Anda.

Setelah disesuaikan, jalankan:

```sh
docker compose -f docker-compose.connect.yml up -d --build
```

Lalu verifikasi Kafka Connect:

```sh
curl -s http://<IP-VPS-ATAU-VM>:8083/connectors
```

Kalau nanti Kafka Connect memang dijalankan di server yang sama, Anda bisa mengarahkan dashboard ke:

```sh
KAFKA_CONNECT_URL=http://<IP-VPS-ATAU-VM>:8083
```

Kemudian jalankan ulang web app:

```sh
docker compose up -d --build
```

## 12. Kendala yang Paling Sering Muncul

Beberapa masalah yang paling sering terjadi saat deploy:

1. `KAFKA_CONNECT_URL` belum diisi atau salah alamat.
2. Port `8085` belum dibuka di firewall.
3. Kafka Connect aktif, tetapi tidak bisa dijangkau dari server dashboard.
4. Perubahan `.env` sudah dibuat, tetapi service belum dijalankan ulang.
5. File `docker-compose.connect.yml` dipakai mentah-mentah tanpa mengganti IP contoh.

## 13. Ringkasan Singkat

Kalau ingin alur paling sederhana, urutannya cukup seperti ini:

1. salin project ke VPS atau VM,
2. buat file `.env` berisi `KAFKA_CONNECT_URL`,
3. jalankan `docker compose up -d --build`,
4. akses dashboard di `http://<IP-VPS-ATAU-VM>:8085`.

Dengan alur itu, dashboard sudah bisa jalan di server dengan setup yang lebih sederhana dan langsung bisa dipakai.
