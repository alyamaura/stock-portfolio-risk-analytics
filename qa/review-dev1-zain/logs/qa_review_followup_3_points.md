# QA Review Follow-up – Dev1 Zain

## 1. Tujuan Pemeriksaan
Pemeriksaan ini dilakukan sebagai tindak lanjut dari review QA sebelumnya pada pekerjaan Dev1 Zain. Pada pemeriksaan kali ini, ada tiga bagian yang ingin dicek lebih lanjut, yaitu validasi volume intraday, data Market Calendar, dan proses ingestion Bronze untuk tabel tambahan. Tujuannya untuk memastikan apakah implementasi yang ada sudah sesuai dan mengetahui bagian mana yang masih perlu diperbaiki atau disesuaikan.

## 2. Intraday Volume 0
Dari hasil pemeriksaan pada generator intraday, ditemukan bahwa volume 0 memang sengaja dimasukkan sebagai data kotor (dirty data). Hal ini terlihat pada bagian generator yang mengatur sebagian data volume menjadi 0.

Namun, pada proses validasi Silver, volume 0 masih bisa lolos karena aturan yang digunakan hanya menolak volume yang bernilai null atau kurang dari 0. Artinya, nilai 0 belum dianggap sebagai data yang tidak valid oleh validator.

Selain itu, pada dokumen kontrak Silver juga belum dijelaskan secara khusus bahwa volume intraday harus lebih dari 0.

Hasil pemeriksaan: Masih terdapat ketidaksesuaian antara generator, validator Silver, dan kontrak Silver. Aturan mengenai volume 0 perlu diperjelas agar proses validasi dan pengujian memiliki ketentuan yang sama.

## 3. Market Calendar 2023–2027

## 3. Market Calendar 2023–2027

Dari hasil pemeriksaan, file `market_calendar_idx_2023_2027.csv` ditemukan di folder `config/market_calendar/`. File ini berisi data kalender perdagangan dari tahun 2023 sampai 2027.

Ada beberapa hal yang ditemukan selama pemeriksaan:

1. File CSV menggunakan format UTF-8 dengan BOM. Hal ini perlu diperhatikan karena beberapa pembaca CSV mungkin tidak membaca nama kolom pertama dengan benar jika BOM tidak ditangani.
2. Dari hasil pengelompokan data, jumlah baris setiap tahun sudah sesuai dengan jumlah hari kalender, yaitu 365 hari untuk 2023, 366 hari untuk 2024, serta 365 hari untuk 2025, 2026, dan 2027.
3. Pada kolom `source`, seluruh data tahun 2023–2027 masih memiliki keterangan bahwa hasil transkripsi dari kalender BEI perlu diverifikasi.
4. Ditemukan bahwa tanggal 25 dan 26 Maret 2027 sama-sama memiliki keterangan `Wafat Yesus Kristus`. Keterangan untuk tanggal tersebut perlu diperiksa kembali agar sesuai dengan kalender resmi.

**Hasil pemeriksaan:** Struktur jumlah data per tahun sudah sesuai, tetapi kebenaran seluruh tanggal libur dan keterangan kalender belum dapat dipastikan. File juga perlu diperiksa terkait BOM dan kesesuaian sumber kalender resminya.

## 4. Ingestion harga_intraday dan dividen

## 4. Ingestion harga_intraday dan dividen

Pada pemeriksaan berikutnya, aku mengecek file `ingest_new_bronze.py` yang berada di folder `src/data_platform/ingestion/`. Script ini dibuat untuk menambahkan dua dataset baru ke dalam Bronze, yaitu `harga_intraday` dan `dividen`, tanpa mengubah tabel Bronze yang sudah ada.

Dari hasil pemeriksaan, ditemukan beberapa perbedaan dengan proses ingestion utama:

1. Script ingestion utama menggunakan konfigurasi `SPARK_CONFIG` dari `config.py`, sedangkan `ingest_new_bronze.py` belum menggunakan konfigurasi tersebut.
2. Ingestion utama memiliki pengaturan tambahan seperti FileOutputCommitter, sedangkan pengaturan tersebut belum terlihat pada script ingestion baru.
3. Ingestion utama menghasilkan file `ingestion_report.json` yang berisi laporan proses ingestion. Sementara itu, script baru hanya menghasilkan file log `.log`.
4. Berdasarkan `TABLE_CONFIG`, ingestion utama saat ini hanya memproses lima tabel, yaitu emiten, investor, indeks_harian, harga_harian, dan transaksi. Jadi, laporan JSON dari proses tersebut belum mencakup `harga_intraday` dan `dividen`.
5. Script baru menggunakan mode `overwrite` pada direktori tabel yang sedang diproses. Karena itu, jika proses dijalankan kembali dan direktori tabel sudah berisi data, isi direktori tersebut dapat tergantikan.

**Hasil pemeriksaan:** Script ingestion tambahan sudah dibuat secara terpisah dan hanya menangani dua tabel baru. Namun, masih ada perbedaan konfigurasi Spark dan mekanisme pelaporan dengan ingestion utama. Perlu dipastikan apakah kedua tabel baru harus dimasukkan ke laporan JSON utama dan apakah perilaku penulisan ulang datanya sudah sesuai kebutuhan.

## 5. Kesimpulan QA

## 5. Kesimpulan QA

Berdasarkan tiga pemeriksaan yang sudah dilakukan, masih ditemukan beberapa hal yang perlu diperhatikan pada implementasi Dev1 Zain.

Pada validasi intraday, terdapat ketidaksesuaian antara data kotor yang dibuat oleh generator dan aturan validasi pada Silver. Pada Market Calendar, format file dan kebenaran beberapa informasi tanggal masih perlu diverifikasi. Sementara itu, pada proses ingestion, konfigurasi Spark dan mekanisme pelaporan antara script utama dan script tambahan belum sepenuhnya konsisten.

Secara keseluruhan, ketiga bagian tersebut masih memerlukan pemeriksaan dan penyelarasan lebih lanjut sebelum dapat dinyatakan sesuai. Pemeriksaan ini belum disertai perubahan pada kode utama.

## 6. Rekomendasi Tindak Lanjut

## 6. Rekomendasi Tindak Lanjut

Berdasarkan hasil pemeriksaan, beberapa tindak lanjut yang disarankan adalah:

1. Memperjelas aturan validasi volume intraday, terutama untuk nilai 0, agar generator, validator Silver, kontrak, dan test memiliki aturan yang sama.
2. Memverifikasi kembali data Market Calendar tahun 2023–2027 menggunakan sumber kalender resmi BEI, memperbaiki keterangan tanggal yang belum sesuai, dan memastikan format CSV dapat dibaca dengan benar.
3. Meninjau kembali konfigurasi Spark pada `ingest_new_bronze.py` agar sesuai dengan konfigurasi utama.
4. Memastikan apakah laporan `ingestion_report.json` perlu mencakup tabel `harga_intraday` dan `dividen`.
5. Memastikan penggunaan mode `overwrite` aman ketika proses ingestion dijalankan kembali.

