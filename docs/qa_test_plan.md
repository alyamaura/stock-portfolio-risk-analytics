
# QA Test Plan - Stock Portfolio Risk Analytics

## 1. Tujuan

Menyusun skenario pengujian untuk memastikan proses
transformasi data Bronze ke Silver berjalan sesuai
Silver Data Contract.

## 2. Ruang Lingkup

- Kelengkapan tabel Silver
- Validasi struktur dan data
- Deduplikasi
- Hubungan antar tabel
- Penanganan rejected records
- Penyimpanan Parquet
- Pelaporan data quality

## 3. Skenario Pengujian

| ID | Skenario | Hasil yang Diharapkan |
|---|---|---|
| QA-01 | Memeriksa kelengkapan tabel | Seluruh tabel sesuai kontrak tersedia |
| QA-02 | Data wajib kosong | Data ditolak dan alasannya tercatat |
| QA-03 | Harga nol atau negatif | Data ditolak |
| QA-04 | OHLC tidak valid | Data ditolak |
| QA-05 | Lot transaksi tidak valid | Data ditolak |
| QA-06 | Ticker tidak terdaftar | Data ditolak |
| QA-07 | ID transaksi duplikat | Duplikat teridentifikasi |
| QA-08 | Data tidak valid | Masuk ke rejected records |
| QA-09 | Data valid | Masuk ke Silver |
| QA-10 | Penyimpanan hasil | Data tersimpan dalam format Parquet |
| QA-11 | Laporan data quality | Jumlah input, valid, dan rejected tercatat |

## 4. Hasil Pengujian

Pengujian belum dijalankan.

| ID | Hasil Aktual | Status | Catatan |
|---|---|---|---|
| QA-01 | - | Belum diuji | - |
| QA-02 | - | Belum diuji | - |
| QA-03 | - | Belum diuji | - |
| QA-04 | - | Belum diuji | - |
| QA-05 | - | Belum diuji | - |
| QA-06 | - | Belum diuji | - |
| QA-07 | - | Belum diuji | - |
| QA-08 | - | Belum diuji | - |
| QA-09 | - | Belum diuji | - |
| QA-10 | - | Belum diuji | - |
| QA-11 | - | Belum diuji | - |

## 5. Kriteria Penyelesaian

Pengujian dinyatakan selesai setelah seluruh skenario
dijalankan, hasil aktual dicatat, dan temuan yang
memerlukan perbaikan telah ditindaklanjuti.
