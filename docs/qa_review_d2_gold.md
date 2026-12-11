
# QA Review D2 - Gold Layer

## 1. Tujuan Review

Review ini dilakukan untuk memeriksa implementasi Gold Layer pada proyek Stock Portfolio Risk Analytics. Pemeriksaan berfokus pada kesesuaian proses transformasi data, perhitungan metrik analitik, struktur output, serta kesesuaiannya dengan kebutuhan proyek Pengantar Big Data.

Sebagai bagian dari Integration & QA, pemeriksaan ini bertujuan untuk mengidentifikasi fitur yang sudah tersedia, menemukan bagian yang perlu dikonfirmasi, dan menyusun rencana pengujian sebelum proses integrasi.

## 2. File yang Direview

File yang diperiksa:
- File Gold Transformation (PySpark).
- Proses pembacaan data dari Silver Layer.
- Proses perhitungan metrik analitik.
- Proses penyimpanan hasil ke Gold Layer.

## 3. Fitur yang Sudah Ditemukan

Berdasarkan pemeriksaan kode, beberapa fitur yang sudah ditemukan adalah:

1. Perhitungan daily return untuk saham dan IHSG.
2. Perhitungan volatilitas tahunan.
3. Perhitungan Sharpe Ratio.
4. Perhitungan beta terhadap IHSG.
5. Perhitungan Historical VaR dan CVaR.
6. Perhitungan korelasi dan kovarians antar saham.
7. Perhitungan nilai portofolio dan bobot investasi.
8. Perhitungan portfolio return dan maximum drawdown.
9. Pembuatan ringkasan alokasi sektor.
10. Pembuatan rollup berdasarkan wilayah.
11. Penyimpanan hasil Gold dalam format Parquet.
12. Pembuatan laporan jumlah baris pada setiap tabel Gold.

## 4. Temuan QA

Berdasarkan pemeriksaan awal, terdapat beberapa hal yang perlu dikonfirmasi lebih lanjut:

| No. | Temuan | Status |
|---|---|---|
| 1 | Kode menggunakan 252 hari perdagangan untuk annualisasi volatilitas, sedangkan ketentuan proyek menyebutkan 242 hari. | Perlu konfirmasi |
| 2 | Perhitungan Moving Average MA20 dan MA50 belum ditemukan pada file yang diperiksa. | Perlu konfirmasi |
| 3 | Maximum drawdown ditemukan pada perhitungan portofolio, tetapi belum ditemukan untuk masing-masing saham. | Perlu konfirmasi |
| 4 | Rollup wilayah dibuat menggunakan beberapa proses groupBy dan union. Penggunaan cube dan grouping_id belum ditemukan. | Perlu konfirmasi |
| 5 | Implementasi Efficient Frontier menggunakan SciPy belum ditemukan pada file yang diperiksa. | Perlu konfirmasi |
| 6 | Perhitungan portfolio return menggunakan inner join antara bobot portofolio dan daily return saham. Perlu diperiksa penanganan saham yang tidak memiliki data return pada tanggal tertentu. | Perlu pengujian |
| 7 | Perhitungan modal investasi berdasarkan transaksi BUY dan SELL perlu dikonfirmasi kembali agar sesuai dengan metode perhitungan portofolio yang disepakati. | Perlu konfirmasi |

Catatan:
Temuan di atas hanya berdasarkan file yang diperiksa. Fitur yang belum ditemukan belum tentu tidak tersedia dalam keseluruhan proyek karena mungkin diimplementasikan pada modul lain.

## 5. Hal yang Perlu Dikonfirmasi kepada D2

Beberapa pertanyaan yang perlu dikonfirmasi kepada Developer 2:

1. Apakah MA20 dan MA50 sudah diimplementasikan pada file lain?
2. Apakah Efficient Frontier menggunakan SciPy sudah tersedia?
3. Apakah penggunaan 252 hari perdagangan memang disengaja atau perlu disesuaikan dengan ketentuan proyek?
4. Apakah maximum drawdown saham akan dihitung secara individual?
5. Apakah penggunaan groupBy dan union sudah sesuai dengan kebutuhan rollup atau akan menggunakan cube dan grouping_id?
6. Bagaimana penanganan saham yang tidak memiliki data return pada tanggal tertentu?
7. Apakah metode perhitungan modal investasi dan posisi saham sudah sesuai dengan ketentuan analitik portofolio?

## 6. Rencana Pengujian

Pengujian yang perlu dilakukan setelah proses integrasi:

| No. | Pengujian | Tujuan | Status |
|---|---|---|---|
| 1 | Pengujian daily return | Memastikan hasil return sesuai dengan data harga saham. | Belum diuji |
| 2 | Pengujian volatilitas dan Sharpe Ratio | Memastikan perhitungan metrik risiko sesuai rumus dan parameter proyek. | Belum diuji |
| 3 | Pengujian VaR dan CVaR | Memastikan hasil pengukuran risiko portofolio dapat dihitung. | Belum diuji |
| 4 | Pengujian beta IHSG | Memastikan hubungan return saham dengan benchmark dapat dihitung. | Belum diuji |
| 5 | Pengujian korelasi dan kovarians | Memastikan pasangan saham menghasilkan nilai korelasi dan kovarians yang sesuai. | Belum diuji |
| 6 | Pengujian portfolio return | Memeriksa hasil return ketika terdapat data saham yang tidak lengkap. | Belum diuji |
| 7 | Pengujian maximum drawdown | Memastikan penurunan nilai portofolio dihitung dengan benar. | Belum diuji |
| 8 | Pengujian output Gold | Memastikan seluruh tabel Gold berhasil disimpan dalam format Parquet. | Belum diuji |

## 7. Status Review

Status pemeriksaan awal:

- Pemeriksaan struktur kode Gold: Sudah dilakukan.
- Identifikasi fitur analitik: Sudah dilakukan.
- Identifikasi temuan QA: Sudah dilakukan.
- Konfirmasi kepada D2: Menunggu konfirmasi.
- Pengujian fungsi Gold: Belum dilakukan.
- Pengujian integrasi Silver ke Gold: Belum dilakukan.
- Pengujian hasil akhir: Menunggu proses integrasi.

## 8. Kesimpulan Sementara

Berdasarkan pemeriksaan awal, Gold Layer telah memiliki beberapa proses analitik utama, seperti perhitungan return saham, volatilitas, Sharpe Ratio, beta IHSG, VaR, CVaR, korelasi, serta analisis portofolio.

Namun, masih terdapat beberapa bagian yang perlu dikonfirmasi kepada Developer 2, terutama terkait Moving Average, Efficient Frontier, parameter annualisasi, dan metode perhitungan rollup wilayah.

Pengujian lebih lanjut diperlukan untuk memastikan seluruh hasil transformasi sesuai dengan ketentuan proyek dan dapat digunakan oleh Application Layer.