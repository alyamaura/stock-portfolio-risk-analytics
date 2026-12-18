# QA Review D2 - Gold Layer

> Diperbarui: 18 Desember 2026 terhadap `origin/main` (commit `c5db2096`).

## 1. Tujuan Review

Review ini dilakukan untuk memeriksa implementasi Gold Layer pada proyek Stock Portfolio Risk Analytics. Pemeriksaan berfokus pada kesesuaian proses transformasi data, perhitungan metrik analitik, struktur output, serta kesesuaiannya dengan kebutuhan proyek Pengantar Big Data.

Sebagai bagian dari Integration & QA, pemeriksaan ini bertujuan untuk memverifikasi status temuan awal terhadap kode aktif di `origin/main`, mencatat akar masalah kegagalan runtime, dan menyusun tindak lanjut sebelum integrasi akhir.

## 2. File yang Direview

File aktif yang diperiksa:
- `src/gold/gold_transformation.py` (transformasi Gold Layer PySpark)
- `src/analytics/gold_pipeline.py` (orchestrasi dan konfigurasi pipeline Gold)
- `src/storage/gold_writer.py` (kontrak 18 tabel Gold)
- `tests/test_gold.py` (pengujian unit Gold Layer)
- `docker-compose.yml` (konfigurasi memori container)

Artefak legacy (tidak direferensikan oleh runtime maupun test):
- `src/analytics/gold_pipeline_reference.py` (masih mencantumkan asumsi 252 hari bursa dan docstring "5 tabel Gold")

## 3. Fitur yang Sudah Ditemukan

Berdasarkan pemeriksaan kode aktif di `origin/main`:

1. Perhitungan daily return untuk saham dan IHSG.
2. Perhitungan volatilitas tahunan (`TRADING_DAYS_PER_YEAR = 242`).
3. Perhitungan Sharpe Ratio.
4. Perhitungan beta terhadap IHSG.
5. Perhitungan Historical VaR dan CVaR.
6. Perhitungan korelasi dan kovarians antar saham.
7. Perhitungan nilai portofolio, bobot investasi, dan modal investasi (net cost).
8. Perhitungan portfolio return dan maximum drawdown (portofolio maupun per saham).
9. Perhitungan Moving Average MA20 dan MA50.
10. Pembuatan ringkasan alokasi sektor.
11. Pembuatan rollup wilayah menggunakan `.rollup()` / `.cube()` dan `grouping_id`.
12. Implementasi Efficient Frontier menggunakan SciPy.
13. Penyimpanan hasil Gold dalam format Parquet sesuai kontrak 18 tabel di `src/storage/gold_writer.py`.
14. Pembuatan laporan jumlah baris pada setiap tabel Gold.

## 4. Temuan QA

### 4.1 Tindak Lanjut 7 Temuan Awal

| No. | Temuan | Bukti Kode (`origin/main`) | Status |
|---|---|---|---|
| 1 | Kode menggunakan 252 hari perdagangan untuk annualisasi, sedangkan ketentuan proyek menyebutkan 242 hari. | Kode aktif sudah konsisten memakai `TRADING_DAYS_PER_YEAR = 242` (`src/gold/gold_transformation.py:37`, `src/analytics/gold_pipeline.py:48`). Nilai `252` hanya tersisa di `src/analytics/gold_pipeline_reference.py:28` (artefak legacy, tidak dipakai). | Selesai (terkonfirmasi) |
| 2 | Perhitungan Moving Average MA20 dan MA50 belum ditemukan. | Sudah terimplementasi di kode aktif pada `origin/main`. | Selesai (terkonfirmasi) |
| 3 | Maximum drawdown belum ditemukan untuk masing-masing saham. | Sudah terimplementasi untuk masing-masing saham maupun portofolio (`src/gold/gold_transformation.py:267`). | Selesai (terkonfirmasi) |
| 4 | Rollup wilayah hanya memakai `groupBy` dan `union`, belum memakai `cube` dan `grouping_id`. | Implementasi `.rollup()` / `.cube()` dan `grouping_id` sudah tersedia di `origin/main`. | Selesai (terkonfirmasi) |
| 5 | Implementasi Efficient Frontier menggunakan SciPy belum ditemukan. | Sudah terimplementasi di `origin/main`. | Selesai (terkonfirmasi) |
| 6 | Perhitungan portfolio return menggunakan `inner join` antara bobot dan daily return saham. | Pada `src/gold/gold_transformation.py:581`, `inner join` menyebabkan: (a) bobot tidak direnormalisasi saat ada ticker absen/null (dianggap return `0.0`), (b) baris tanggal hilang bila semua saham absen sehingga mengecilkan penyebut rata-rata/volatilitas/VaR, dan (c) `_log_growth` menjadi `NULL` jika return <= `-1.0`. Perlu juga dipastikan tidak ada `id_investor` orphan pada `inner join` rollup (`:843`). | Terbuka (perlu perbaikan & unit test) |
| 7 | Metode perhitungan modal investasi berdasarkan transaksi `BUY` dan `SELL` perlu dikonfirmasi. | `src/gold/gold_transformation.py:479-500` memakai metode **net cost** per `(id_investor, kode)`: `_buy_cost = sum(lot * LOT_SIZE * harga + fee)`, `_sell_proceeds = sum(lot * LOT_SIZE * harga - fee)`, `net_lot = greatest(0.0, _buy_lot - _sell_lot)`, `modal = greatest(0.0, _buy_cost - _sell_proceeds)`, lalu difilter `net_lot > 0`. Posisi yang sudah ditutup tidak ikut, dan bila hasil jual melampaui biaya beli maka `modal` dipatok ke `0.0`. | Perlu kesepakatan tim (rumus sudah jelas) |

### 4.2 Temuan Tambahan (Runtime & Sinkronisasi Repo)

| No. | Temuan | Bukti / Dampak | Status |
|---|---|---|---|
| A1 | Kegagalan pada `gold_error.log` (commit `16c50c8f`). | Akar error adalah `java.lang.OutOfMemoryError: Java heap space` saat `docker compose run --rm gold` menulis Parquet (`FileFormatWriter`, stage 63.0). `Py4JNetworkError` di bawahnya hanya efek lanjutan karena JVM driver mati. | Terbuka (menunggu patch memori) |
| A2 | Konflik headroom memori Docker vs Spark. | `docker-compose.yml` (`:16, :32, :54`) menetapkan `mem_limit: 3g`, sama persis dengan `spark.driver.memory` dan `spark.executor.memory` (`3g`) di `src/gold/gold_transformation.py:996-997` dan `src/analytics/gold_pipeline.py:748-749` sehingga tidak ada ruang non-heap. Rekomendasi: turunkan heap ke `2g` atau naikkan `mem_limit` ke `4g-5g`. | Terbuka |
| A3 | Artefak legacy `src/analytics/gold_pipeline_reference.py`. | Tidak direferensikan di runtime maupun test, tetapi memuat konstanta `252` dan asumsi "5 tabel Gold" yang memicu kebingungan saat review awal. Kontrak resmi tetap 18 tabel di `src/storage/gold_writer.py`. | Perlu penandaan / penghapusan |
| A4 | Bukti log pengujian di `origin/main` belum lengkap. | `qa_dev2_optimizer_test.log` di `origin/main` hanya merekam `3 passed, 12 deselected`. Pengujian penuh lokal di branch `feature/quant-analytics` sudah mencapai `15 passed` (`tests/test_gold.py`). | Perlu sinkronisasi bukti test |

## 5. Hal yang Perlu Dikonfirmasi kepada D2

1. Apakah metode **net cost** pada `tx_position` (`modal = greatest(0.0, _buy_cost - _sell_proceeds)` dengan filter `net_lot > 0`) dipertahankan, atau perlu disesuaikan ke average cost/FIFO?
2. Untuk Temuan #6 (`gold_transformation.py:581`), apakah penanganan ticker absen/null akan memakai renormalisasi bobot / `left join` dan perlindungan `_log_growth` saat return <= `-1.0`?
3. Apakah `src/gold/gold_transformation.py:843` sudah dijamin tidak memiliki `id_investor` orphan pada `inner join` rollup?
4. Untuk headroom memori Docker vs Spark, apakah tim memilih menurunkan `spark.driver.memory` / `spark.executor.memory` ke `2g` atau menaikkan `mem_limit` di `docker-compose.yml` ke `4g-5g`?
5. Apakah `src/analytics/gold_pipeline_reference.py` akan dihapus atau diberi penanda arsip agar tidak dipakai lagi sebagai acuan?

## 6. Rencana Pengujian

Pengujian pada Gold Layer dan integrasi:

| No. | Pengujian | Tujuan | Status |
|---|---|---|---|
| 1 | Pengujian unit Gold Layer (`tests/test_gold.py`) | Memverifikasi metrik analitik utama (return, volatilitas, Sharpe, VaR/CVaR, beta, korelasi/kovarians, drawdown, optimizer). | 15/15 lulus lokal (`feature/quant-analytics`); di `origin/main` log baru merekam `3 passed, 12 deselected` |
| 2 | Pengujian edge case portfolio return (Temuan #6) | Memastikan hasil return, rata-rata, volatilitas, VaR, dan `_log_growth` aman saat data saham tidak lengkap atau return <= `-1.0`. | Belum diuji |
| 3 | Pengujian `inner join` rollup (`:843`) | Memastikan tidak ada `id_investor` orphan yang hilang dari hasil rollup. | Belum diuji |
| 4 | Pengujian ulang `docker compose run --rm gold` | Memastikan tidak terjadi `OutOfMemoryError: Java heap space` setelah penyesuaian headroom memori. | Belum diuji |
| 5 | Pengujian output Gold | Memastikan seluruh 18 tabel sesuai kontrak `src/storage/gold_writer.py` berhasil tersimpan dalam format Parquet. | Menunggu uji ulang Docker |

## 7. Status Review

- Pemeriksaan struktur kode Gold aktif di `origin/main`: Selesai.
- Verifikasi 7 temuan awal: 5 selesai/terkonfirmasi (#1-#5), 1 menunggu kesepakatan metode (#7), 1 terbuka untuk perbaikan & unit test (#6).
- Identifikasi akar masalah `gold_error.log` dan konflik headroom memori Docker vs Spark: Selesai (menunggu patch).
- Pengujian unit lokal `tests/test_gold.py`: 15/15 lulus di `feature/quant-analytics`.
- Sinkronisasi bukti log test penuh di `origin/main`: Belum.
- Perbaikan edge case Temuan #6 dan patch memori Docker: Menunggu koordinasi merge dengan Zain Iqbal Saputra.

## 8. Kesimpulan Sementara

Berdasarkan verifikasi ulang terhadap `origin/main` (`c5db2096`), mayoritas temuan awal (annualisasi `242` hari bursa, MA20/MA50, `max_drawdown` per saham, `.rollup()`/`.cube()` dengan `grouping_id`, dan Efficient Frontier SciPy) sebenarnya sudah terimplementasi pada kode aktif. Kekeliruan asumsi `252` hari bursa berasal dari artefak legacy `src/analytics/gold_pipeline_reference.py` yang tidak lagi direferensikan.

Fokus sebelum integrasi akhir tinggal tiga hal: (1) menyelesaikan konflik headroom memori Docker vs Spark agar `docker compose run --rm gold` tidak lagi gagal karena `Java heap space`, (2) menangani dan menguji edge case `inner join` serta `_log_growth` pada Temuan #6 plus konfirmasi kesepakatan metode net cost pada Temuan #7, dan (3) menyinkronkan bukti log penuh `tests/test_gold.py` (15/15) ke `main`.
