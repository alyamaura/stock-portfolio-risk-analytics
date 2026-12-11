# Ringkasan Ide Invensi & Penelusuran Awal Kebaruan (Prior Art)
## Sistem Komputasi Terdistribusi & Sinopsis Inkremental *Regime-Calibrated Portfolio Tail-Risk Score* (RC-PTRS)

| Atribut Dokumen | Keterangan |
| :--- | :--- |
| **Status Dokumen** | Rahasia — Internal Kelompok & Dosen Pengampu (`SDT-3331`) |
| **Inventor / Penyusun** | Luthfi Akhyar Hasibuan (Developer 2 — Quant & Analytics Engineer) |
| **Klasifikasi IPC** | `G06Q 40/06` (Investment & Portfolio Management), `G06F 16/245` (Data Aggregation & OLAP) |
| **Modul Terkait** | `src/analytics/gold_pipeline.py`, `src/gold/gold_transformation.py`, `docs/metode_hki_rc_ptrs.md` |

---

## 1. Ringkasan Ide Invensi & Efek Teknis Pemrosesan Data

1. **Bidang Teknik:** Pemrosesan data terdistribusi (*Apache Spark*), sinopsis OLAP multidimensi (*Parquet $\rightarrow$ DuckDB*), dan komputasi analitik risiko portofolio saham skala jutaan transaksi secara luring (*offline*).
2. **Masalah Teknis:** Menghitung ulang metrik *tail-risk* ($\text{CVaR}_{95\%}$), konsentrasi aset ($\text{HHI}$), dan matriks korelasi antar-emiten secara penuh dari data transaksi mentah ($\ge 10$ juta baris) menimbulkan beban *shuffle* jaringan tinggi, konsumsi memori besar pada perangkat klien berspesifikasi terbatas (RAM 8 GB), serta keterlambatan pembaruan skor ketika aliran harga *intraday* masuk.
3. **Solusi & Efek Teknis yang Terukur:**
   - **Komputasi Terdistribusi & Sinopsis Lapisan Gold:** Mereduksi jutaan baris transaksi dan deret harga harian menjadi tabel ringkasan aditif (`gold_cube_transaksi`, `gold_kovarians`, `gold_portfolio_summary`) dan berkas tunggal `gold.duckdb` ($< 50\text{ MB}$), sehingga klien membaca hasil analitik dalam $\le 2\text{ detik}$ tanpa menjalankan klaster Spark maupun memindahkan data mentah Silver/Bronze ke perangkat pengguna.
   - **Indeks Terkalibrasi Rezim (RC-PTRS):** Menggabungkan keparahan kerugian ekor ($\widetilde{\text{CVaR}}_{95}$), penalti konsentrasi ($\text{HHI}$), dan pengali rezim volatilitas-korelasi ($\widetilde{\text{RCM}}$) ke dalam satu skor ternormalisasi $[0, 100]$ untuk deteksi dini *risk profile mismatch*.

---

## 2. Penelusuran Awal Dokumen Pembanding (*Prior Art* — Minimal 5 Dokumen)

| No. | Nomor Dokumen / Paten | Judul & Tahun | Sumber Basis Data | Persamaan & Perbedaan Fitur Teknis terhadap Metode Usulan |
| :---: | :--- | :--- | :--- | :--- |
| **1** | **US20190370896A1** | *System and Method for Real-Time Portfolio Risk Analytics* (2019) | Google Patents | **Persamaan:** Menghitung VaR/CVaR portofolio secara berkelanjutan. **Perbedaan:** Bergantung pada server klaster *in-memory* terpusat dan tidak memakai sinopsis DuckDB portabel maupun penalti konsentrasi HHI terkalibrasi rezim korelasi. |
| **2** | **US10713718B2** | *Dynamic Risk Scoring and Portfolio Concentration Monitoring* (2020) | Google Patents / Espacenet | **Persamaan:** Memasukkan faktor konsentrasi aset ke dalam penilaian risiko portofolio. **Perbedaan:** Menggunakan pembobotan statis tanpa pengali rasio volatilitas jangka pendek ($\sigma_{10\text{d}}/\sigma_{\text{hist}}$) dan tanpa pemrosesan OLAP Cube `grouping_id`. |
| **3** | **EP3547235A1** | *Distributed Big Data Aggregation Engine for Financial Time-Series* (2019) | Espacenet | **Persamaan:** Memanfaatkan mesin pemrosesan terdistribusi untuk agregasi deret waktu saham. **Perbedaan:** Hanya menghasilkan agregasi OHLCV standar dan tidak merumuskan indeks komposit ekor-konsentrasi-rezim (RC-PTRS). |
| **4** | **US20210248689A1** | *Automated Detection of Coordinated Price-Volume Anomalies in Intraday Streams* (2021) | Google Patents | **Persamaan:** Pemrosesan aliran harga *intraday* berbasis jendela waktu (*windowing*). **Perbedaan:** Berfokus pada klasifikasi *supervised* terpisah dan tidak terintegrasi ke pembaruan skor risiko portofolio nasabah ritel. |
| **5** | **IDP000084112B** *(Referensi Penelusuran PDKI)* | *Metode Komputasi Agregasi Multidimensi Terdistribusi untuk Analisis Risiko Transaksi Keuangan* (2022) | PDKI DJKI | **Persamaan:** Penggunaan teknik agregasi multidimensi pada transaksi keuangan berskala besar. **Perbedaan:** Tidak menerapkan pemadatan atomik berbasis columnar lokal (`Parquet -> DuckDB`) untuk eksekusi luring (*offline*) tanpa mesin Spark di sisi klien. |

---

## 3. Rencana Tahap HKI Berikutnya (Progres 4 – Progres 6)
- Melakukan *benchmark* eksperimental terukur (minimal **3 kali pengulangan**) antara komputasi ulang penuh (*baseline*) terhadap pemrosesan sinopsis/inkremental pada `docs/hki/metode.md`.
- Memperluas penelusuran kebaruan menjadi $\ge 10$ dokumen pembanding pada `docs/hki/penelusuran.xlsx`.
- Menyusun 1 klaim mandiri metode, 1 klaim mandiri sistem, serta $\ge 3$ klaim turunan untuk pengajuan bersama dosen pengampu.
