# Gold Data Contract & Quantitative Specification
## Stock Portfolio Risk Analytics (SDT-3331)

Dokumen ini merupakan spesifikasi lapisan **Gold** dan mesin analitik kuantitatif (*Risk Engine*) dari **Developer 2 (Quant & Analytics Engineer)** pada cabang `feature/quant-analytics` untuk integrasi bersama **Developer 1** (ETL PySpark), **Developer 3** (Streamlit UI), dan **Developer 4** (QA & Integration).

---

## 1. Parameter Bursa, Satuan & Formula Metrik Risiko

Seluruh metrik risiko dan imbal hasil dihitung dari return harian diskrit $r_t = \frac{P_t - P_{t-1}}{P_{t-1}}$ dengan parameter standar proyek:
- **Hari Perdagangan per Tahun ($T$)**: **`242` hari bursa/tahun** (`TRADING_DAYS_PER_YEAR = 242`).
- **Suku Bunga Bebas Risiko Tahunan ($R_f$)**: **`6.0%`** (`0.06`).
- **Transaksi Valid**: Hanya transaksi berstatus **`FILLED`** pada `silver_transaksi` (`1 lot = 100 lembar saham`).

### Konvensi Satuan Kolom
- **Satuan Persen (`%`, nilai numerik sudah dikali 100, misal `2.5` = `2.5%`)**: `volatilitas_20d`, `return_1d_persen`, `return_total_persen`, `return_tahunan`, `return_rata2_tahunan`, `var_95_harian`, `cvar_95_harian`, `volatilitas_tahunan`, `return_persen`, `max_drawdown`, `porsi_transaksi_persen`, `rata_rata_return_persen`, `rata_rata_volatilitas`, `persen_profile_mismatch`, serta kuartil return pada `gold_distribusi_return` (`min_return`, `q1_return`, `median_return`, `q3_return`, `max_return`, `mean_return`).
- **Satuan Desimal (rasio murni, misal `0.01` = `1%`)**: `return_harian` dan `drawdown` pada `gold_kinerja_saham`, `return_ihsg` pada `gold_ihsg_harian`, `kovarians_harian`, `korelasi_pearson`, serta `hhi` (`[0..1]`).

### 1.1 Metrik Harian Saham (`gold_kinerja_saham`)
1. **Moving Average 20 & 50 Hari (`ma20`, `ma50`)**: Rata-rata harga penutupan (`close`) pada jendela 20 dan 50 hari bursa terakhir per emiten.
2. **Volatilitas Bergulir 20 Hari (`volatilitas_20d`)**: Simpangan baku sampel return harian pada jendela 20 hari disetahunkan dengan $\sqrt{242}$.
3. **Drawdown Harian (`drawdown`)**: $\frac{P_t}{\max_{s \le t} P_s} - 1$.

### 1.2 Metrik Risiko Saham & Portofolio (`gold_risiko_saham`, `gold_emiten_metrics`, `gold_portfolio_summary`)
1. **Historical Value at Risk — VaR 95% Harian (`var_95_harian`, %)**:
   $$\text{VaR}_{95\%} = \max\left(0,\; -q_{0.05}(r) \times 100\%\right)$$
2. **Conditional VaR / Expected Shortfall 95% Harian (`cvar_95_harian`, %)**:
   $$\text{CVaR}_{95\%} = \max\left(\text{VaR}_{95\%},\; -\mathbb{E}\big[r_t \mid r_t \le q_{0.05}(r)\big] \times 100\%\right)$$
3. **Volatilitas Tahunan (`volatilitas_tahunan`, %)**:
   $$\sigma_{\text{annual}} = s_r \times \sqrt{242} \times 100\%$$
4. **Sharpe Ratio (`sharpe_ratio`)**:
   $$\text{Sharpe} = \frac{\bar{r} \times 242 - 0.06}{s_r \times \sqrt{242}}$$
5. **Beta terhadap IHSG (`beta_ihsg`)**:
   $$\beta_i = \frac{\text{Cov}_{\text{pop}}(r_i, r_m)}{\text{Var}_{\text{pop}}(r_m)}$$
6. **Maximum Drawdown (`max_drawdown`, %)**: Penurunan persentase maksimum dari puncak kumulatif ke lembah terendah ($|\min_t \text{drawdown}_t| \times 100\%$).

---

## 2. Metode Orisinal Calon HKI: *Regime-Calibrated Portfolio Tail-Risk Score (RC-PTRS)*

Skor komposit **RC-PTRS** (`regime_adjusted_risk_score`) dirumuskan pada rentang **$[0, 100]$** untuk menangkap risiko ekor (*tail loss*), konsentrasi portofolio, dan lonjakan korelasi-volatilitas jangka pendek secara simultan:

$$\text{RC-PTRS}_i = \text{clip}\!\left(100 \times \Big[ 0.45 \cdot \widetilde{\text{CVaR}}_{95,i} + 0.30 \cdot \text{HHI}_i + 0.25 \cdot \widetilde{\text{RCM}}_i \Big],\; 0,\; 100\right)$$

- **Tail Loss Severity ($w_1 = 0.45$)**: $\widetilde{\text{CVaR}}_{95,i} = \min\!\left(1.0,\; \frac{\text{CVaR}_{95,i}}{8.0\%}\right)$.
- **Concentration Penalty ($w_2 = 0.30$)**: $\text{HHI}_i = \sum_{k=1}^{N} w_{i,k}^2$.
- **Regime & Contagion Multiplier ($w_3 = 0.25$)**: $\widetilde{\text{RCM}}_i = \min\!\left(1.0,\; \frac{(\sigma_{\text{10d},i} / \sigma_{\text{hist},i}) \cdot \bar{\rho}_i}{1.5}\right)$.

| Rentang Skor | Kategori Risiko | Interpretasi |
|---|---|---|
| `0.00 - 24.99` | Rendah / Defensif | Portofolio terdiversifikasi baik dengan *tail-risk* rendah. |
| `25.00 - 49.99` | Moderat / Terkendali | Eksposur risiko seimbang dengan fluktuasi normal pasar. |
| `50.00 - 74.99` | Tinggi / Waspada | Konsentrasi aset tinggi atau terjadi kenaikan volatilitas terkini. |
| `75.00 - 100.00` | Ekstrem / Kritis | Kerugian ekor tinggi, portofolio terkonsentrasi, dan korelasi meningkat tajam. |

---

## 3. Daftar Lengkap 18 Tabel Gold (`dist/gold.duckdb` & PostgreSQL)

Seluruh tabel ditulis sebagai Parquet di `data/gold/<nama_tabel>/` oleh PySpark dan dimuat secara atomik (`os.replace`) ke **`dist/gold.duckdb`** serta disinkronkan ke PostgreSQL 17 untuk Mode Server. Dimensi yang dirangkum pada operasi `CUBE` / `ROLLUP` bernilai **`NULL`** (bukan teks literal `"ALL"`), dan aplikasi wajib memfilter `gid` yang sesuai sebelum menjumlahkan.

### Peta Alias Penamaan Kolom Antar-Tabel
| Konsep | Nama Indonesia (Cube / Kinerja / Distribusi) | Nama Bahasa Inggris (Emiten / Sektor / Wilayah) |
|---|---|---|
| Kode Saham | `kode` (`VARCHAR`) | `ticker` (`VARCHAR`) |
| Sektor | `sektor` (`VARCHAR`) | `sector` (`VARCHAR`) |
| Profil Risiko | `profil_risiko` (`VARCHAR`) | `risk_profile` (`VARCHAR`) |

### 3.1 Agregasi Multidimensi & Inti Portofolio (R2.1 – R2.2)
1. **`gold_cube_transaksi`**: OLAP Cube 3 dimensi (`bulan: VARCHAR`, `sektor: VARCHAR`, `profil_risiko: VARCHAR`) dengan `gid: BIGINT` (`0` = detail penuh, `7` = total keseluruhan yang konsisten dengan Silver; dimensi terangkum = `NULL`) serta kolom aditif: `n_order: BIGINT`, `n_batal: BIGINT`, `nilai_transaksi: DOUBLE` (IDR), `total_fee: DOUBLE` (IDR), `sum_return: DOUBLE`, `n_return: BIGINT`, `_computed_at: TIMESTAMP`.
2. **`gold_rollup_wilayah`**: Agregasi hierarkis `ROLLUP` (`grouping_id: BIGINT`, `level_agregasi: VARCHAR`, `bulan: VARCHAR`, `pulau: VARCHAR`, `provinsi: VARCHAR`, `profil_risiko: VARCHAR`, `risk_profile: VARCHAR`, `jumlah_investor: BIGINT`, `n_order: BIGINT`, `n_batal: BIGINT`, `total_nilai_transaksi: DOUBLE`, `total_fee: DOUBLE`, `rata_rata_portofolio: DOUBLE`, `rata_rata_var_95: DOUBLE`, `rata_rata_risk_score: DOUBLE`, `_computed_at: TIMESTAMP`).
3. **`gold_kinerja_saham`**: Deret harian (`tanggal: DATE`, `kode: VARCHAR`, `company_name: VARCHAR`, `sektor: VARCHAR`, `open: DOUBLE`, `high: DOUBLE`, `low: DOUBLE`, `close: DOUBLE`, `volume: BIGINT`, `nilai: DOUBLE`, `return_harian: DOUBLE` (desimal), `ma20: DOUBLE`, `ma50: DOUBLE`, `volatilitas_20d: DOUBLE` (%), `drawdown: DOUBLE` (desimal), `is_lq45: BOOLEAN`, `is_idx30: BOOLEAN`, `is_idx80: BOOLEAN`, `_computed_at: TIMESTAMP`).
4. **`gold_risiko_saham`**: Ringkasan risiko saham (`kode: VARCHAR`, `nama: VARCHAR`, `sektor: VARCHAR`, `harga_terakhir: DOUBLE`, `return_1d_persen: DOUBLE` (%), `return_total_persen: DOUBLE` (%), `return_tahunan: DOUBLE` (%), `volatilitas_tahunan: DOUBLE` (%), `var_95_harian: DOUBLE` (%), `cvar_95_harian: DOUBLE` (%), `sharpe_ratio: DOUBLE`, `beta_ihsg: DOUBLE`, `max_drawdown: DOUBLE` (%), `total_lot_diperdagangkan: DOUBLE`, `total_nilai_transaksi: DOUBLE`, `is_lq45: BOOLEAN`, `is_idx30: BOOLEAN`, `is_idx80: BOOLEAN`, `_computed_at: TIMESTAMP`).
5. **`gold_kovarians`**: Matriks kovarians & korelasi antar-emiten (`kode_a: VARCHAR`, `kode_b: VARCHAR`, `sektor_a: VARCHAR`, `sektor_b: VARCHAR`, `kovarians_harian: DOUBLE`, `korelasi_pearson: DOUBLE`, `_computed_at: TIMESTAMP`).
6. **`gold_portfolio_summary`**: Ringkasan per `investor_id: VARCHAR` (`risk_profile: VARCHAR`, `provinsi: VARCHAR`, `pulau: VARCHAR`, `total_nilai_portofolio: DOUBLE`, `total_modal_investasi: DOUBLE`, `jumlah_emiten: BIGINT`, `unrealized_pnl: DOUBLE`, `return_persen: DOUBLE` (%), `volatilitas_tahunan: DOUBLE` (%), `sharpe_ratio: DOUBLE`, `var_95_harian: DOUBLE` (%), `max_drawdown: DOUBLE` (%), `hhi: DOUBLE`, `regime_adjusted_risk_score: DOUBLE` `[0..100]`, `cvar_95_harian: DOUBLE` (%), `_computed_at: TIMESTAMP`).
7. **`gold_emiten_metrics`**: Metrik kinerja, risiko, dan volume perdagangan berbahasa Inggris per `ticker: VARCHAR` (`company_name: VARCHAR`, `sector: VARCHAR`, `is_lq45: BOOLEAN`, `is_idx30: BOOLEAN`, `is_idx80: BOOLEAN`, `harga_terakhir: DOUBLE`, `return_1d_persen: DOUBLE` (%), `return_total_persen: DOUBLE` (%), `return_rata2_tahunan: DOUBLE` (%), `volatilitas_tahunan: DOUBLE` (%), `sharpe_ratio: DOUBLE`, `var_95_harian: DOUBLE` (%), `cvar_95_harian: DOUBLE` (%), `beta_ihsg: DOUBLE`, `max_drawdown: DOUBLE` (%), `total_lot_diperdagangkan: DOUBLE`, `total_nilai_transaksi: DOUBLE`, `_computed_at: TIMESTAMP`). Alias Indonesia (`nama`, `return_tahunan`) tersedia pada `gold_risiko_saham`.
8. **`gold_correlation_matrix`**: Pasangan korelasi dan kovarians antar-emiten beserta metadata sektor (`ticker_a: VARCHAR`, `ticker_b: VARCHAR`, `sector_a: VARCHAR`, `sector_b: VARCHAR`, `korelasi_pearson: DOUBLE`, `kovarians_harian: DOUBLE`, `_computed_at: TIMESTAMP`).
9. **`gold_sector_allocation`**: Distribusi per `sector: VARCHAR` (`jumlah_emiten: BIGINT`, `total_nilai_transaksi: DOUBLE`, `porsi_transaksi_persen: DOUBLE` (%), `rata_rata_return_persen: DOUBLE` (%), `rata_rata_volatilitas: DOUBLE` (%), `_computed_at: TIMESTAMP`).

### 3.2 Kebutuhan Visualisasi & Streaming (K1 – K7)
10. **`gold_investor_aktif`**: Agregasi investor aktif per dimensi (`gid: BIGINT`, `bulan: VARCHAR`, `profil_risiko: VARCHAR`, `provinsi: VARCHAR`, `investor_aktif: BIGINT`, `_computed_at: TIMESTAMP`). Dimensi yang dirangkum bernilai `NULL`.
11. **`gold_ihsg_harian`**: Pergerakan harian indeks acuan (`tanggal: DATE`, `bulan: VARCHAR`, `kode_indeks: VARCHAR`, `close_ihsg: DOUBLE`, `return_ihsg: DOUBLE` (desimal), `_computed_at: TIMESTAMP`). Jika input Silver belum memiliki kode `IHSG`, `SYNTH-COMP` dipetakan menjadi `IHSG` sementara indeks sektor (`SYNTH-SEC-01..11`) tetap dipertahankan.
12. **`gold_aktivitas_order`**: Tabel datar pola aktivitas order untuk heatmap (`hari_ke: INTEGER`, `nama_hari: VARCHAR`, `jam: INTEGER`, `profil_risiko: VARCHAR`, `provinsi: VARCHAR`, `n_order: BIGINT`, `n_batal: BIGINT`, `nilai_transaksi: DOUBLE`, `_computed_at: TIMESTAMP`).
13. **`gold_distribusi_return`**: Statistik sebaran return portofolio (`profil_risiko: VARCHAR`, `provinsi: VARCHAR`, `gid: BIGINT`, `jumlah_investor: BIGINT`, `min_return: DOUBLE` (%), `q1_return: DOUBLE` (%), `median_return: DOUBLE` (%), `q3_return: DOUBLE` (%), `max_return: DOUBLE` (%), `mean_return: DOUBLE` (%), `_computed_at: TIMESTAMP`).
14. **`gold_intraday_bar`**: Agregasi bar intraday (`interval_menit: INTEGER` `[1, 5]`, `bucket_waktu: TIMESTAMP`, `kode: VARCHAR`, `open: DOUBLE`, `high: DOUBLE`, `low: DOUBLE`, `close: DOUBLE`, `volume: BIGINT`, `is_anomali: BOOLEAN`, `_computed_at: TIMESTAMP`). Kosong jika `silver_harga_intraday` belum tersedia.
15. **`gold_streaming_log`**: Status kesehatan aliran *streaming* (`total_event_intraday: BIGINT`, `jumlah_emiten_aktif: BIGINT`, `jumlah_anomali: BIGINT`, `waktu_event_awal: TIMESTAMP`, `waktu_event_akhir: TIMESTAMP`, `status_stream: VARCHAR` — misal `"HEALTHY"` atau `"NO_INTRADAY_SOURCE"`, `_computed_at: TIMESTAMP`).

### 3.3 Evaluasi HKI, Kualitas Data & Metadata (R2.3 – R2.4)
16. **`gold_hki_benchmark`**: Perbandingan skor **RC-PTRS** vs *baseline* VaR 95% per `risk_profile: VARCHAR` (`jumlah_investor: BIGINT`, `baseline_rata_var_95: DOUBLE` (%), `rata_cvar_95: DOUBLE` (%), `baseline_rata_volatilitas: DOUBLE` (%), `rata_skor_rc_ptrs: DOUBLE`, `std_skor_rc_ptrs: DOUBLE`, `min_skor_rc_ptrs: DOUBLE`, `max_skor_rc_ptrs: DOUBLE`, `jumlah_risiko_tinggi_ekstrem: BIGINT`, `jumlah_profile_mismatch: BIGINT`, `persen_profile_mismatch: DOUBLE` (%), `_computed_at: TIMESTAMP`).
17. **`gold_data_quality`**: Audit kualitas data (`layer: VARCHAR`, `table_name: VARCHAR`, `total_baris: BIGINT`, `rejected_baris: BIGINT`, `duplikat_baris: BIGINT`, `persen_valid: DOUBLE` (%), `status_qa: VARCHAR`, `_computed_at: TIMESTAMP`). Saat ini `build_data_quality()` menghitung baris per direktori Parquet non-`_` sehingga `rejected_baris`/`duplikat_baris`/`persen_valid`/`status_qa` masih nilai bawaan (`0`, `0`, `100.0`, `"PASS"`) sampai rekonsiliasi `_rejected` diintegrasikan.
18. **`gold_metadata`**: Tata kelola tabel Gold (`table_name: VARCHAR`, `row_count: BIGINT`, `column_count: INTEGER`, `description: VARCHAR`, `pipeline_engine: VARCHAR`, **`loaded_at: TIMESTAMP`**, `_computed_at: TIMESTAMP`). Kolom **`loaded_at`** dipakai Developer 3 sebagai kunci versi `@st.cache_data`.

---

## 4. Kontrak Fungsi Python untuk Aplikasi (Bebas PySpark & Pandas)

Aplikasi Streamlit (Developer 3) mengimpor modul berikut langsung dari Python tanpa Spark:
- **`src.analytics.portfolio_optimizer`**:
  - `efficient_frontier(kovarians, return_rata2, tickers=None, n_points=15, rf=0.06)` $\rightarrow$ mengembalikan titik `min_variance`, `max_sharpe`, dan kurva `frontier` berbasis `scipy.optimize.minimize` (SLSQP).
  - `optimize_portfolio(tickers, expected_returns_annual, cov_matrix_annual, objective="max_sharpe", risk_profile="Moderat")` $\rightarrow$ bobot optimal dan skor RC-PTRS.
  - `simulate_custom_weights(tickers, weights, expected_returns_annual, cov_matrix_annual)` $\rightarrow$ evaluasi portofolio kustom pengguna.
- **`src.analytics.duckdb_queries`**:
  - Fungsi kueri `read_only=True` berbasis `dist/gold.duckdb` (dengan *fallback* ke `data/gold/*.parquet`) yang mengembalikan `list[dict]` atau PyArrow Table (`as_arrow=True`), seperti `get_portfolio_summary`, `get_emiten_metrics`, `get_correlation_matrix`, `get_rollup_wilayah`, `get_sector_allocation`, dan `get_top_risk_portfolios`.
