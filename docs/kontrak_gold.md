# Gold Data Contract & Quantitative Specification
## Stock Portfolio Risk Analytics (SDT-3331)

Dokumen ini merupakan spesifikasi final lapisan **Gold** dan mesin analitik kuantitatif (*Risk Engine*) dari **Developer 2 (Quant & Analytics Engineer)** pada cabang `feature/quant-analytics` untuk integrasi bersama **Developer 1** (ETL PySpark), **Developer 3** (Streamlit UI), dan **Developer 4** (QA & Integration).

---

## 1. Parameter Bursa & Formula Metrik Risiko

Seluruh metrik risiko dan imbal hasil dihitung dari return harian diskrit $r_t = \frac{P_t - P_{t-1}}{P_{t-1}}$ dengan parameter standar proyek:
- **Hari Perdagangan per Tahun ($T$)**: **`242` hari bursa/tahun** (`TRADING_DAYS_PER_YEAR = 242`).
- **Suku Bunga Bebas Risiko Tahunan ($R_f$)**: **`6.0%`** (`0.06`).
- **Transaksi Valid**: Hanya transaksi berstatus **`FILLED`** pada `silver_transaksi` (`1 lot = 100 lembar saham`).

### 1.1 Metrik Harian Saham (`gold_kinerja_saham`)
1. **Moving Average 20 & 50 Hari (`ma20`, `ma50`)**: Rata-rata harga penutupan (`close`) pada jendela 20 dan 50 hari bursa terakhir per emiten.
2. **Volatilitas Bergulir 20 Hari (`volatilitas_20d`)**: Simpangan baku sampel return harian pada jendela 20 hari disetahunkan dengan $\sqrt{242}$.
3. **Drawdown Harian (`drawdown`)**: $\frac{P_t}{\max_{s \le t} P_s} - 1$.

### 1.2 Metrik Risiko Saham & Portofolio (`gold_risiko_saham`, `gold_emiten_metrics`, `gold_portfolio_summary`)
1. **Historical Value at Risk — VaR 95% Harian (`var_95_harian`)**:
   $$\text{VaR}_{95\%} = \max\left(0,\; -q_{0.05}(r) \times 100\%\right)$$
2. **Conditional VaR / Expected Shortfall 95% Harian (`cvar_95_harian`)**:
   $$\text{CVaR}_{95\%} = \max\left(\text{VaR}_{95\%},\; -\mathbb{E}\big[r_t \mid r_t \le q_{0.05}(r)\big] \times 100\%\right)$$
3. **Volatilitas Tahunan (`volatilitas_tahunan`)**:
   $$\sigma_{\text{annual}} = s_r \times \sqrt{242} \times 100\%$$
4. **Sharpe Ratio (`sharpe_ratio`)**:
   $$\text{Sharpe} = \frac{\bar{r} \times 242 - 0.06}{s_r \times \sqrt{242}}$$
5. **Beta terhadap IHSG (`beta_ihsg`)**:
   $$\beta_i = \frac{\text{Cov}_{\text{pop}}(r_i, r_m)}{\text{Var}_{\text{pop}}(r_m)}$$
6. **Maximum Drawdown (`max_drawdown`)**: Penurunan persentase maksimum dari puncak kumulatif ke lembah terendah ($|\min_t \text{drawdown}_t| \times 100\%$).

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

Seluruh tabel ditulis sebagai Parquet di `data/gold/<nama_tabel>/` oleh PySpark dan dimuat secara atomik (`os.replace`) ke **`dist/gold.duckdb`** serta disinkronkan ke PostgreSQL 17 untuk Mode Server.

### 3.1 Agregasi Multidimensi & Inti Portofolio (R2.1 – R2.2)
1. **`gold_cube_transaksi`**: OLAP Cube 3 dimensi (`bulan`, `sektor`, `profil_risiko`) dengan kolom `gid` (`0` = detail penuh, `7` = total keseluruhan yang konsisten dengan Silver) dan kolom khusus aditif (`n_order`, `n_batal`, `nilai_transaksi`, `total_fee`, `sum_return`, `n_return`). **Aplikasi wajib memfilter satu nilai `gid` sebelum menjumlahkan.**
2. **`gold_rollup_wilayah`**: Agregasi hierarkis `ROLLUP(pulau, provinsi, risk_profile)` (`NASIONAL`, `PULAU`, `PROVINSI`, `PROVINSI_PROFIL`).
3. **`gold_kinerja_saham`**: Deret harian `tanggal`, `kode`, `open`, `high`, `low`, `close`, `volume`, `return_harian`, `ma20`, `ma50`, `volatilitas_20d`, `drawdown`.
4. **`gold_risiko_saham`**: Ringkasan risiko 120 saham (`kode`, `nama`, `sektor`, `harga_terakhir`, `return_tahunan`, `volatilitas_tahunan`, `var_95_harian`, `cvar_95_harian`, `sharpe_ratio`, `beta_ihsg`, `max_drawdown`).
5. **`gold_kovarians`**: Matriks kovarians return harian $120 \times 120$ (`14.400` baris: `kode_a`, `kode_b`, `kovarians_harian`, `korelasi_pearson`) hasil *self-join* per tanggal di Spark.
6. **`gold_portfolio_summary`**: Ringkasan kekayaan dan metrik risiko per `investor_id` (termasuk `regime_adjusted_risk_score`).
7. **`gold_emiten_metrics`**: Metrik kinerja, risiko, dan volume perdagangan per `ticker`.
8. **`gold_correlation_matrix`**: Pasangan korelasi dan kovarians antar-emiten beserta metadata sektor.
9. **`gold_sector_allocation`**: Distribusi transaksi, porsi %, rata-rata return, dan volatilitas per `sector`.

### 3.2 Kebutuhan Visualisasi & Streaming (K1 – K7)
10. **`gold_investor_aktif`**: Agregasi jumlah investor aktif dan frekuensi transaksi per bulan dan segmen.
11. **`gold_ihsg_harian`**: Pergerakan harian indeks acuan IHSG (`tanggal`, `kode_indeks`, `close_ihsg`, `return_ihsg`).
12. **`gold_aktivitas_order`**: Pola distribusi order berdasarkan jam dan hari perdagangan (`heatmap`).
13. **`gold_distribusi_return`**: Statistik kuartil (`min`, `q1`, `median`, `q3`, `max`) return portofolio per profil risiko.
14. **`gold_intraday_bar`**: Agregasi OHLCV bar intraday interval `1` dan `5` menit beserta penanda `is_anomali` ($\ge 5\%$).
15. **`gold_streaming_log`**: Status kesehatan aliran *streaming* (`total_event_intraday`, `jumlah_emiten_aktif`, `jumlah_anomali`, `status_stream`).

### 3.3 Evaluasi HKI, Kualitas Data & Metadata (R2.3 – R2.4)
16. **`gold_hki_benchmark`**: Perbandingan skor **RC-PTRS** terhadap *baseline* VaR 95% klasik.
17. **`gold_data_quality`**: Audit jumlah baris, baris ditolak, duplikat, persentase validitas, dan status QA lapisan Silver & Gold.
18. **`gold_metadata`**: Tata kelola tabel Gold (`table_name`, `row_count`, `column_count`, `description`, `pipeline_engine`, **`loaded_at`**, `_computed_at`). Kolom **`loaded_at`** dipakai Developer 3 sebagai kunci versi `@st.cache_data`.

---

## 4. Kontrak Fungsi Python untuk Aplikasi (Bebas PySpark & Pandas)

Aplikasi Streamlit (Developer 3) mengimpor modul berikut langsung dari Python tanpa Spark:
- **`src.analytics.portfolio_optimizer`**:
  - `efficient_frontier(kovarians, return_rata2, tickers=None, n_points=15, rf=0.06)` $\rightarrow$ mengembalikan titik `min_variance`, `max_sharpe`, dan kurva `frontier` berbasis `scipy.optimize.minimize` (SLSQP).
  - `optimize_portfolio(tickers, expected_returns_annual, cov_matrix_annual, objective="max_sharpe", risk_profile="Moderat")` $\rightarrow$ bobot optimal dan skor RC-PTRS.
  - `simulate_custom_weights(tickers, weights, expected_returns_annual, cov_matrix_annual)` $\rightarrow$ evaluasi portofolio kustom pengguna.
- **`src.analytics.duckdb_queries`**:
  - `GoldDuckDBAdapter(duckdb_path="dist/gold.duckdb")`: koneksi `read_only=True` dengan keluaran berbasis PyArrow / tipe bawaan Python.
