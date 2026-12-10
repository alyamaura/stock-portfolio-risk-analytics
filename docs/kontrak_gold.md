# Gold Data Contract & Quantitative Specification
## Stock Portfolio Risk Analytics

Dokumen ini merupakan spesifikasi final lapisan **Gold** dan mesin analitik kuantitatif (*Risk Engine*) untuk integrasi antara Developer 1 (ETL PySpark), Developer 2 (Quant & Analytics), Developer 3 (Streamlit UI), dan Developer 4 (QA & Testing).

---

## 1. Formula & Metode Perhitungan Metrik Risiko

Seluruh metrik dihitung menggunakan basis return harian diskrit $r_t = \frac{P_t - P_{t-1}}{P_{t-1}}$, dengan asumsi **252 hari perdagangan per tahun** ($T = 252$) dan suku bunga bebas risiko tahunan **$R_f = 6.0\%$** (`0.06`).

1. **Historical Value at Risk — VaR 95% Harian (`var_95_harian`)**
   * Menggunakan metode *Historical Simulation* pada persentil ke-5 ($q_{0.05}$) dari distribusi return harian $r_t$, disajikan dalam persentase kerugian positif:
     $$\text{VaR}_{95\%} = \max\left(0,\; -q_{0.05}(r) \times 100\%\right)$$
2. **Conditional VaR / Expected Shortfall 95% Harian (`cvar_95_harian`)**
   * Rata-rata kerugian pada skenario ekstrem yang melampaui ambang $\text{VaR}_{95\%}$:
     $$\text{CVaR}_{95\%} = \max\left(\text{VaR}_{95\%},\; -\mathbb{E}\big[r_t \mid r_t \le q_{0.05}(r)\big] \times 100\%\right)$$
3. **Volatilitas Tahunan (`volatilitas_tahunan`)**
   * Simpangan baku sampel return harian ($s_r$, `ddof=1`) yang disetahunkan:
     $$\sigma_{\text{annual}} = s_r \times \sqrt{252} \times 100\%$$
4. **Sharpe Ratio (`sharpe_ratio`)**
   * Rasio imbal hasil berlebih tahunan terhadap volatilitas tahunan:
     $$\text{Sharpe} = \frac{\bar{r} \times 252 - R_f}{s_r \times \sqrt{252}}$$
5. **Beta terhadap IHSG (`beta_ihsg`)**
   * Sensitivitas return harian emiten ($r_i$) terhadap return harian indeks acuan IHSG ($r_m$ dari `silver_indeks_harian`):
     $$\beta_i = \frac{\text{Cov}(r_i, r_m)}{\text{Var}(r_m)}$$
6. **Maximum Drawdown (`max_drawdown`)**
   * Penurunan persentase maksimum dari titik puncak kumulatif (*running peak*) ke lembah terendah pada kurva nilai portofolio $V_t = \prod_{k=1}^{t}(1 + r_{p,k})$:
     $$\text{MDD} = \max_{t} \left(\frac{\max_{s \le t} V_s - V_t}{\max_{s \le t} V_s}\right) \times 100\%$$

---

## 2. Metode Orisinal Kandidat HKI: *Regime-Calibrated Portfolio Tail-Risk Score (RC-PTRS)*

Untuk mengatasi kelemahan VaR klasik yang mengasumsikan volatilitas statis dan mengabaikan konsentrasi aset, skor komposit **RC-PTRS** (`regime_adjusted_risk_score`) dirumuskan pada rentang **$[0, 100]$**:

$$\text{RC-PTRS}_i = \text{clip}\!\left(100 \times \Big[ w_1 \cdot \widetilde{\text{CVaR}}_{95,i} + w_2 \cdot \text{HHI}_i + w_3 \cdot \widetilde{\text{RCM}}_i \Big],\; 0,\; 100\right)$$

### Komponen & Bobot Model
| Komponen | Bobot | Formula | Fungsi Kuantitatif |
|---|---|---|---|
| **1. Tail Loss Severity** ($\widetilde{\text{CVaR}}_{95,i}$) | $w_1 = 0.45$ | $\min\!\left(1.0,\; \frac{\text{CVaR}_{95,i}}{8.0\%}\right)$ | Mengukur kedalaman kerugian ekstrem harian (tersaturasi pada ambang krisis 8%/hari). |
| **2. Concentration Penalty** ($\text{HHI}_i$) | $w_2 = 0.30$ | $\sum_{k=1}^{N} w_{i,k}^2$ | *Herfindahl-Hirschman Index* atas bobot nilai pasar saham $w_{i,k}$ (1.0 jika hanya pegang 1 saham). |
| **3. Regime & Contagion Multiplier** ($\widetilde{\text{RCM}}_i$) | $w_3 = 0.25$ | $\min\!\left(1.0,\; \frac{(\sigma_{\text{10d},i} / \sigma_{\text{hist},i}) \cdot \bar{\rho}_i}{1.5}\right)$ | Mengalikan lonjakan volatilitas 10 hari terakhir terhadap historis dengan rata-rata korelasi positif antar-aset portofolio ($\bar{\rho}_i$). |

### Interpretasi Skor RC-PTRS
* **$0.00 - 24.99$ (Risiko Rendah / Defensif):** Portofolio terdiversifikasi baik, *tail-risk* rendah, dan volatilitas terkini stabil.
* **$25.00 - 49.99$ (Risiko Moderat / Terkendali):** Eksposur risiko seimbang dengan fluktuasi normal pasar.
* **$50.00 - 74.99$ (Risiko Tinggi / Waspada):** Konsentrasi aset tinggi atau mulai terjadi peningkatan volatilitas jangka pendek.
* **$75.00 - 100.00$ (Risiko Ekstrem / Kritis):** Kombinasi kerugian ekor (*tail loss*) tinggi, portofolio terkonsentrasi, dan korelasi antar-aset meningkat tajam.

---

## 3. Definisi Perhitungan Nilai Portofolio & Transaksi

Hanya transaksi berstatus **`FILLED`** pada `silver_transaksi` yang diperhitungkan (`1 lot = 100 lembar saham`):
* **Net Lot per Emiten**: $\text{Lot}_{\text{net}} = \max\left(0,\; \sum \text{Lot}_{\text{BUY}} - \sum \text{Lot}_{\text{SELL}}\right)$
* **Total Nilai Portofolio (`total_nilai_portofolio`)**: $\sum_{k} \left(\text{Lot}_{\text{net}, k} \times 100 \times P_{\text{close terakhir}, k}\right)$
* **Total Modal Investasi (`total_modal_investasi`)**: $\max\left(0,\; \sum (\text{Lot}_{\text{BUY}} \times 100 \times P_{\text{BUY}} + \text{fee}_{\text{BUY}}) - \sum (\text{Lot}_{\text{SELL}} \times 100 \times P_{\text{SELL}} - \text{fee}_{\text{SELL}})\right)$
* **Unrealized P&L (`unrealized_pnl`)**: $\text{Total Nilai Portofolio} - \text{Total Modal Investasi}$
* **Return Persen (`return_persen`)**: $\left(\frac{\text{Total Nilai Portofolio}}{\text{Total Modal Investasi}} - 1\right) \times 100\%$ (bernilai `0.0` jika modal `0`).

---

## 4. Kesepakatan Kolom Wilayah (`provinsi` & `pulau`) & Modul Fungsi D2

Karena skema awal `silver_investor` belum memuat atribut geografis:
* **Opsi Integrasi D1 (Disarankan):** Menambahkan kolom `provinsi` (STRING) dan `pulau` (STRING) pada `synthetic_generator.py` & `silver_investor` (dengan distribusi 34 provinsi dan 6 gugus pulau: `Sumatera`, `Jawa`, `Kalimantan`, `Sulawesi`, `Bali-Nusa Tenggara`, `Maluku-Papua`).
* **Fallback Otomatis di Modul Analytics (D2):** Fungsi `ensure_pulau_pandas()` pada `src/analytics/gold_pipeline.py` memetakan `provinsi` $\rightarrow$ `pulau` secara otomatis (atau menetapkan default jika kolom belum tersedia) agar pipeline Gold tidak pernah gagal saat integrasi.
* **Fungsi Inti pada `src/analytics/gold_pipeline.py`:** `compute_all_gold_tables_pandas()` dan `compute_rc_ptrs()` mendukung eksekusi `--engine local` maupun `--engine spark`.

---

## 5. Skema & Contoh Output 5 Tabel Gold (`data/gold/*.parquet`)

### 5.1 `gold_portfolio_summary`
* **Tipe Kolom:** `investor_id` (STRING), `risk_profile` (STRING), `provinsi` (STRING), `pulau` (STRING), `total_nilai_portofolio` (DOUBLE), `total_modal_investasi` (DOUBLE), `unrealized_pnl` (DOUBLE), `return_persen` (DOUBLE), `jumlah_emiten` (INT), `var_95_harian` (DOUBLE), `cvar_95_harian` (DOUBLE), `volatilitas_tahunan` (DOUBLE), `sharpe_ratio` (DOUBLE), `max_drawdown` (DOUBLE), `regime_adjusted_risk_score` (DOUBLE), `_computed_at` (TIMESTAMP).
* **Contoh Baris:**
```json
{
  "investor_id": "INV-0001",
  "risk_profile": "Moderat",
  "provinsi": "Jawa Barat",
  "pulau": "Jawa",
  "total_nilai_portofolio": 48500000.00,
  "total_modal_investasi": 45000000.00,
  "unrealized_pnl": 3500000.00,
  "return_persen": 7.7778,
  "jumlah_emiten": 4,
  "var_95_harian": 1.6240,
  "cvar_95_harian": 2.1850,
  "volatilitas_tahunan": 18.4500,
  "sharpe_ratio": 1.1420,
  "max_drawdown": 6.3200,
  "regime_adjusted_risk_score": 34.85
}

```

### 5.2 `gold_emiten_metrics`

* **Tipe Kolom:** `ticker` (STRING), `company_name` (STRING), `sector` (STRING), `harga_terakhir` (DOUBLE), `return_1d_persen` (DOUBLE), `return_total_persen` (DOUBLE), `volatilitas_tahunan` (DOUBLE), `var_95_harian` (DOUBLE), `cvar_95_harian` (DOUBLE), `sharpe_ratio` (DOUBLE), `beta_ihsg` (DOUBLE), `total_lot_diperdagangkan` (BIGINT), `total_nilai_transaksi` (DOUBLE), `_computed_at` (TIMESTAMP).
* **Contoh Baris:**

```json
{
  "ticker": "BBCA",
  "company_name": "Bank Central Asia Tbk",
  "sector": "Keuangan",
  "harga_terakhir": 9950.00,
  "return_1d_persen": 0.5051,
  "return_total_persen": 12.4294,
  "volatilitas_tahunan": 19.8210,
  "var_95_harian": 1.8500,
  "cvar_95_harian": 2.4100,
  "sharpe_ratio": 1.3250,
  "beta_ihsg": 1.0840,
  "total_lot_diperdagangkan": 1420,
  "total_nilai_transaksi": 1412900000.00
}

```

### 5.3 `gold_correlation_matrix`

* **Tipe Kolom:** `ticker_a` (STRING), `ticker_b` (STRING), `sector_a` (STRING), `sector_b` (STRING), `korelasi_pearson` (DOUBLE), `kovarians_harian` (DOUBLE), `_computed_at` (TIMESTAMP).
* **Contoh Baris:**

```json
{
  "ticker_a": "BBCA",
  "ticker_b": "BBRI",
  "sector_a": "Keuangan",
  "sector_b": "Keuangan",
  "korelasi_pearson": 0.642150,
  "kovarians_harian": 0.00014230
}

```

### 5.4 `gold_rollup_wilayah`

* **Tipe Kolom:** `level_agregasi` (STRING: `NASIONAL` | `PULAU` | `PROVINSI` | `PROVINSI_PROFIL`), `pulau` (STRING), `provinsi` (STRING), `risk_profile` (STRING), `jumlah_investor` (BIGINT), `total_nilai_transaksi` (DOUBLE), `rata_rata_portofolio` (DOUBLE), `rata_rata_var_95` (DOUBLE), `rata_rata_risk_score` (DOUBLE), `_computed_at` (TIMESTAMP).
* **Contoh Baris:**

```json
{
  "level_agregasi": "PULAU",
  "pulau": "Jawa",
  "provinsi": null,
  "risk_profile": null,
  "jumlah_investor": 12,
  "total_nilai_transaksi": 1854000000.00,
  "rata_rata_portofolio": 52400000.00,
  "rata_rata_var_95": 1.7120,
  "rata_rata_risk_score": 36.40
}

```

### 5.5 `gold_sector_allocation`

* **Tipe Kolom:** `sector` (STRING), `jumlah_emiten` (INT), `total_nilai_transaksi` (DOUBLE), `porsi_transaksi_persen` (DOUBLE), `rata_rata_return_persen` (DOUBLE), `rata_rata_volatilitas` (DOUBLE), `_computed_at` (TIMESTAMP).
* **Contoh Baris:**

```json
{
  "sector": "Keuangan",
  "jumlah_emiten": 3,
  "total_nilai_transaksi": 3890000000.00,
  "porsi_transaksi_persen": 38.4500,
  "rata_rata_return_persen": 9.8400,
  "rata_rata_volatilitas": 21.1500
}

```


