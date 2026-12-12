# Spesifikasi Teknis & Evaluasi Empiris Metode Orisinal Kandidat HKI
## *Regime-Calibrated Portfolio Tail-Risk Score* (RC-PTRS)

| Atribut Dokumen | Keterangan |
| :--- | :--- |
| **Penyusun** | Luthfi Akhyar Hasibuan (Developer 2 — Quant & Analytics) |
| **Modul Implementasi** | `src/analytics/gold_pipeline.py` (`compute_rc_ptrs`) |
| **Kontrak Data** | `docs/kontrak_gold.md` (Kolom `regime_adjusted_risk_score` pada `gold_portfolio_summary`) |
| **Skala Indeks** | Kontinu terkalibrasi pada rentang $[0.00,\; 100.00]$ |

---

## 1. Latar Belakang & Celah Metodologi (*Problem Statement*)

Pengukuran risiko portofolio ritel tradisional umumnya bertumpu pada **Historical Value at Risk ($\text{VaR}_{95\%}$)** atau simpangan baku *return* tahunan. Pendekatan konvensional tersebut memiliki tiga kelemahan fundamental ketika diterapkan pada dinamika pasar saham berkembang (seperti Bursa Efek Indonesia):

1. **Asumsi Stasioneritas Volatilitas:** $\text{VaR}$ historis memperlakukan seluruh jendela observasi dengan bobot seragam sehingga lambat merespons lonjakan volatilitas mendadak (*volatility clustering* / *regime shift*).
2. **Kebutaan terhadap Konsentrasi Portofolio:** Dua portofolio dengan nilai $\text{VaR}_{95\%}$ yang serupa memiliki profil kerentanan berbeda apabila satu portofolio hanya memegang 1–2 emiten (risiko idiosinkratik tinggi) dibandingkan portofolio terdiversifikasi di 6–8 emiten lintas sektor.
3. **Abaikan Efek Penularan Korelasi (*Correlation Contagion*):** Pada fase tekanan pasar (*market stress*), korelasi antar-emiten cenderung melonjak mendekati $+1$, menyebabkan manfaat diversifikasi menghilang tepat saat paling dibutuhkan.

Untuk menjawab ketiga celah tersebut, dikembangkan metode komposit **Regime-Calibrated Portfolio Tail-Risk Score (RC-PTRS)** yang menggabungkan keparahan kerugian ekor (*tail loss*), penalti konsentrasi aset, serta pengali rezim volatilitas dan korelasi ke dalam satu indeks terkalibrasi pada rentang $[0, 100]$.

---

## 2. Formulasi Matematis RC-PTRS

Untuk setiap portofolio investor $i$ pada waktu evaluasi $t$, skor risiko $\text{RC-PTRS}_i \in [0, 100]$ didefinisikan sebagai kombinasi konveks terbobot dari tiga komponen ternormalisasi:

$$\text{RC-PTRS}_i = \text{clip}\!\left(100 \times \Big[ w_1 \cdot \widetilde{\text{CVaR}}_{95,i} + w_2 \cdot \text{HHI}_i + w_3 \cdot \widetilde{\text{RCM}}_i \Big],\; 0,\; 100\right)$$

dengan konfigurasi bobot standar $w_1 = 0.45$, $w_2 = 0.30$, dan $w_3 = 0.25$ ($\sum_{k=1}^{3} w_k = 1.0$).

### 2.1 Komponen 1: *Tail Loss Severity* ($\widetilde{\text{CVaR}}_{95,i}$)

Mengukur kedalaman kerugian ekstrem harian melalui *Conditional Value at Risk* (*Expected Shortfall*) pada tingkat kepercayaan $95\%$, yang dinormalisasi terhadap ambang krisis harian $\tau_{\text{cvar}} = 8.0\%$:

$$\text{CVaR}_{95,i} = \max\left(\text{VaR}_{95,i},\; -\mathbb{E}\big[r_{p,t} \mid r_{p,t} \le q_{0.05}(r_p)\big] \times 100\%\right)$$

$$\widetilde{\text{CVaR}}_{95,i} = \min\left(1.0,\; \max\left(0.0,\; \frac{\text{CVaR}_{95,i}}{8.0\%}\right)\right)$$

### 2.2 Komponen 2: *Portfolio Concentration Penalty* ($\text{HHI}_i$)

Menggunakan *Herfindahl-Hirschman Index* atas proporsi nilai pasar masing-masing emiten $w_{i,k} = \frac{V_{i,k}}{\sum_{m=1}^{N_i} V_{i,m}}$ dalam portofolio investor $i$:

$$\text{HHI}_i = \sum_{k=1}^{N_i} w_{i,k}^2 \in \left[\frac{1}{N_i},\; 1.0\right]$$

Portofolio dengan aset tunggal menghasilkan $\text{HHI}_i = 1.0$ (penalti penuh), sedangkan portofolio yang terdiversifikasi merata ke $10$ emiten menghasilkan $\text{HHI}_i = 0.10$.

### 2.3 Komponen 3: *Regime & Contagion Multiplier* ($\widetilde{\text{RCM}}_i$)

Mengukur interaksi antara percepatan volatilitas jangka pendek ($10$ hari bursa terakhir, $\sigma_{\text{10d},i}$) terhadap volatilitas historis keseluruhan ($\sigma_{\text{hist},i}$) dengan rata-rata korelasi Pearson positif antar-emiten yang dimiliki ($\bar{\rho}_i^+$):

$$\lambda_{\text{vol},i} = \frac{\sigma_{\text{10d},i}}{\max(\sigma_{\text{hist},i},\; 10^{-8})}, \qquad \bar{\rho}_i^+ = \frac{1}{N_i(N_i - 1)} \sum_{a \ne b} \max\left(0,\; \rho_{a,b}\right)$$

$$\widetilde{\text{RCM}}_i = \min\left(1.0,\; \max\left(0.0,\; \frac{\lambda_{\text{vol},i} \cdot \bar{\rho}_i^+}{1.5}\right)\right)$$

> **Catatan:** Untuk portofolio dengan $N_i = 1$ emiten, $\bar{\rho}_i^+$ ditetapkan sebesar $1.0$ karena tidak terdapat efek lindung nilai antar-aset.

---

## 3. Pseudocode Algoritma

```text
ALGORITMA: Compute_RC_PTRS
INPUT:
  - r_p[1..T]     : Vektor return harian portofolio investor
  - w[1..N]       : Vektor bobot nilai pasar tiap emiten (sum(w) = 1)
  - tickers[1..N] : Daftar kode saham yang dimiliki investor
  - Corr[M x M]   : Matriks korelasi Pearson seluruh emiten
  - CVaR_95       : Nilai CVaR 95% harian portofolio (dalam %)
OUTPUT:
  - score         : Skor RC-PTRS pada skala [0.00, 100.00]

1. cvar_norm <- min(1.0, max(0.0, CVaR_95 / 8.0))
2. hhi_norm  <- min(1.0, max(0.0, sum(w[k]^2 for k in 1..N)))
3. IF length(r_p) >= 12 THEN
       vol_ratio <- std(r_p[T-9..T], ddof=1) / max(std(r_p[1..T], ddof=1), 1e-8)
   ELSE
       vol_ratio <- 1.0
4. IF N > 1 THEN
       off_diag <- [max(0.0, Corr[a, b]) for a in tickers, b in tickers if a != b]
       avg_corr <- mean(off_diag)
   ELSE
       avg_corr <- 1.0
5. regime_contagion <- min(1.0, max(0.0, (vol_ratio * avg_corr) / 1.5))
6. raw_score <- 100.0 * (0.45 * cvar_norm + 0.30 * hhi_norm + 0.25 * regime_contagion)
7. RETURN round(clip(raw_score, 0.0, 100.0), 2)
```

---

## 4. Evaluasi Empiris & Perbandingan terhadap $\text{VaR}_{95\%}$ Klasik

Berdasarkan eksekusi pipeline analitik pada dataset *Silver Fixture* (`30` investor, `10` emiten lintas `5` sektor), diperoleh hasil evaluasi empiris dari tabel `gold_portfolio_summary` dan `gold_rollup_wilayah` sebagai berikut:

| Profil / Kasus Uji | $\text{VaR}_{95\%}$ Harian | $\text{CVaR}_{95\%}$ Harian | Skor **RC-PTRS** | Keunggulan Deteksi RC-PTRS |
| :--- | :---: | :---: | :---: | :--- |
| **Rata-rata Nasional ($N=30$)** | `1.7934%` | — | `23.60` | Memberikan *baseline* terkalibrasi di zona *Defensif-Moderat* pada agregasi nasional (`gold_rollup_wilayah`). |
| **Investor `INV-0003` (Peringkat 1 Risiko)** | `2.4313%` | `3.2357%` | `31.24` | Terdeteksi memiliki kombinasi kerugian ekor tertinggi dan konsentrasi emiten tinggi meskipun berprofil *Konservatif* (*profile mismatch alert*). |
| **Investor `INV-0024` vs `INV-0025`** | `1.7330%` vs `1.7466%` | `3.0311%` vs `2.9706%` | `28.06` vs `27.33` | Meski $\text{VaR}_{95\%}$ `INV-0024` lebih rendah, RC-PTRS menempatkannya lebih tinggi karena $\text{CVaR}_{95\%}$ (kerugian ekstrem) dan konsentrasi asetnya lebih besar. |

### Nilai Kebaruan (*Novelty*) untuk Pendaftaran HKI

1. **Integrasi Tiga Dimensi Risiko dalam Satu Indeks:** Menggabungkan *expected shortfall* ($\text{CVaR}$), konsentrasi portofolio ($\text{HHI}$), dan dinamika rezim korelasi-volatilitas secara simultan.
2. **Deteksi Dini *Risk Profile Mismatch*:** Mampu mengidentifikasi investor berlabel profil *Konservatif* yang secara aktual memegang portofolio berisiko tinggi (seperti kasus `INV-0003` pada hasil eksekusi pipeline).
3. **Komputasi Terdistribusi & Ringan:** Dirancang agar berjalan secara vektorisasi pada PySpark maupun DuckDB/NumPy dengan kompleksitas $\mathcal{O}(N^2)$ per portofolio.