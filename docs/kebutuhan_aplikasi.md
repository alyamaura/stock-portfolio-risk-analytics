# Kebutuhan Aplikasi (R3 -> R1 dan R2)

Status: DRAF v0.1 (Progres 1) | Pemilik: Alya (R3) | Tenggat: 9 Des 2026
Dokumen ini adalah PERMINTAAN dari R3. Nama tabel dan kolom final ditetapkan R1 di
`docs/kontrak_silver.md` dan R2 di `docs/kontrak_gold.md` (final Progres 2, 16 Des 2026).
Butir bertanda **[K#]** perlu keputusan R2 atau R1 sebelum kontrak final.
Perubahan hanya lewat pull request yang disetujui 4 anggota.

## 1. Batas dan prinsip

- Mode Analis: Streamlit membaca `gold.duckdb` (read-only) dan `auth.db` (SQLite). Tanpa Spark, tanpa internet.
- Mode Server: adapter PostgreSQL dengan tabel Gold yang sama.
- Semua halaman hanya membaca tabel Gold. Membaca Bronze atau Silver dikenai pengurangan 5 poin.
- Hanya kolom aditif di Gold; rasio dihitung di aplikasi setelah penjumlahan.
- Setiap halaman menampilkan "Data sintetis, bukan rekomendasi investasi."
- Cache hasil kueri memakai `loaded_at` dari `gold_metadata` sebagai kunci versi, sehingga mengganti
  `gold.duckdb` memuat data baru tanpa restart.
- Hak akses mengikuti `docs/hak_akses.md`.

## 2. Halaman dan kebutuhan datanya

| Halaman | Komponen | Sumber Gold |
|---|---|---|
| Ringkasan | 6 KPI dengan pembanding periode; tren nilai transaksi; komposisi sektor | `gold_cube_transaksi`, `gold_rollup_wilayah` (RM), `gold_metadata` |
| Kinerja Saham | Candlestick, MA20 dan MA50, treemap, return dan volatilitas per saham | `gold_kinerja_saham`, `gold_risiko_saham` |
| Risiko | Scatter risiko-return, heatmap korelasi, drawdown, beta, Sharpe, VaR, CVaR | `gold_risiko_saham`, `gold_kovarians`, `gold_kinerja_saham` |
| Perilaku Investor | Heatmap jam x hari, box plot return, analisis per profil risiko | `gold_cube_transaksi`, `gold_rollup_wilayah`, tabel usulan K5 dan K6 |
| Pemantauan Intraday | Bar streaming, harga intraday, tanda anomali, status event dan waktu pembaruan | tabel usulan K7 |
| Pipeline & Kualitas Data | Jumlah baris Bronze, Silver, Gold; rejected; persen valid; log; durasi; status streaming | `gold_data_quality`, `gold_metadata`, log streaming (K7) |
| Simulator Portofolio | Pilih saham dan bobot atau unggah CSV; return, volatilitas, VaR, CVaR, skor metode orisinal; posisi pada efficient frontier | `gold_kovarians`, `gold_risiko_saham`, `gold_kinerja_saham`, fungsi dari R2 (K8) |

## 3. Enam KPI

| KPI | Kebutuhan | Catatan |
|---|---|---|
| Nilai transaksi | Jumlah `nilai_transaksi` dari cube pada filter aktif | Aditif |
| Investor aktif | Jumlah investor berbeda pada periode dan filter | Bukan aditif, tidak bisa dijumlahkan dari cube **[K1]** |
| Return portofolio | Return periode untuk populasi terfilter | Definisi bobot belum ditetapkan **[K9]** |
| Selisih vs IHSG | Return portofolio dikurangi return IHSG periode yang sama | Perlu deret IHSG di Gold **[K2]** |
| Volatilitas | Volatilitas return periode | Mengikuti definisi **[K9]** |
| VaR 95% | VaR historis 95% periode | Mengikuti definisi **[K9]** |

Pembanding: periode sebelumnya dengan panjang sama. Bila filter berupa bulan m1 sampai m2 sepanjang n bulan,
pembanding adalah n bulan tepat sebelum m1. Bila data sebelumnya tidak tersedia (sebelum Jan 2024),
pembanding ditampilkan "n/a".

## 4. Filter

| Filter | Dipakai di | Kebutuhan data |
|---|---|---|
| Periode (rentang bulan) | Ringkasan, Perilaku Investor, Kinerja Saham (tanggal) | Dimensi `bulan` di cube; `tanggal` di kinerja saham |
| Sektor | Ringkasan, Kinerja, Risiko, Simulator | Dimensi `sektor` di cube; kolom `sektor` di tabel saham |
| Profil risiko | Ringkasan, Perilaku Investor | Dimensi `profil_risiko` di cube |
| Saham (kode) | Kinerja, Risiko, Simulator, Intraday | Kolom `kode` |
| Indeks (LQ45, IDX30, IDX80) | Kinerja, Risiko | Kolom indeks di tabel saham **[K4]** |
| Provinsi | RM Cabang otomatis; opsional untuk role lain | Dimensi provinsi di tabel yang dipakai **[K3]** |

Pemilihan baris cube: `pilih_cube(filter)` memilih `gid` yang sesuai. Dengan urutan dimensi
(bulan, sektor, profil_risiko), `gid = 4*a_bulan + 2*a_sektor + 1*a_profil`, di mana a = 1 bila dimensi
dijumlahkan (tidak ditampilkan atau difilter). gid = 7 adalah total keseluruhan, gid = 0 paling rinci.
Aturan ini diverifikasi QA terhadap cube yang sebenarnya pada Progres 2.

## 5. Kebutuhan kolom Gold (permintaan ke R2)

| Tabel | Kolom yang dibutuhkan aplikasi | Status |
|---|---|---|
| `gold_cube_transaksi` | bulan, sektor, profil_risiko, gid, jumlah order, jumlah batal, nilai, fee, sum_return, n_return | Sesuai soal R2.1 |
| `gold_rollup_wilayah` | pulau, provinsi, profil_risiko, kolom aditif yang sama, **bulan** | Bulan: K3 |
| `gold_kinerja_saham` | tanggal, kode, sektor, **open, high, low, close, volume, nilai**, return harian, MA20, MA50, volatilitas 20 hari, drawdown, kolom indeks | OHLC dan indeks: K4 |
| `gold_risiko_saham` | kode, beta, volatilitas tahunan, Sharpe, max drawdown, VaR 95%, CVaR 95%, **return rata-rata** | Return rata-rata: K4 |
| `gold_kovarians` | kode_a, kode_b, kov (120 x 120). Korelasi dihitung di aplikasi: kov_ab / sqrt(kov_aa x kov_bb) | Sesuai soal R2.2 |
| `gold_data_quality` | total baris, rejected per aturan, duplikat, persen valid | Sesuai soal R1.2 |
| `gold_metadata` | versi data, `loaded_at`, jumlah baris dan ukuran tiap lapisan, durasi tiap langkah, rasio reduksi Silver:Gold, latensi kueri Gold vs Silver | Sesuai soal R2.4 |

Daftar kolom tebal belum ada di rumusan soal, jadi ini permintaan tambahan.

## 6. Keputusan yang diminta

| No | Pertanyaan | Untuk | Alasan |
|---|---|---|---|
| K1 | KPI "investor aktif" butuh hitung distinct. Gold hanya aditif. Apakah R2 menyediakan tabel jumlah investor aktif per bulan x profil risiko (x provinsi), atau pendekatan lain? | R2 | Distinct count tidak bisa dijumlahkan antar sel cube |
| K2 | Deret return IHSG (harian atau bulanan) tersedia di Gold untuk KPI selisih vs IHSG | R2 | `indeks_harian` hanya di Bronze |
| K3 | Cube tidak punya dimensi provinsi, dan rollup wilayah tidak punya bulan. RM Cabang butuh provinsi x periode untuk Ringkasan dan Perilaku Investor | R2 | Filter provinsi wajib diterapkan sebelum data sampai ke grafik |
| K4 | Tambahkan OHLC, volume, nilai, sektor, kolom indeks di `gold_kinerja_saham`, dan return rata-rata di `gold_risiko_saham` | R2 | Candlestick, treemap, filter indeks, scatter risiko-return |
| K5 | Tabel aktivitas order per hari x jam (x profil risiko x provinsi) untuk heatmap | R2 | Cube tidak punya dimensi jam dan hari |
| K6 | Definisi "return" untuk box plot (per investor? per transaksi?) dan ringkasan sebarannya (min, Q1, median, Q3, maks) per kelompok | R2 dan R1 | Transaksi tidak punya kolom return investor |
| K7 | Bar intraday 1 dan 5 menit, tanda anomali, dan log streaming perlu ada sebagai tabel Gold. Siapa yang menyalin dari Silver ke Gold, dan apa kolomnya | R1 dan R2 | Aplikasi tidak boleh membaca Silver |
| K8 | Fungsi `efficient_frontier` dan skor metode orisinal yang dipanggil aplikasi harus dapat diimpor tanpa `pyspark` (hanya numpy, scipy, duckdb) | R2 | Paket Mode Analis tidak berisi Spark. Impor `pyspark` di modul itu membuat aplikasi gagal jalan |
| K9 | Definisi KPI return, volatilitas, VaR tingkat keseluruhan: portofolio komposit apa (bobot sama, atau berbobot nilai transaksi)? | R2 | Menentukan tabel Gold dan formula KPI |
| K10 | Zona waktu untuk `waktu_order` dan event intraday (mis. WIB tanpa zona) agar jam pada heatmap konsisten | R1 | Jam sesi pembukaan dan penutupan bergantung zona waktu |
| K11 | Kepatuhan: lihat H1 di `hak_akses.md` | Semua | Kontradiksi kecil di soal |

Usulan kami: putuskan K1 sampai K9 paling lambat Progres 2 (16 Des) dan catat hasilnya di `kontrak_gold.md`.

## 7. Batas kinerja (diuji pada laptop RAM 8 GB)

| Hal | Batas |
|---|---|
| Aplikasi terbuka | <= 30 detik |
| Setiap interaksi filter | <= 2 detik (data demo) |
| `gold.duckdb` data demo | < 50 MB |
| Konsistensi | Total di aplikasi sama dengan `gold_cube_transaksi` gid = 7 |

## 8. Kebutuhan non-fungsional

- Offline penuh: tanpa CDN atau API luar; `gatherUsageStats = false`.
- Setiap grafik berjudul berupa temuan, satu warna sorotan, label satuan (R3.4).
- Galat ditangani: pesan jelas bila `gold.duckdb` tidak ada, detail ke `logs/app.log`.
- Tidak ada kredensial di kode atau paket rilis.
