# Wireframe

Status: DRAF v0.1 (Progres 1) | Pemilik: Alya (R3)
**Versi interaktif:** buka `docs/wireframe/wireframe_interaktif.html` di browser (klik dua kali, tanpa internet). Menu dapat diklik, tersedia pilihan "Lihat sebagai" untuk 5 role, dan dibuat ulang dengan `python scripts/buat_wireframe_interaktif.py` bila matriks hak akses berubah.

Versi gambar (PNG, dapat dibuka langsung; sumber HTML ada di folder yang sama, bisa diedit di browser):

| No | Halaman | Berkas |
|---|---|---|
| 1 | Login dan pengaturan awal | `docs/wireframe/01_login.png` |
| 2 | Ringkasan | `docs/wireframe/02_ringkasan.png` |
| 3 | Kinerja Saham | `docs/wireframe/03_kinerja_saham.png` |
| 4 | Risiko | `docs/wireframe/04_risiko.png` |
| 5 | Perilaku Investor | `docs/wireframe/05_perilaku_investor.png` |
| 6 | Pemantauan Intraday | `docs/wireframe/06_pemantauan_intraday.png` |
| 7 | Pipeline & Kualitas Data | `docs/wireframe/07_pipeline_kualitas.png` |
| 8 | Simulator Portofolio | `docs/wireframe/08_simulator.png` |

Di bawah ini versi teks dengan isi yang sama. Angka dan judul temuan adalah tempat penampung `[...]`, bukan hasil.
Semua halaman: judul berupa temuan, satu warna sorotan, label satuan, dan baris
"Data sintetis, bukan rekomendasi investasi."

## 0. Tata letak umum

```
+--------------------+----------------------------------------------------+
| SIDEBAR            | [Judul halaman]                                    |
| Navigasi per role  | Data sintetis, bukan rekomendasi investasi.        |
|  Analitik          |----------------------------------------------------|
|   Ringkasan        | FILTER: [Periode v] [Sektor v] [Profil risiko v]   |
|   Kinerja Saham    |----------------------------------------------------|
|   Risiko           |                                                    |
|   Perilaku Investor|   KONTEN HALAMAN                                   |
|   Simulator        |                                                    |
|  Operasional       |                                                    |
|   Intraday         |                                                    |
|   Pipeline         |----------------------------------------------------|
|  Administrasi      | Sumber: gold_xxx | Data per: [loaded_at]           |
|  Akun              +----------------------------------------------------+
|--------------------|
| [username]         |
| [role]             |
| [Logout]           |
+--------------------+
```

## 1. Login dan pengaturan awal

```
+------------------------------------------+
| Stock Portfolio Risk Analytics           |
| Data sintetis, bukan rekomendasi investasi.
|                                          |
| Username  [______________]               |
| Password  [______________]               |
| [ Masuk ]                                |
| (pesan error seragam: "Username atau     |
|  password salah.")                       |
+------------------------------------------+

Pertama kali dijalankan (belum ada akun): wizard membuat akun Administrator
  Username [____] Password/frasa [____] (min. 15 karakter) Ulangi [____]  [Buat akun]
```

## 2. Ringkasan

```
[Nilai transaksi][Investor aktif][Return portofolio]
[Selisih vs IHSG][Volatilitas   ][VaR 95%          ]
  tiap kartu: angka, perubahan vs periode sebelumnya, satuan

[Garis: nilai transaksi per bulan]   [Bar: nilai per sektor]
```

## 3. Kinerja Saham

```
Saham: [kode v]   Periode: [..]   Indeks: [LQ45/IDX30/IDX80]
[Candlestick + MA20 + MA50 ..........................]
[Treemap saham per sektor]        [Tabel: return dan volatilitas per saham]
```

## 4. Risiko

```
[Scatter risiko (x) vs return (y), warna = sektor]  [Heatmap korelasi]
[Garis drawdown saham terpilih]
[Tabel: beta | Sharpe | VaR 95% | CVaR 95% | max drawdown]
Ambang VaR: [____] (hanya Manajer Risiko yang dapat mengubah)  [Simpan]
```

## 5. Perilaku Investor

```
Profil risiko: [semua v]   Periode: [..]
[Heatmap: hari (baris) x jam (kolom), isi = jumlah order]
[Box plot return per profil risiko]   [Bar: nilai transaksi per profil]
```

## 6. Pemantauan Intraday

```
Saham: [kode v]   Interval: (1 menit / 5 menit)
[Bar harga streaming ......................... tanda anomali]
Status: [event diterima] [event terlambat] [pembaruan terakhir: waktu]
[Tabel anomali: waktu | kode | jenis | skor | status tinjauan]  
 Petugas Kepatuhan: [Tandai ditinjau]
```

## 7. Pipeline & Kualitas Data

```
[Bronze: n baris] [Silver: n baris] [Gold: n baris]   [% data valid]
[Tabel rejected per aturan]        [Durasi per langkah pipeline]
[Log pipeline]    [Status streaming + log per batch]
```

## 8. Simulator Portofolio

```
Saham [pilih banyak v]  Bobot [per saham %]   atau  [Unggah CSV komposisi]
Total bobot: [100%] (validasi)   [ Hitung ]
Hasil: [Return] [Volatilitas] [VaR] [CVaR] [Skor metode orisinal]
[Efficient frontier + titik portofolio pengguna]
[Ekspor CSV / PNG]
```

## 9. Halaman administrasi

```
Kelola Akun : [Tabel akun: username | role | provinsi | aktif]
              [Tambah] [Nonaktifkan] [Reset password]
Muat Gold   : [Pilih berkas gold.duckdb] [Validasi] [Muat]  -> tercatat di audit log
Audit Log   : [Filter waktu/pengguna/aksi] [Tabel audit] [Ekspor audit]
Akun Saya   : [Password lama][Password baru][Ulangi] [Ganti]
```
