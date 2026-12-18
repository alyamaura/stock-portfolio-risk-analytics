# Hak Akses (RBAC)

Status: DRAF v0.1 (Progres 1) | Pemilik: Alya (R3) | Tenggat draf: 9 Des 2026
Sumber: matriks pada soal UAS, Bagian B, R3.5. Implementasi: `app/akses.py` (sumber tunggal)
dan `tests/test_navigasi.py` (salinan independen matriks untuk mendeteksi penyimpangan).
Perubahan hanya lewat pull request yang disetujui 4 anggota.

## 1. Lima role

| Kode role (di database) | Nama tampil | Tugas pengguna | Batas data |
|---|---|---|---|
| `administrator` | Administrator Sistem | Mengelola akun dan role, memuat berkas Gold baru, mengatur konfigurasi aplikasi | Semua data; tidak dapat menghapus audit log |
| `manajer_risiko` | Manajer Risiko | Memantau seluruh metrik risiko, menetapkan ambang risiko (mis. batas VaR), memakai simulator, mengekspor laporan | Semua data agregat |
| `analis` | Analis Portofolio | Menganalisis kinerja dan risiko saham, memakai simulator, mengekspor grafik dan CSV | Semua data agregat; tidak dapat mengubah ambang |
| `kepatuhan` | Petugas Kepatuhan | Meninjau tanda anomali intraday, menandai status tinjauan, membaca audit log dan laporan kualitas data | Data anomali, audit log, kualitas data |
| `rm_cabang` | Relationship Manager Cabang | Melihat ringkasan dan perilaku investor untuk melayani nasabah cabangnya | Hanya provinsi cabangnya; tanpa ekspor |

Kode role ini adalah kontrak antara R3 (aplikasi) dan QA (uji). Nilai kolom `app_users.role`
harus persis salah satu dari lima kode di atas.

## 2. Matriks hak akses

Keterangan: ✓ = penuh, Lihat = hanya baca (tanpa tombol aksi), Provinsi = hanya provinsi cabang sendiri,
– = tidak boleh (halaman tidak didaftarkan di navigasi dan ditolak oleh `require_role`).

| Fitur / aksi | Administrator | Manajer Risiko | Analis | Kepatuhan | RM Cabang |
|---|---|---|---|---|---|
| Login, logout, ganti password sendiri | ✓ | ✓ | ✓ | ✓ | ✓ |
| Halaman Ringkasan | ✓ | ✓ | ✓ | ✓ | Provinsi |
| Halaman Kinerja Saham dan Risiko | ✓ | ✓ | ✓ | – | – |
| Halaman Perilaku Investor | ✓ | ✓ | ✓ | – | Provinsi |
| Halaman Pemantauan Intraday dan anomali | ✓ | ✓ | Lihat | ✓ | – |
| Menandai anomali sudah ditinjau | – | – | – | ✓ | – |
| Simulator portofolio | ✓ | ✓ | ✓ | – | – |
| Mengubah ambang risiko | – | ✓ | – | – | – |
| Ekspor CSV dan PNG | ✓ | ✓ | ✓ | Audit saja | – |
| Halaman Pipeline & Kualitas Data | ✓ | Lihat | Lihat | Lihat | – |
| Memuat berkas Gold baru | ✓ | – | – | – | – |
| Mengelola akun dan role | ✓ | – | – | – | – |
| Membaca audit log | ✓ | – | – | ✓ | – |

## 3. Pemetaan ke halaman dan aksi di kode

| Id halaman | Judul | Kelompok navigasi |
|---|---|---|
| `ringkasan` | Ringkasan | Analitik |
| `kinerja_saham`, `risiko` | Kinerja Saham, Risiko (satu baris matriks) | Analitik |
| `perilaku_investor` | Perilaku Investor | Analitik |
| `simulator` | Simulator Portofolio | Analitik |
| `intraday` | Pemantauan Intraday | Operasional |
| `pipeline` | Pipeline & Kualitas Data | Operasional |
| `audit_log` | Audit Log | Administrasi |
| `kelola_akun` | Kelola Akun | Administrasi |
| `muat_gold` | Muat Data Gold | Administrasi |
| `akun_saya` | Akun Saya | Akun |

Aksi (`akses.boleh(role, aksi)`): `ganti_password_sendiri`, `tandai_anomali`, `ubah_ambang_risiko`,
`ekspor_csv_png`, `ekspor_audit`, `muat_gold_baru`, `kelola_akun`, `baca_audit_log`, `hapus_audit_log`.
`hapus_audit_log` tidak diberikan kepada role mana pun. Aksi yang tidak dikenal ditolak.

## 4. Aturan implementasi (ditegakkan R3, diuji QA)

1. Navigasi (`st.navigation`) hanya mendaftarkan halaman yang boleh dibuka role tersebut.
2. Menyembunyikan menu bukan pembatasan akses: setiap halaman memanggil `require_role` di awal
   (lewat `ui.kepala_halaman`), dan setiap aksi penting memeriksa `akses.boleh` sebelum dijalankan.
3. Filter provinsi RM Cabang diterapkan di `app/data.py` sebelum data sampai ke grafik (Progres 2–4).
4. Pesan gagal login sama untuk akun tidak ada, password salah, dan akun terkunci.
5. Peristiwa yang dicatat ke `audit_log`: login berhasil dan gagal, ekspor, perubahan ambang,
   pengelolaan akun, pemuatan Gold.
6. Tabel tambahan di `auth.db` selain `app_users`, `app_roles`, `audit_log` (penambahan, bukan pengetatan):
   `app_pengaturan` (ambang risiko) dan `app_tinjauan_anomali` (status tinjauan). Keduanya disimpan di
   `auth.db`, bukan di `gold.duckdb`, karena Gold dibuka read-only dan dapat diganti saat pembaruan data.

## 5. Hal yang perlu dikonfirmasi kelompok

| No | Hal | Posisi draf saat ini |
|---|---|---|
| H1 | Petugas Kepatuhan: matriks memberi Ringkasan ✓, sedangkan kolom batas data hanya menyebut anomali, audit log, dan kualitas data | Mengikuti matriks (Ringkasan ✓). Alternatif lebih ketat boleh dipilih bila dicatat di bagian 6 |
| H2 | Arti "Audit saja" pada ekspor Kepatuhan | Hanya boleh mengekspor audit log, bukan grafik atau data |
| H3 | Arti "Lihat" | Halaman terbuka tanpa tombol aksi (mis. Analis di Intraday tidak dapat menandai anomali) |
| H4 | Akun demo 5 role dan wizard Administrator pertama | Dirancang di R3.5 (Progres 2). Tidak ada password di kode atau paket rilis |

## 6. Perubahan dari matriks soal beserta alasannya

Belum ada perubahan. Setiap pengetatan wajib ditulis di sini: tanggal, siapa, apa yang berubah, alasan.

| Tanggal | Oleh | Perubahan | Alasan |
|---|---|---|---|
| | | | |
