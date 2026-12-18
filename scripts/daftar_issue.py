#!/usr/bin/env python3
"""Daftar issue kelompok Dataholic (Progres 1-6 + Hari H).

Sumber: Lampiran Checklist Capaian Mingguan pada soal UAS SDT-3331.

Pemakaian (dari akar repositori):
    python scripts/daftar_issue.py                       # cetak daftar (Markdown)
    python scripts/daftar_issue.py --tulis docs/daftar_issue.md
    python scripts/daftar_issue.py --buat                # buat label dan issue lewat GitHub CLI (gh)
    python scripts/daftar_issue.py --buat --pemilik R1=user1 R2=user2 R3=user3 QA=user4
    python scripts/daftar_issue.py --buat --pemilik ... --projek "Dataholic UAS"   # sekaligus masuk papan Projects

--buat memerlukan GitHub CLI (`gh`) yang sudah login (`gh auth login`) dan dijalankan
di dalam folder repositori. Untuk --projek, buat dulu papan Projects di GitHub (tab Projects),
lalu beri izin: `gh auth refresh -s project`. Nama harus sama persis dengan judul papan.
Tanpa --buat tidak ada yang diubah di GitHub.
"""
import argparse
import shutil
import subprocess
import sys

PEMILIK = {"R1": "Luthfi", "R2": "Zain", "R3": "Alya", "QA": "Fika"}
LABEL_WARNA = {
    "role:r1": "1d76db", "role:r2": "0e8a16", "role:r3": "d93f0b", "role:qa": "fbca04",
    "minggu:W1": "c5def5", "minggu:W2": "c5def5", "minggu:W3": "c5def5",
    "minggu:W4": "c5def5", "minggu:W5": "c5def5", "minggu:W6": "c5def5", "minggu:H": "c5def5",
    "bug": "b60205", "docs": "0075ca",
}

# ID|minggu|poin soal|judul|kriteria selesai (dipisah ';')
DATA = """
R1-01|W1|R1.1|Buat branch feature/r1 dan config.py profil lite/full|config.py memuat lite (sekitar 1 juta transaksi, 20.000 investor) dan full (minimal 10 juta, 200.000), seed, periode, path data;Branch feature/r1 dibuat
R1-02|W1|R1.1|Generator emiten (120 kode, 11 sektor IDX-IC)|Tiap saham punya mu, sigma, beta, harga awal;Hasil sama untuk seed yang sama
R1-03|W1|R1.1|Generator investor dan indeks_harian (lite)|Jumlah baris sesuai profil lite;IHSG sebagai benchmark
R1-04|W1|R1.1|Skema eksplisit ketujuh tabel Bronze|Skema tertulis, tanpa inferSchema
R1-05|W1|R1.2|Draf docs/kontrak_silver.md|Nama tabel, grain, kolom, tipe, aturan validasi (draf)
R1-06|W2|R1.1|Generator harga_harian (GBM) dan dividen|Harga dibulatkan ke fraksi BEI dan dibatasi auto-rejection;Tidak ada harga negatif sebelum data kotor
R1-07|W2|R1.1|Generator transaksi (spark.range) dengan pola jam order|Jam memuncak di sesi pembuka dan menjelang penutup;Investor Agresif lebih sering bertransaksi
R1-08|W2|R1.1|Sisipkan data kotor sekitar 1%|Harga nol atau negatif, lot pecahan, kode tidak terdaftar, duplikat id_order, order di hari libur, event terlambat
R1-09|W2|R1.2|Bronze Parquet berpartisi bulan (lite)|Baca ulang dengan skema eksplisit
R1-10|W2|R1.2|Validasi Silver per jenis data kotor dan data/rejected|Satu fungsi per jenis;Baris ditolak disimpan beserta nama aturan
R1-11|W2|R1.2|Dedup, kalender bursa, broadcast join|dropDuplicates id_order;Broadcast hanya emiten dan investor kecil
R1-12|W2|R1.2|gold_data_quality dalam satu select|Silver + rejected + duplikat = Bronze (selisih nol)
R1-13|W2|R1.2|Kontrak Silver final|Disetujui 4 anggota lewat PR
R1-14|W3|R1.3|Simulator event intraday ke folder landing|Sekitar 5.000 event per berkas;2% event terlambat 5-20 menit
R1-15|W3|R1.3|Structured Streaming bar 1 dan 5 menit|Skema eksplisit, watermark 10 menit, checkpoint, foreachBatch
R1-16|W3|R1.3|log_streaming dan uji restart|Jumlah baris per batch tercatat;Restart dengan checkpoint sama tidak menambah bar ganda
R1-17|W4|R1.4|Profil full di klaster Docker|Minimal 10 juta transaksi;Halaman Spark Master menampilkan 2 worker ALIVE
R1-18|W4|R1.4|Bandingkan durasi local[*] dan klaster, optimasi tahap 1|Durasi sebelum dan sesudah dicatat
R1-19|W4|R1.1|Pola manipulasi sintetis dan label ground truth|Sekitar 20 pola;Label di data/label/manipulasi.parquet
R1-20|W5|R1.4|run_all.py (--profile, --mode, durasi, penanganan galat)|Berjalan dari folder data kosong;durasi.json berisi semua langkah
R1-21|W5|R1.4|Optimasi tahap 2 dan README bagian pipeline|Optimasi terukur
R1-22|W6|R1.4|Tabel optimasi sebelum-sesudah, uji dari nol di laptop lain, bagian laporan R1|Minimal 3 optimasi;Temuan uji silang diperbaiki
R2-01|W1|R2.1|Rancangan daftar tabel Gold (grain dan kolom)|Mempertimbangkan keputusan K1-K9 di kebutuhan_aplikasi.md
R2-02|W1|R2.3|Usulan metode orisinal ke dosen|Dosen menyetujui pilihan metode
R2-03|W1|A2|Penelusuran awal sedikitnya 5 dokumen|Tercatat di docs/hki/ide_invensi.md
R2-04|W1|R2.4|Kerangka pytest|Satu uji contoh berjalan
R2-05|W2|R2.1|gold_cube_transaksi dan gold_rollup_wilayah|gid benar, hanya kolom aditif;Total gid = 7 sama dengan total Silver
R2-06|W2|R2.2|gold_kinerja_saham|Return, MA20, MA50, volatilitas, drawdown (plus kolom K4 bila disetujui)
R2-07|W2|R2.4|Writer DuckDB awal dan gold.duckdb data demo|os.replace atomik;Ukuran demo di bawah 50 MB
R2-08|W2|R2.4|Kontrak Gold final dan uji total cube|Disetujui 4 anggota lewat PR;Uji pytest total cube
R2-09|W3|R2.2|gold_risiko_saham|Beta, volatilitas tahunan, Sharpe, max drawdown
R2-10|W3|R2.2|VaR dan CVaR historis 95%|Selisih dengan hitungan numpy kurang dari 1%
R2-11|W3|R2.2|gold_kovarians dan efficient_frontier|Kovarians dihitung di Spark;Fungsi frontier tanpa impor pyspark (K8)
R2-12|W3|R2.3|Prototipe metode orisinal pada data lite|Prototipe berjalan
R2-13|W4|R2.3|Metode orisinal v1 melawan baseline|Angka efek teknis (atau precision dan recall)
R2-14|W4|R2.4|Sedikitnya 5 uji pytest dan docs/hki/metode.md draf|Uji lulus
R2-15|W5|R2.4|Writer PostgreSQL untuk Mode Server|Kredensial dari variabel lingkungan;Tanpa mengubah kode lain
R2-16|W5|R2.4|gold_metadata lengkap|Versi data, loaded_at, baris dan ukuran, durasi, rasio reduksi, latensi
R2-17|W5|R2.4|Sedikitnya 10 uji pytest dengan coverage 70% atau lebih|pytest --cov=pipeline/gold
R2-18|W5|A2|Penelusuran kebaruan sedikitnya 10 dokumen dan tabel perbedaan fitur|Tabel di docs/hki/penelusuran.xlsx
R2-19|W6|R2.3|Evaluasi akhir metode, draf klaim, dokumen pengungkapan invensi, bagian laporan R2|Pengukuran diulang minimal 3 kali;2 klaim mandiri dan minimal 3 klaim turunan
R3-01|W1|R3.1|docs/kebutuhan_aplikasi.md|Fitur, KPI, filter, batas kinerja
R3-02|W1|R3.4|Wireframe 6 tab dan halaman login|docs/wireframe.md
R3-03|W1|R3.1|Kerangka aplikasi Streamlit dengan navigasi berjalan|Navigasi per role berjalan;Uji navigasi lulus
R3-04|W1|R3.5|Draf matriks hak akses 5 role|docs/hak_akses.md
R3-05|W1|R3.1|Papan GitHub Projects berisi seluruh issue kelompok|Setiap issue punya pemilik, label role, status
R3-06|W2|R3.1|Adapter data DuckDB read-only dengan cache berbasis loaded_at|Halaman hanya memanggil adapter;Mengganti gold.duckdb memuat data baru tanpa restart
R3-07|W2|R3.1|pilih_cube(filter) dan penanganan galat|Memilih gid yang tepat;Pesan jelas bila Gold tidak ada, detail ke logs/app.log
R3-08|W2|R3.2|Enam KPI dengan pembanding periode|Pembanding periode sama panjang
R3-09|W2|R3.2|Tab Ringkasan dan Kinerja Saham membaca DuckDB demo|Total aplikasi sama dengan total cube
R3-10|W2|R3.5|Halaman login dan akun admin dengan hash argon2id|Tanpa password di kode;Wizard Administrator pertama
R3-11|W3|R3.2|Tab Risiko dan Perilaku Investor|Membaca Gold saja
R3-12|W3|R3.5|Tabel app_users dan app_roles, 5 role, require_role, navigasi per role|Menu dan aksi dibatasi sesuai matriks
R3-13|W3|R3.5|Logout dan timeout sesi 30 menit|Logout menghapus session_state user
R3-14|W3|R3.3|Rilis v0.1.0 Windows (PyInstaller onedir)|Berjalan di Windows tanpa Python
R3-15|W4|R3.2|Tab Pemantauan Intraday|Bar streaming dan tanda anomali
R3-16|W4|R3.2|Simulator portofolio dengan efficient frontier dan skor metode orisinal|Validasi total bobot;Unggah CSV
R3-17|W4|R3.5|Kelola akun, audit log, penguncian akun, filter provinsi RM Cabang|Kunci 15 menit setelah 5 kali gagal;Filter provinsi di app/data.py
R3-18|W5|R3.3|Paket OS kedua dan GitHub Actions (build dan smoke test)|Paket satu klik di 2 OS
R3-19|W5|R3.5|Sedikitnya 15 uji RBAC|5 role x aksi penting, termasuk penolakan
R3-20|W5|R3.1|Adapter PostgreSQL untuk Mode Server|Dua implementasi adapter
R3-21|W5|R3.4|Draf panduan pengguna dan draf berkas Hak Cipta|Dikerjakan bersama kelompok
R3-22|W6|R3.4|Uji kegunaan 5 pengguna dan panduan pengguna final|5 tugas, waktu dan kesulitan dicatat
R3-23|W6|R3.3|Feature freeze, rilis v0.9.0, draf tiga insight|Tiap insight: temuan, bukti, tindakan
R3-24|W6|R3.1|Menu muat gold.duckdb baru oleh Administrator|Tanpa memasang ulang aplikasi
R3-25|H|R3.3|GitHub Release v1.0.0 dengan checksum SHA-256, lisensi, panduan PDF|Terbit sebelum 20 Jan 2027 pukul 08.00 WIB
QA-01|W1|A1|Test plan, template bug report, checklist integrasi|Dokumen ada di repo
QA-02|W1|C|Laporan progres 1 halaman (dipisah per developer)|Diunggah ke GCR sebelum 23.59 WIB, tag progress-W1
QA-03|W2|A1|Uji rekonsiliasi Silver + rejected + duplikat = Bronze|Selisih nol
QA-04|W2|A1|Uji kontrak Gold dan total cube gid = 7|Sama dengan total Silver
QA-05|W3|A1|Uji restart streaming tanpa duplikasi|Tidak ada bar ganda setelah restart
QA-06|W3|A1|Uji akurasi risiko terhadap hitungan numpy|Selisih beta, VaR, volatilitas kurang dari 1%
QA-07|W4|A1|Uji profil full dan end-to-end Mode Server|Berjalan dari nol di klaster Docker
QA-08|W4|A1|Uji fungsional 6 tab dan simulator|Semua fitur berjalan
QA-09|W5|A1|Uji RBAC lintas role dan audit log|Hasil sama persis dengan matriks
QA-10|W5|A1|Uji portabilitas laptop bersih (Windows)|Buka 30 detik atau kurang, offline
QA-11|W6|A1|Uji silang portabilitas kelompok lain dan lembar uji|Lembar uji terisi
QA-12|W6|A3|Kerangka laporan teknis, rekap progres, tabel kontribusi|Maksimal 20 halaman
QA-13|H|E|Skrip dan rekaman video, checklist acceptance akhir|Video 20 menit atau kurang, publik atau unlisted
""".strip().splitlines()


def baca():
    isu = []
    for baris in DATA:
        iid, minggu, poin, judul, kriteria = baris.split("|")
        role = iid.split("-")[0]
        isu.append({
            "id": iid, "role": role, "minggu": minggu, "poin": poin, "judul": judul,
            "kriteria": [k.strip() for k in kriteria.split(";")],
        })
    return isu


def label_role(role):
    return f"role:{role.lower()}"


def label_minggu(minggu):
    return f"minggu:{minggu}"


def markdown(isu):
    out = ["# Daftar Issue Kelompok Dataholic", "",
           "Dihasilkan oleh `scripts/daftar_issue.py` dari Lampiran Checklist Capaian Mingguan.", "",
           "Pemilik: " + ", ".join(f"{k} = {v}" for k, v in PEMILIK.items()), "",
           f"Jumlah issue: {len(isu)}", ""]
    for r in ("R1", "R2", "R3", "QA"):
        out += [f"## {r} - {PEMILIK[r]}", "", "| ID | Minggu | Poin soal | Judul | Kriteria selesai |", "|---|---|---|---|---|"]
        for i in isu:
            if i["role"] == r:
                out.append(f"| {i['id']} | {i['minggu']} | {i['poin']} | {i['judul']} | {'; '.join(i['kriteria'])} |")
        out.append("")
    return "\n".join(out)


def jalankan(perintah):
    hasil = subprocess.run(perintah, capture_output=True, text=True)
    if hasil.returncode != 0:
        print("GAGAL:", " ".join(perintah[:4]), "\n", hasil.stderr.strip(), file=sys.stderr)
    return hasil.returncode == 0


def buat_di_github(isu, pemilik, projek=None):
    if shutil.which("gh") is None:
        sys.exit("GitHub CLI (gh) tidak ditemukan. Pasang dari https://cli.github.com lalu jalankan `gh auth login`, "
                 "atau buat issue manual dari docs/daftar_issue.md.")
    for nama, warna in LABEL_WARNA.items():
        jalankan(["gh", "label", "create", nama, "--color", warna, "--force"])
    for i in isu:
        badan = [f"**ID:** {i['id']}", f"**Pemilik:** {PEMILIK[i['role']]}",
                 f"**Minggu target:** {i['minggu']}", f"**Poin soal:** {i['poin']}", "",
                 "## Kriteria selesai"] + [f"- [ ] {k}" for k in i["kriteria"]]
        perintah = ["gh", "issue", "create", "--title", f"[{i['id']}] {i['judul']}",
                    "--body", "\n".join(badan),
                    "--label", label_role(i["role"]), "--label", label_minggu(i["minggu"])]
        if i["role"] in pemilik:
            perintah += ["--assignee", pemilik[i["role"]]]
        if projek:
            perintah += ["--project", projek]
        if jalankan(perintah):
            print("dibuat:", i["id"])


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tulis", metavar="BERKAS", help="tulis daftar Markdown ke berkas")
    ap.add_argument("--buat", action="store_true", help="buat label dan issue di GitHub lewat gh")
    ap.add_argument("--projek", metavar="JUDUL", help="judul papan GitHub Projects tujuan issue")
    ap.add_argument("--pemilik", nargs="*", default=[], metavar="ROLE=USERNAME",
                    help="username GitHub per role, mis. R1=user1 R2=user2 R3=user3 QA=user4")
    arg = ap.parse_args()

    isu = baca()
    pemilik = dict(p.split("=", 1) for p in arg.pemilik)
    md = markdown(isu)
    if arg.tulis:
        with open(arg.tulis, "w", encoding="utf-8", newline="\n") as f:
            f.write(md + "\n")
        print(f"ditulis: {arg.tulis} ({len(isu)} issue)")
    if arg.buat:
        buat_di_github(isu, pemilik, arg.projek)
    if not arg.tulis and not arg.buat:
        print(md)


if __name__ == "__main__":
    main()
