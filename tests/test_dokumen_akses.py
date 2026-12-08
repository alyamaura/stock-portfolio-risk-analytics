"""Memastikan matriks di docs/hak_akses.md sama dengan app/akses.py (tidak boleh berbeda)."""
from pathlib import Path

from app import akses

DOK = Path(__file__).resolve().parents[1] / "docs" / "hak_akses.md"
URUT_ROLE = [akses.ADMIN, akses.MANAJER, akses.ANALIS, akses.KEPATUHAN, akses.RM]

LEVEL = {"✓": akses.PENUH, "Lihat": akses.LIHAT, "Provinsi": akses.PROVINSI}

# label baris di dokumen -> id halaman
BARIS_HALAMAN = {
    "Halaman Ringkasan": ["ringkasan"],
    "Halaman Kinerja Saham dan Risiko": ["kinerja_saham", "risiko"],
    "Halaman Perilaku Investor": ["perilaku_investor"],
    "Halaman Pemantauan Intraday dan anomali": ["intraday"],
    "Simulator portofolio": ["simulator"],
    "Halaman Pipeline & Kualitas Data": ["pipeline"],
    "Membaca audit log": ["audit_log"],
    "Memuat berkas Gold baru": ["muat_gold"],
    "Mengelola akun dan role": ["kelola_akun"],
    "Login, logout, ganti password sendiri": ["akun_saya"],
}

# label baris di dokumen -> aksi (sel "✓" berarti boleh)
BARIS_AKSI = {
    "Menandai anomali sudah ditinjau": "tandai_anomali",
    "Mengubah ambang risiko": "ubah_ambang_risiko",
    "Ekspor CSV dan PNG": "ekspor_csv_png",
    "Memuat berkas Gold baru": "muat_gold_baru",
    "Mengelola akun dan role": "kelola_akun",
    "Membaca audit log": "baca_audit_log",
    "Login, logout, ganti password sendiri": "ganti_password_sendiri",
}


def baca_matriks():
    teks = DOK.read_text(encoding="utf-8")
    bagian = teks.split("## 2. Matriks hak akses")[1].split("## 3.")[0]
    peta = {}
    for baris in bagian.splitlines():
        if not baris.startswith("|") or baris.startswith("|---") or baris.startswith("| Fitur"):
            continue
        sel = [s.strip() for s in baris.strip().strip("|").split("|")]
        peta[sel[0]] = sel[1:]
    return peta


def test_matriks_dokumen_lengkap():
    peta = baca_matriks()
    assert set(BARIS_HALAMAN) <= set(peta)
    assert all(len(v) == 5 for v in peta.values())


def test_halaman_dokumen_sama_dengan_kode():
    peta = baca_matriks()
    for label, halaman_ids in BARIS_HALAMAN.items():
        sel = peta[label]
        for hid in halaman_ids:
            diharapkan = {}
            for role, isi in zip(URUT_ROLE, sel):
                if isi in LEVEL:
                    diharapkan[role] = LEVEL[isi]
                elif isi == "Audit saja":
                    continue
            # baris "Membaca audit log" dan sejenis memakai ✓ untuk halaman penuh
            assert akses.AKSES_HALAMAN[hid] == diharapkan, f"{label} -> {hid}"


def test_aksi_dokumen_sama_dengan_kode():
    peta = baca_matriks()
    for label, aksi in BARIS_AKSI.items():
        sel = peta[label]
        boleh_dok = {role for role, isi in zip(URUT_ROLE, sel) if isi == "✓"}
        if aksi == "ekspor_csv_png":
            assert boleh_dok == {akses.ADMIN, akses.MANAJER, akses.ANALIS}
            assert sel[3] == "Audit saja"
        assert {r for r in akses.ROLES if akses.boleh(r, aksi)} == boleh_dok, label


def test_ekspor_audit_hanya_admin_dan_kepatuhan():
    assert {r for r in akses.ROLES if akses.boleh(r, "ekspor_audit")} == {akses.ADMIN, akses.KEPATUHAN}
