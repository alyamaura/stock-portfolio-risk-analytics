"""Matriks hak akses 5 role (sumber tunggal) - R3.5.

Murni Python (tanpa Streamlit) agar mudah diuji. Mengikuti matriks pada soal UAS
(Bagian B, R3.5) dan docs/hak_akses.md. Setiap perubahan dari matriks soal wajib
dicatat alasannya di docs/hak_akses.md.

Dipakai oleh:
- app/main.py   : mendaftarkan hanya halaman yang boleh dibuka role tersebut
- app/ui.py     : require_role di awal setiap halaman (menyembunyikan menu saja
                  BUKAN pembatasan akses)
- app/data.py   : batasi_provinsi() untuk filter provinsi RM Cabang (Progres 2-4)
- tests/        : uji RBAC (5 role x aksi penting)
"""

# --- kode role (nilai kolom app_users.role dan app_roles) -------------------
ADMIN = "administrator"
MANAJER = "manajer_risiko"
ANALIS = "analis"
KEPATUHAN = "kepatuhan"
RM = "rm_cabang"

ROLES = (ADMIN, MANAJER, ANALIS, KEPATUHAN, RM)

LABEL_ROLE = {
    ADMIN: "Administrator Sistem",
    MANAJER: "Manajer Risiko",
    ANALIS: "Analis Portofolio",
    KEPATUHAN: "Petugas Kepatuhan",
    RM: "Relationship Manager Cabang",
}

# --- level akses halaman ------------------------------------------------------
PENUH = "penuh"
LIHAT = "lihat"  # hanya baca, tanpa tombol aksi
PROVINSI = "provinsi_sendiri"  # data dibatasi pada provinsi cabang

# id halaman -> (judul, berkas relatif terhadap app/, kelompok navigasi)
# Urutan dict = urutan tampil di navigasi.
HALAMAN = {
    "ringkasan": ("Ringkasan", "pages/ringkasan.py", "Analitik"),
    "kinerja_saham": ("Kinerja Saham", "pages/kinerja_saham.py", "Analitik"),
    "risiko": ("Risiko", "pages/risiko.py", "Analitik"),
    "perilaku_investor": ("Perilaku Investor", "pages/perilaku_investor.py", "Analitik"),
    "simulator": ("Simulator Portofolio", "pages/simulator.py", "Analitik"),
    "intraday": ("Pemantauan Intraday", "pages/intraday.py", "Operasional"),
    "pipeline": ("Pipeline & Kualitas Data", "pages/pipeline_kualitas.py", "Operasional"),
    "audit_log": ("Audit Log", "pages/audit_log.py", "Administrasi"),
    "kelola_akun": ("Kelola Akun", "pages/kelola_akun.py", "Administrasi"),
    "muat_gold": ("Muat Data Gold", "pages/muat_gold.py", "Administrasi"),
    "akun_saya": ("Akun Saya", "pages/akun_saya.py", "Akun"),
}

# halaman -> {role: level}. Role yang tidak tercantum TIDAK boleh membuka halaman.
AKSES_HALAMAN = {
    "ringkasan": {ADMIN: PENUH, MANAJER: PENUH, ANALIS: PENUH, KEPATUHAN: PENUH, RM: PROVINSI},
    "kinerja_saham": {ADMIN: PENUH, MANAJER: PENUH, ANALIS: PENUH},
    "risiko": {ADMIN: PENUH, MANAJER: PENUH, ANALIS: PENUH},
    "perilaku_investor": {ADMIN: PENUH, MANAJER: PENUH, ANALIS: PENUH, RM: PROVINSI},
    "simulator": {ADMIN: PENUH, MANAJER: PENUH, ANALIS: PENUH},
    "intraday": {ADMIN: PENUH, MANAJER: PENUH, ANALIS: LIHAT, KEPATUHAN: PENUH},
    "pipeline": {ADMIN: PENUH, MANAJER: LIHAT, ANALIS: LIHAT, KEPATUHAN: LIHAT},
    "audit_log": {ADMIN: PENUH, KEPATUHAN: PENUH},
    "kelola_akun": {ADMIN: PENUH},
    "muat_gold": {ADMIN: PENUH},
    "akun_saya": {r: PENUH for r in ROLES},
}

# --- aksi penting -------------------------------------------------------------
AKSI = {
    "ganti_password_sendiri": frozenset(ROLES),
    "tandai_anomali": frozenset({KEPATUHAN}),
    "ubah_ambang_risiko": frozenset({MANAJER}),
    "ekspor_csv_png": frozenset({ADMIN, MANAJER, ANALIS}),
    "ekspor_audit": frozenset({ADMIN, KEPATUHAN}),  # Kepatuhan: "Audit saja"
    "muat_gold_baru": frozenset({ADMIN}),
    "kelola_akun": frozenset({ADMIN}),
    "baca_audit_log": frozenset({ADMIN, KEPATUHAN}),
    "hapus_audit_log": frozenset(),  # tidak ada role yang boleh, termasuk Administrator
}


def halaman_boleh(role):
    """Id halaman yang boleh dibuka role, sesuai urutan navigasi."""
    return [h for h in HALAMAN if role in AKSES_HALAMAN[h]]


def role_untuk_halaman(halaman_id):
    """Role yang boleh membuka halaman (untuk require_role)."""
    return tuple(r for r in ROLES if r in AKSES_HALAMAN[halaman_id])


def level_halaman(role, halaman_id):
    """PENUH / LIHAT / PROVINSI, atau None bila tidak boleh."""
    return AKSES_HALAMAN[halaman_id].get(role)


def boleh(role, aksi):
    """True bila role boleh melakukan aksi. Aksi tak dikenal ditolak (fail closed)."""
    return role in AKSI.get(aksi, frozenset())


def batasi_provinsi(role):
    """True bila data role harus difilter ke provinsi cabangnya (RM Cabang)."""
    return role == RM
