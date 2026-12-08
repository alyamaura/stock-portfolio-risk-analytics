# app/ (R3 - Alya)

Kerangka aplikasi Streamlit. Login sungguhan dibuat pada Progres 2.

## Menjalankan (dari akar repositori, venv aktif)

Tanpa login, aplikasi hanya menampilkan halaman Login. Untuk mencoba navigasi per role
selama pengembangan, aktifkan mode pengembangan:

PowerShell:

    $env:APP_DEV_MODE="1"; $env:APP_DEV_ROLE="administrator"; streamlit run app/main.py

Bash:

    APP_DEV_MODE=1 APP_DEV_ROLE=administrator streamlit run app/main.py

Nilai APP_DEV_ROLE: administrator, manajer_risiko, analis, kepatuhan, rm_cabang
(default administrator bila tidak diisi). Di sidebar muncul pilihan "Role (mode pengembangan)"
untuk berganti role langsung saat demo, tanpa menjalankan ulang aplikasi.

Mode ini TIDAK boleh aktif pada paket rilis dan akan dihapus setelah login selesai.

Kebutuhan: Python 3.12 dan Streamlit 1.36 atau lebih baru (`st.navigation`).

## Berkas

- `akses.py`  : matriks hak akses (sumber tunggal, tanpa Streamlit)
- `auth.py`   : require_role, pengguna aktif (login menyusul)
- `ui.py`     : kepala halaman standar (cek role + disclaimer)
- `main.py`   : entrypoint dan navigasi per role
- `pages/`    : satu berkas per halaman
