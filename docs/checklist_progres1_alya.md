# Checklist Progres 1 - Developer 3 (Alya) - bukti dan cara demo

Rabu, 9 Desember 2026 | tag W1. Isi kolom "Dikerjakan" setelah PR merge, lalu gunakan sebagai bahan laporan.

| No | Item capaian (dari soal) | Bukti di repositori | Cara memperlihatkan | Dikerjakan |
|---|---|---|---|---|
| 1 | `docs/kebutuhan_aplikasi.md` (fitur, KPI, filter, batas kinerja) | `docs/kebutuhan_aplikasi.md` bagian 2 (fitur), 3 (KPI), 4 (filter), 7 (batas kinerja) | Buka berkas, tunjukkan 4 bagian itu dan daftar K1-K10 | [ ] |
| 2 | Wireframe 6 tab dan halaman login | `docs/wireframe/wireframe_interaktif.html`, `docs/wireframe/*.png`, `docs/wireframe.md` | Buka wireframe_interaktif.html: Masuk, klik tiap menu, ganti "Lihat sebagai". PNG 01-08 untuk laporan | [ ] |
| 3 | Kerangka aplikasi Streamlit dengan navigasi berjalan | `app/main.py`, `app/akses.py`, `app/pages/*` | `APP_DEV_MODE=1 streamlit run app/main.py`, ganti role lewat sidebar, tunjukkan menu berubah dan halaman terlarang tidak bisa dibuka | [ ] |
| 4 | Draf matriks hak akses 5 role di `docs/hak_akses.md` | `docs/hak_akses.md`, `tests/test_dokumen_akses.py` | Tunjukkan matriks dan `pytest -q` (dokumen dan kode sama) | [ ] |
| 5 | Papan GitHub Projects berisi seluruh issue kelompok | Papan Projects di GitHub, `docs/daftar_issue.md` | Buka papan: issue per role, label minggu, pemilik | [ ] |

Bukti tambahan: `pytest -q` lulus (`tests/test_navigasi.py`), riwayat PR dan review.
