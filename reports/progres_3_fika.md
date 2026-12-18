laporan progres Week 3 – Dev 4
Tanggal: 17 Desember 2026
Peran: Developer 4 – Integration & QA Engineer

1. Pekerjaan awal: persiapan QA
- Memahami struktur repository dan pembagian tugas masing-masing developer.
- Memeriksa implementasi Data Engineering pada tahap Bronze dan Silver.
- Mempelajari kontrak data Silver melalui docs/kontraks_silver.md.
- Membuat dokumentasi QA:
  - docs/qa_test_plan.md
  - docs/qa_review.md
  - docs/qa_review_d2_gold.md
- Melakukan review awal terhadap implementasi Silver dan Gold.
- Mencatat beberapa hal yang perlu dikonfirmasi, seperti kelengkapan tabel, validasi data, kalender perdagangan, dan perhitungan risiko.

2. Kontribusi GitHub
Dua dokumentasi QA yang sudah aku commit dan push ke branch feature/integration-qa:
Commit	Kontribusi
63e4d0bc	Dokumentasi review Silver dan test plan
9c582391	Dokumentasi review Gold

3. Pengujian data pipeline
Pengujian dilakukan di folder review project stock-portfolio-risk-analytics-pr3-review, bukan di branch utama QA.

A. Synthetic Data Generation
- Menguji generator data sintetis.
- Menghasilkan data emiten, investor, indeks harian, harga saham, dan transaksi.
- Menguji generator harga saham sebanyak 125.160 baris.
- Memeriksa jumlah data, nilai kosong, duplikasi, dan validitas OHLC.
- Generator transaksi menghasilkan 1.000.000 baris dengan beberapa data tidak valid yang memang terindikasi sebagai data uji.

B. Bronze

Hasil pengujian:
- 1.147.804 data valid.
- 9.992 data rejected.
- Proses ingestion berhasil diselesaikan.
- Output tersimpan pada folder data/bronze.

C. Silver

Hasil pengujian:
- 1.147.804 data diproses.
- Proses transformasi berhasil diselesaikan.
- Output tersimpan dalam format Parquet pada data/silver.
- Terdapat lima kelompok data yang terlihat pada ringkasan hasil transformasi.
Catatan: pemeriksaan ini belum membuktikan seluruh skenario validasi Silver sudah lulus satu per satu.

D. Gold

Hasil pengujian:
- Proses Gold berhasil diselesaikan.
- Menghasilkan 18 tabel Gold.
- Periode perdagangan yang digunakan adalah T=242.
- Hasil ekspor DuckDB berhasil dibuat.
- File gold.duckdb berhasil dihasilkan.
- gold_intraday_bar menghasilkan 0 baris, sehingga hasilnya belum bisa dianggap sebagai tabel yang sudah terisi data.

4. Pengujian otomatis
Hasil yang sudah kamu dapatkan:
Pengujian	Hasil
Gold – tests/test_gold.py	15 passed
Streamlit – seluruh tests	96 passed
Pengujian Streamlit mencakup autentikasi, navigasi, wireframe interaktif, spesifikasi data, penanganan error, dan mock Gold.

5. Review aplikasi Streamlit Dev 3
Hal-hal yang sudah aku periksa:
- Menjalankan aplikasi Streamlit secara lokal.
- Memeriksa halaman Ringkasan.
- Membuka halaman Kinerja Saham.
- Memeriksa halaman Risiko.
- Memeriksa halaman Perilaku Investor.
- Memeriksa Simulator Portofolio.
- Memeriksa Pemantauan Intraday.
Temuan: aplikasi dapat dijalankan dan navigasi halaman dapat diperiksa, tetapi beberapa halaman masih berupa wireframe atau placeholder. Jadi, belum dapat dinyatakan seluruh fitur aplikasi sudah berfungsi.

6. Pekerjaan yang masih perlu dilanjutkan
- Rekonsiliasi jumlah data Bronze, Silver, dan rejected secara menyeluruh.
- Pengujian restart streaming tanpa duplikasi.
- Pengujian akurasi perhitungan risiko terhadap NumPy.
- Pengujian end-to-end menggunakan full profile dan Server Mode.
- Pengujian fungsional seluruh fitur aplikasi dan simulator.
- Pengujian RBAC lintas role dan audit log secara menyeluruh.
- Pengujian portabilitas pada laptop Windows.