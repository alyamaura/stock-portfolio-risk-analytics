# Silver Data Contract
## Stock Portfolio Risk Analytics

Dokumen ini mendefinisikan aturan transformasi data dari Bronze
menuju Silver.

## 1. Tujuan

Silver merupakan lapisan data yang telah melalui proses:
- Validasi struktur dan tipe data
- Pembersihan data tidak valid
- Penghapusan duplikasi
- Validasi relasi antar tabel
- Standarisasi nilai dan format

## 2. Tabel dan Aturan Transformasi

| Tabel Bronze | Tabel Silver | Aturan |
|---|---|---|
| emiten | silver_emiten | Kode emiten unik dan tidak kosong |
| harga_harian | silver_harga_harian | Harga positif, OHLC valid, kode terdaftar |
| harga_intraday | silver_harga_intraday | Harga positif, kode terdaftar, waktu valid |
| indeks_harian | silver_indeks_harian | Tanggal unik dan nilai IHSG positif |
| investor | silver_investor | ID investor unik dan profil valid |
| transaksi | silver_transaksi | ID order unik, lot dan harga valid |
| dividen | silver_dividen | Kode terdaftar dan dividen tidak negatif |

## 3. Data Quality Rules

1. Harga tidak boleh nol atau negatif.
2. Lot transaksi harus berupa bilangan bulat positif.
3. Kode emiten harus terdaftar.
4. ID order tidak boleh duplikat.
5. Order tidak boleh terjadi pada hari libur bursa.
6. Data wajib yang kosong harus ditolak.
7. Event intraday terlambat ditangani sesuai watermark streaming.

## 4. Penanganan Data

- Data valid diteruskan ke Silver.
- Data tidak valid dimasukkan ke rejected records.
- Data duplikat diidentifikasi berdasarkan primary key.
- Setiap proses mencatat jumlah data masuk, valid, dan ditolak.

## 5. Penyimpanan

Format penyimpanan: Parquet.

Partisi data historis: berdasarkan tahun dan bulan
sesuai kebutuhan tabel.

## 6. Catatan

Aturan transformasi dapat diperbarui melalui pull request
yang disetujui seluruh anggota tim.
