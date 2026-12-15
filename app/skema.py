
"""Peta nama tabel dan kolom Gold untuk aplikasi Stock Portfolio Risk Analytics."""

# Nama tabel Gold
TABEL_CUBE = "gold_cube_transaksi"
TABEL_KINERJA = "gold_kinerja_saham"
TABEL_RISIKO = "gold_risiko_saham"
TABEL_IHSG = "gold_ihsg_harian"
TABEL_INVESTOR_AKTIF = "gold_investor_aktif"
TABEL_METADATA = "gold_metadata"

# Nama dimensi cube transaksi
DIM_BULAN = "bulan"
DIM_SEKTOR = "sektor"
DIM_PROFIL = "profil_risiko"

# Kolom cube transaksi
KOL_GID = "gid"
KOL_NILAI_TRANSAKSI = "nilai_transaksi"
KOL_N_ORDER = "n_order"
KOL_N_BATAL = "n_batal"
KOL_TOTAL_FEE = "total_fee"
KOL_SUM_RETURN = "sum_return"
KOL_N_RETURN = "n_return"

# Kolom kinerja saham
KOL_TANGGAL = "tanggal"
KOL_KODE = "kode"
KOL_OPEN = "open"
KOL_HIGH = "high"
KOL_LOW = "low"
KOL_CLOSE = "close"
KOL_VOLUME = "volume"
KOL_RETURN_HARIAN = "return_harian"
KOL_MA20 = "ma20"
KOL_MA50 = "ma50"
KOL_VOLATILITAS_20D = "volatilitas_20d"
KOL_DRAWDOWN = "drawdown"

# Kolom risiko saham
KOL_NAMA = "nama"
KOL_SEKTOR = "sektor"
KOL_HARGA_TERAKHIR = "harga_terakhir"
KOL_RETURN_TAHUNAN = "return_tahunan"
KOL_VOLATILITAS_TAHUNAN = "volatilitas_tahunan"
KOL_VAR_95 = "var_95_harian"
KOL_CVAR_95 = "cvar_95_harian"
KOL_SHARPE = "sharpe_ratio"
KOL_BETA_IHSG = "beta_ihsg"
KOL_MAX_DRAWDOWN = "max_drawdown"

# Kolom IHSG
KOL_KODE_INDEKS = "kode_indeks"
KOL_CLOSE_IHSG = "close_ihsg"
KOL_RETURN_IHSG = "return_ihsg"

# Kolom investor aktif
KOL_INVESTOR_AKTIF = "investor_aktif"
KOL_PROFIL_RISIKO = "profil_risiko"
DIM_PROVINSI = "provinsi"

# Nilai kode indeks IHSG
NILAI_KODE_IHSG = "IHSG"

# Kolom metadata
KOL_LOADED_AT = "loaded_at"
KOL_COMPUTED_AT = "_computed_at"
