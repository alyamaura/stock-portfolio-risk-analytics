"""Menjaga mock tetap jujur terhadap aturan cube (jangan diubah tanpa alasan)."""
import duckdb


def test_gid7_sama_dengan_jumlah_gid0(mock_gold):
    con = duckdb.connect(str(mock_gold), read_only=True)
    g7 = con.execute("SELECT nilai_transaksi, n_order FROM gold_cube_transaksi WHERE gid=7").fetchall()
    g0 = con.execute("SELECT SUM(nilai_transaksi), SUM(n_order) FROM gold_cube_transaksi WHERE gid=0").fetchone()
    assert len(g7) == 1
    assert abs(g7[0][0] - g0[0]) < 1
    assert g7[0][1] == g0[1]


def test_setiap_gid_menjumlah_ke_total_yang_sama(mock_gold):
    con = duckdb.connect(str(mock_gold), read_only=True)
    total = con.execute("SELECT nilai_transaksi FROM gold_cube_transaksi WHERE gid=7").fetchone()[0]
    for gid in range(8):
        s = con.execute("SELECT SUM(nilai_transaksi) FROM gold_cube_transaksi WHERE gid=?", [gid]).fetchone()[0]
        assert abs(s - total) < 1, gid


def test_menjumlah_semua_gid_sekaligus_menggandakan_total(mock_gold):
    """Inilah kesalahan yang harus dicegah pilih_cube."""
    con = duckdb.connect(str(mock_gold), read_only=True)
    total = con.execute("SELECT nilai_transaksi FROM gold_cube_transaksi WHERE gid=7").fetchone()[0]
    semua = con.execute("SELECT SUM(nilai_transaksi) FROM gold_cube_transaksi").fetchone()[0]
    assert semua > 7 * total


def test_metadata_punya_loaded_at(mock_gold):
    con = duckdb.connect(str(mock_gold), read_only=True)
    cols = {r[0] for r in con.execute("DESCRIBE gold_metadata").fetchall()}
    assert {"table_name", "row_count", "loaded_at"} <= cols

def test_investor_aktif_distinct_tidak_aditif(mock_gold):
    """gid dengan bulan dirangkum (NULL) bukan jumlah per bulan: investor yang sama dihitung sekali."""
    con = duckdb.connect(str(mock_gold), read_only=True)
    # bobot gid investor_aktif: bulan=4, profil_risiko=2, provinsi=1. gid 3 = hanya bulan dirinci; gid 7 = semua dirangkum
    per_bulan = con.execute(
        "SELECT SUM(investor_aktif) FROM gold_investor_aktif WHERE gid = 3"
    ).fetchone()[0]
    semua = con.execute(
        "SELECT investor_aktif FROM gold_investor_aktif WHERE gid = 7"
    ).fetchone()[0]
    assert semua < per_bulan