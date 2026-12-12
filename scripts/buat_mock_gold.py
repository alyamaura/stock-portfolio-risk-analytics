"""Pembuat MOCK gold.duckdb untuk pengembangan UI (BRD tahap 3, R3.1).

Tujuan: UI bisa dikerjakan adapter, KPI, dan halaman TANPA menunggu
dist/gold.duckdb asli dari tim data. Skema mengikuti docs/kontrak_gold.md pada
branch feature/quant-analytics (12 Des 2026). Isi angkanya SINTETIS.

Tabel yang kolomnya BELUM ada di kontrak diberi tanda ASUMSI di bawah.
Ganti ketika kontrak Gold v1 memuat kolom+tipe; kerjakan lewat daftar
ASUMSI saja supaya perubahan terlokalisasi.

Pakai:  python scripts/buat_mock_gold.py                 -> dist/mock_gold.duckdb
        python scripts/buat_mock_gold.py --out x.duckdb --seed 7
Hanya butuh: duckdb (tanpa Spark/Pandas).
"""
from __future__ import annotations

import argparse
import itertools
import math
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import duckdb

BULAN = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"]
SEKTOR = ["Perbankan", "Energi", "Konsumer", "Teknologi", "Infrastruktur"]
PROFIL = ["Konservatif", "Moderat", "Agresif"]
KODE = ["BBCA", "BMRI", "TLKM", "ASII", "UNVR"]
TRADING_DAYS = 242


def _cube_rows(rng: random.Random):
    """Sel gid=0 acak, lalu semua 8 gid diturunkan dengan penjumlahan.

    gid = 4*a_bulan + 2*a_sektor + 1*a_profil ; bit 1 = dimensi DIRANGKUM (NULL).
    """
    dasar = {}
    for b, s, p in itertools.product(BULAN, SEKTOR, PROFIL):
        n_order = rng.randint(200, 900)
        n_batal = rng.randint(5, n_order // 8)
        nilai = round(rng.uniform(5e8, 4e9), 2)
        dasar[(b, s, p)] = (
            n_order, n_batal, nilai,
            round(nilai * 0.0015, 2),
            round(rng.uniform(-0.5, 1.5), 6),
            rng.randint(50, n_order),
        )
    agregat: dict[tuple, list] = {}
    for (b, s, p), v in dasar.items():
        for gid in range(8):
            kunci = (
                gid,
                None if gid & 4 else b,
                None if gid & 2 else s,
                None if gid & 1 else p,
            )
            akum = agregat.setdefault(kunci, [0, 0, 0.0, 0.0, 0.0, 0])
            for i in range(6):
                akum[i] += v[i]
    now = datetime(2026, 12, 12, 6, 0, 0)
    for (gid, b, s, p), v in sorted(agregat.items(), key=lambda kv: (kv[0][0], str(kv[0][1:]))):
        yield (gid, b, s, p, v[0], v[1], round(v[2], 2), round(v[3], 2), round(v[4], 6), v[5], now)


def _harga(rng: random.Random, n_hari: int = 130):
    awal = date(2026, 1, 5)
    hari, d = [], awal
    while len(hari) < n_hari:
        if d.weekday() < 5:
            hari.append(d)
        d += timedelta(days=1)
    seri = {}
    for kode in KODE:
        p = rng.uniform(2000, 9000)
        seri[kode] = []
        for t in hari:
            r = rng.gauss(0.0004, 0.015)
            p = max(50.0, p * (1 + r))
            seri[kode].append((t, p))
    ihsg, p = [], 7000.0
    for t in hari:
        p *= 1 + rng.gauss(0.0003, 0.009)
        ihsg.append((t, p))
    return hari, seri, ihsg


def _std(xs):
    m = sum(xs) / len(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def buat_mock(path: str | Path, seed: int = 42, loaded_at: datetime | None = None) -> Path:
    rng = random.Random(seed)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    if tmp.exists():
        tmp.unlink()
    loaded_at = loaded_at or datetime(2026, 12, 12, 6, 0, 0)
    con = duckdb.connect(str(tmp))

    con.execute("""CREATE TABLE gold_cube_transaksi (
        gid INTEGER, bulan VARCHAR, sektor VARCHAR, profil_risiko VARCHAR,
        n_order BIGINT, n_batal BIGINT, nilai_transaksi DOUBLE, total_fee DOUBLE,
        sum_return DOUBLE, n_return BIGINT, _computed_at TIMESTAMP)""")
    con.executemany("INSERT INTO gold_cube_transaksi VALUES (?,?,?,?,?,?,?,?,?,?,?)", list(_cube_rows(rng)))

    hari, seri, ihsg = _harga(rng)
    kin, risiko = [], []
    for kode in KODE:
        closes = [c for _, c in seri[kode]]
        rets = [None] + [closes[i] / closes[i - 1] - 1 for i in range(1, len(closes))]
        puncak = 0.0
        for i, (t, c) in enumerate(seri[kode]):
            puncak = max(puncak, c)
            ma20 = sum(closes[i - 19:i + 1]) / 20 if i >= 19 else None
            ma50 = sum(closes[i - 49:i + 1]) / 50 if i >= 49 else None
            w = [r for r in rets[max(1, i - 19):i + 1] if r is not None]
            vol = _std(w) * math.sqrt(TRADING_DAYS) if len(w) >= 20 else None
            kin.append((t, kode, c, c * 1.01, c * 0.99, c, rng.randint(10**5, 10**7),
                        rets[i], ma20, ma50, vol, c / puncak - 1))
        r = sorted(x for x in rets if x is not None)
        q = r[int(0.05 * len(r))]
        mdd = abs(min(k[-1] for k in kin if k[1] == kode)) * 100
        risiko.append((kode, f"PT {kode} Tbk", SEKTOR[KODE.index(kode) % len(SEKTOR)], closes[-1],
                       (closes[-1] / closes[0] - 1) * 100, _std(r) * math.sqrt(TRADING_DAYS) * 100,
                       max(0.0, -q * 100), max(0.0, -sum(x for x in r if x <= q) / max(1, len([x for x in r if x <= q])) * 100),
                       rng.uniform(-0.5, 1.8), rng.uniform(0.6, 1.4), mdd))
    con.execute("""CREATE TABLE gold_kinerja_saham (tanggal DATE, kode VARCHAR, open DOUBLE, high DOUBLE,
        low DOUBLE, close DOUBLE, volume BIGINT, return_harian DOUBLE, ma20 DOUBLE, ma50 DOUBLE,
        volatilitas_20d DOUBLE, drawdown DOUBLE)""")
    con.executemany("INSERT INTO gold_kinerja_saham VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", kin)
    con.execute("""CREATE TABLE gold_risiko_saham (kode VARCHAR, nama VARCHAR, sektor VARCHAR,
        harga_terakhir DOUBLE, return_tahunan DOUBLE, volatilitas_tahunan DOUBLE, var_95_harian DOUBLE,
        cvar_95_harian DOUBLE, sharpe_ratio DOUBLE, beta_ihsg DOUBLE, max_drawdown DOUBLE)""")
    con.executemany("INSERT INTO gold_risiko_saham VALUES (?,?,?,?,?,?,?,?,?,?,?)", risiko)

    # kode_indeks 'IHSG' = ASUMSI nilai; kolom sesuai kontrak
    ih = [(t, "IHSG", c, None if i == 0 else c / ihsg[i - 1][1] - 1) for i, (t, c) in enumerate(ihsg)]
    con.execute("CREATE TABLE gold_ihsg_harian (tanggal DATE, kode_indeks VARCHAR, close_ihsg DOUBLE, return_ihsg DOUBLE)")
    con.executemany("INSERT INTO gold_ihsg_harian VALUES (?,?,?,?)", ih)

    # ASUMSI: kolom gold_investor_aktif belum ada di kontrak (hanya "per bulan dan segmen")
    con.execute("CREATE TABLE gold_investor_aktif (bulan VARCHAR, segmen VARCHAR, investor_aktif BIGINT, n_transaksi BIGINT)")
    con.executemany("INSERT INTO gold_investor_aktif VALUES (?,?,?,?)",
                    [(b, p, rng.randint(800, 1500), rng.randint(5000, 20000)) for b in BULAN for p in PROFIL])

    meta = []
    for (nama,) in con.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall():
        n = con.execute(f"SELECT COUNT(*) FROM {nama}").fetchone()[0]
        k = con.execute(f"SELECT COUNT(*) FROM information_schema.columns WHERE table_name='{nama}'").fetchone()[0]
        meta.append((nama, n, k, "MOCK - data sintetis", "mock_generator", loaded_at, loaded_at))
    con.execute("""CREATE TABLE gold_metadata (table_name VARCHAR, row_count BIGINT, column_count INTEGER,
        description VARCHAR, pipeline_engine VARCHAR, loaded_at TIMESTAMP, _computed_at TIMESTAMP)""")
    con.executemany("INSERT INTO gold_metadata VALUES (?,?,?,?,?,?,?)", meta)
    con.close()
    tmp.replace(path)
    return path


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="dist/mock_gold.duckdb")
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    print("Mock dibuat:", buat_mock(a.out, a.seed))
