#!/usr/bin/env python3
"""Membuat wireframe interaktif satu berkas: docs/wireframe/wireframe_interaktif.html

Dari akar repositori:
    python scripts/buat_wireframe_interaktif.py

Menu, urutan halaman, dan hak akses per role dibaca dari app/akses.py supaya wireframe
selalu sama dengan aplikasi. Hasilnya satu berkas HTML mandiri (tanpa CDN, tanpa internet):
klik dua kali untuk membukanya di browser. Hanya pustaka standar Python yang dipakai.
"""
import html
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import akses  # noqa: E402

H = html.escape


def box(label, h=150, flex=1, kind="chart", sub=""):
    s = f'<div class="b {kind}" style="height:{h}px;flex:{flex}"><b>{H(label)}</b>'
    if sub:
        s += f"<small>{H(sub)}</small>"
    return s + "</div>"


def row(*items):
    return '<div class="row">' + "".join(items) + "</div>"


def kpi(t, s="angka · Δ vs periode lalu · satuan"):
    return box(t, 74, 1, "kpi", s)


def filt(*names):
    return '<div class="filters">' + "".join(f"<span>{H(n)} ▾</span>" for n in names) + "</div>"


def tombol(*nama, aksi=None):
    attr = f' data-aksi="{aksi}"' if aksi else ""
    return '<div class="filters">' + "".join(f'<span class="btn"{attr}>{H(n)}</span>' for n in nama) + "</div>"


def tbl(label, cols, h=110):
    return (
        f'<div class="b table" style="height:{h}px;flex:1"><b>{H(label)}</b><div class="cols">'
        + "".join(f"<i>{H(c)}</i>" for c in cols)
        + '</div><div class="ln"></div><div class="ln"></div><div class="ln"></div></div>'
    )


def fld(label):
    return f'<div class="fld">{H(label)}</div>'


# isi tiap halaman (id halaman = kunci di app/akses.py)
ISI = {
    "ringkasan": filt("Periode (rentang bulan)", "Sektor", "Profil risiko")
    + row(kpi("Nilai transaksi"), kpi("Investor aktif"), kpi("Return portofolio"))
    + row(kpi("Selisih vs IHSG"), kpi("Volatilitas"), kpi("VaR 95%"))
    + row(box("Garis: nilai transaksi per bulan", 170, 3), box("Bar: nilai per sektor", 170, 2)),
    "kinerja_saham": filt("Saham (kode)", "Periode", "Indeks: LQ45 / IDX30 / IDX80")
    + row(box("Candlestick + MA20 + MA50", 230))
    + row(box("Treemap saham per sektor", 190), tbl("Return dan volatilitas per saham", ["kode", "return %", "volatilitas %"], 190)),
    "risiko": filt("Sektor", "Saham")
    + row(box("Scatter risiko (x) vs return (y), warna = sektor", 200), box("Heatmap korelasi", 200))
    + row(box("Garis drawdown saham terpilih", 130, 2), tbl("beta · Sharpe · VaR · CVaR · max drawdown", ["kode", "beta", "Sharpe", "VaR", "CVaR"], 130))
    + '<div class="filters"><span>Ambang VaR: [____]</span><span class="btn" data-aksi="ubah_ambang_risiko">Simpan (Manajer Risiko)</span></div>',
    "perilaku_investor": filt("Profil risiko", "Periode")
    + row(box("Heatmap: hari (baris) × jam (kolom), isi = jumlah order", 200))
    + row(box("Box plot return per profil risiko", 190), box("Bar: nilai transaksi per profil risiko", 190)),
    "simulator": row(box("Pilih saham (multi-pilih) + bobot per saham (%)", 110, 2, "in"), box("atau: Unggah CSV komposisi", 110, 1, "in"))
    + '<div class="filters"><span>Total bobot: [100%] (validasi)</span><span class="btn">Hitung</span></div>'
    + row(kpi("Return", "%"), kpi("Volatilitas", "%"), kpi("VaR", ""), kpi("CVaR", ""), kpi("Skor metode orisinal", ""))
    + row(box("Efficient frontier + titik portofolio pengguna", 200))
    + tombol("Ekspor CSV", "Ekspor PNG", aksi="ekspor_csv_png"),
    "intraday": filt("Saham (kode)", "Interval: 1 menit / 5 menit")
    + row(box("Bar harga streaming + tanda anomali", 200))
    + row(box("Event diterima", 62, 1, "kpi", "jumlah"), box("Event terlambat", 62, 1, "kpi", "jumlah"), box("Pembaruan terakhir", 62, 1, "kpi", "waktu"))
    + row(tbl("Tabel anomali", ["waktu", "kode", "jenis", "skor", "status tinjauan"], 120))
    + tombol("Tandai ditinjau (Petugas Kepatuhan)", aksi="tandai_anomali"),
    "pipeline": row(kpi("Bronze", "jumlah baris"), kpi("Silver", "jumlah baris"), kpi("Gold", "jumlah baris"), kpi("% data valid", "persen"))
    + row(tbl("Rejected per aturan", ["aturan", "jumlah", "%"], 150), box("Durasi per langkah pipeline", 150))
    + row(tbl("Log pipeline", ["waktu", "langkah", "status"], 150), tbl("Status streaming + log per batch", ["batch", "baris", "status"], 150)),
    "audit_log": filt("Waktu", "Pengguna", "Aksi")
    + row(tbl("Tabel audit", ["waktu", "pengguna", "aksi", "hasil"], 220))
    + tombol("Ekspor audit", aksi="ekspor_audit"),
    "kelola_akun": row(tbl("Akun", ["username", "role", "provinsi", "aktif"], 220))
    + tombol("Tambah", "Nonaktifkan", "Reset password", aksi="kelola_akun"),
    "muat_gold": row(box("Pilih berkas gold.duckdb", 110, 2, "in"), box("Hasil validasi struktur tabel", 110, 2))
    + tombol("Validasi", "Muat", aksi="muat_gold_baru")
    + '<p class="dis">Pemuatan tercatat di audit log.</p>',
    "akun_saya": '<div style="max-width:380px">' + fld("Password lama") + fld("Password baru (min. 15 karakter)") + fld("Ulangi password baru")
    + '<span class="btn">Ganti</span></div>',
}

CSS = """*{box-sizing:border-box}[hidden]{display:none!important}
body{margin:0;background:#e9ecef;font-family:Arial,Helvetica,sans-serif;color:#222}
.top{background:#1f3a5f;color:#fff;font-size:12px;padding:6px 14px}
.wrap{max-width:1180px;margin:14px auto;padding:0 14px}
.app{display:flex;border:2px solid #555;min-height:560px;background:#fff}
aside{width:230px;background:#f1f3f5;border-right:2px solid #555;padding:10px;font-size:13px}
.g{font-weight:700;color:#666;margin:12px 0 3px;font-size:11px;text-transform:uppercase}
nav a{display:block;padding:6px 8px;border-radius:4px;color:#222;text-decoration:none;cursor:pointer}
nav a:hover{background:#e1e6ee}nav a.on{background:#cfd8e6;font-weight:700}
.user{margin-top:18px;border-top:1px solid #aaa;padding-top:8px;font-size:12px}
.user select{width:100%;margin:4px 0 8px;padding:4px;font-size:12px}
.btn{display:inline-block;border:1.5px solid #555;border-radius:4px;padding:4px 10px;background:#fff;font-size:12px;margin-top:4px;cursor:default}
a.btn,button.btn{cursor:pointer;color:#222;text-decoration:none;font-family:inherit}
main{flex:1;padding:14px 18px}h1{margin:0 0 2px;font-size:20px}.dis{margin:0 0 10px;font-size:11px;color:#666}
.tag{font-size:11px;color:#1f3a5f;font-weight:700;text-transform:uppercase;letter-spacing:.04em}
.note{border:1.5px solid #8a6d3b;background:#fcf8e3;border-radius:4px;padding:6px 10px;font-size:12px;margin:6px 0}
.src{font-size:11px;color:#777;margin:10px 0 0}
.filters{display:flex;gap:8px;margin:8px 0;flex-wrap:wrap}.filters span{border:1.5px solid #888;border-radius:4px;padding:5px 10px;font-size:12px;background:#fafafa}.filters .btn{margin:0}
.row{display:flex;gap:10px;margin:8px 0}
.b{border:1.5px dashed #888;background:#f7f7f7;display:flex;flex-direction:column;align-items:center;justify-content:center;text-align:center;padding:6px;font-size:12px}
.b small{color:#777;margin-top:3px;font-size:10px}.b.kpi{border-style:solid;background:#fff}.b.in{background:#fff;border-style:solid}
.b.table{align-items:stretch;justify-content:flex-start;text-align:left;background:#fff;border-style:solid}
.cols{display:flex;gap:6px;font-size:10px;color:#555;margin-top:5px}.cols i{flex:1;font-style:normal;border-bottom:1px solid #999}
.ln{height:9px;border-bottom:1px dotted #bbb;margin-top:7px}
.pg{display:none}.pg.on{display:block}
.login{display:none;gap:24px;padding:28px;border:2px solid #555;background:#fff;min-height:560px;flex-wrap:wrap;align-content:flex-start}
.login.on{display:flex}.card{width:400px;border:1.5px solid #555;padding:16px;border-radius:6px}.card.alt{background:#f7f7f7}
.fld{border:1.5px solid #888;border-radius:4px;padding:8px;margin:8px 0;font-size:12px;color:#666;background:#fff}
.btn.big{display:block;width:100%;text-align:center;padding:8px;font-weight:700}
.err{font-size:11px;color:#a33}h2{margin:0 0 4px;font-size:18px}h3{margin:0 0 4px;font-size:14px}"""

JS = """
(function(){
  var D = JSON.parse(document.getElementById('akses-data').textContent);
  var role = 'administrator';
  var sel = document.getElementById('lihat-sebagai');
  D.roles.forEach(function(r){ var o=document.createElement('option'); o.value=r; o.textContent=D.label[r]; sel.appendChild(o); });
  sel.addEventListener('change', function(){ role = sel.value; render(); });
  function level(p){ return D.akses[p][role] || null; }
  function render(){
    var h = (location.hash || '#login').slice(1);
    var login = document.getElementById('login'), app = document.getElementById('app');
    if (!D.akses[h]) { h = 'login'; }
    if (h === 'login') { login.classList.add('on'); app.style.display = 'none'; return; }
    login.classList.remove('on'); app.style.display = 'flex';
    if (!level(h)) { h = 'ringkasan'; }
    document.querySelectorAll('nav a').forEach(function(a){
      var p = a.dataset.page; a.hidden = !level(p); a.classList.toggle('on', p === h);
    });
    document.querySelectorAll('nav .g').forEach(function(g){
      var any = false; var n = g.nextElementSibling;
      while (n && n.tagName === 'A') { if (!n.hidden) any = true; n = n.nextElementSibling; }
      g.hidden = !any;
    });
    document.querySelectorAll('.pg').forEach(function(s){ s.classList.toggle('on', s.id === 'p-' + h); });
    var lv = level(h), pg = document.getElementById('p-' + h), nt = pg.querySelector('.note');
    nt.hidden = !(lv === 'lihat' || lv === 'provinsi_sendiri');
    nt.textContent = lv === 'lihat' ? 'Akses hanya-lihat untuk peran Anda.' : 'Data dibatasi pada provinsi cabang Anda.';
    document.querySelectorAll('[data-aksi]').forEach(function(e){ e.hidden = D.aksi[e.dataset.aksi].indexOf(role) < 0; });
    document.getElementById('nama-peran').textContent = D.label[role];
  }
  window.addEventListener('hashchange', render);
  document.getElementById('btn-logout').addEventListener('click', function(){ location.hash = 'login'; });
  render();
})();
"""


def bangun():
    nav = ""
    kelompok_terakhir = None
    for pid, (judul, _berkas, kelompok) in akses.HALAMAN.items():
        if kelompok != kelompok_terakhir:
            nav += f'<div class="g">{H(kelompok)}</div>'
            kelompok_terakhir = kelompok
        nav += f'<a href="#{pid}" data-page="{pid}">{H(judul)}</a>'

    halaman = ""
    for pid, (judul, _berkas, _kel) in akses.HALAMAN.items():
        halaman += (
            f'<section class="pg" id="p-{pid}"><div class="tag">Halaman: {H(judul)}</div>'
            f'<h1>[Judul berupa temuan]</h1><p class="dis">Data sintetis, bukan rekomendasi investasi.</p>'
            f'<div class="note" hidden></div>{ISI[pid]}'
            f'<p class="src">Sumber: tabel Gold terkait · Data per: [loaded_at]</p></section>'
        )

    data = {
        "akses": akses.AKSES_HALAMAN,
        "label": akses.LABEL_ROLE,
        "roles": list(akses.ROLES),
        "aksi": {k: sorted(v) for k, v in akses.AKSI.items()},
    }
    login = (
        '<div class="login on" id="login"><div class="card"><h2>Stock Portfolio Risk Analytics</h2>'
        '<p class="dis">Data sintetis, bukan rekomendasi investasi.</p>'
        + fld("Username") + fld("Password")
        + '<a class="btn big" href="#ringkasan">Masuk</a>'
        '<p class="err">Pesan galat seragam: "Username atau password salah."</p></div>'
        '<div class="card alt"><h3>Pertama kali dijalankan (belum ada akun)</h3><p>Wizard membuat akun Administrator</p>'
        + fld("Username") + fld("Password / frasa sandi (min. 15 karakter)") + fld("Ulangi password")
        + '<a class="btn big" href="#ringkasan">Buat akun</a></div></div>'
    )
    app = (
        f'<div class="app" id="app" style="display:none"><aside><nav>{nav}</nav>'
        '<div class="user"><b>username</b><br><span id="nama-peran"></span>'
        '<label style="display:block;margin-top:8px;color:#666">Lihat sebagai:</label>'
        '<select id="lihat-sebagai"></select>'
        '<button class="btn" id="btn-logout" type="button">Logout</button></div></aside>'
        f"<main>{halaman}</main></div>"
    )
    return (
        '<!doctype html><html lang="id"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1">'
        "<title>Wireframe Interaktif - Stock Portfolio Risk Analytics</title>"
        f"<style>{CSS}</style></head><body>"
        '<div class="top">WIREFRAME interaktif (bukan aplikasi sebenarnya). Angka dan judul hanya tempat penampung. '
        "Menu mengikuti matriks hak akses di docs/hak_akses.md.</div>"
        f'<div class="wrap">{login}{app}</div>'
        f'<script id="akses-data" type="application/json">{json.dumps(data, ensure_ascii=False)}</script>'
        f"<script>{JS}</script></body></html>"
    )


def main():
    keluar = ROOT / "docs" / "wireframe" / "wireframe_interaktif.html"
    keluar.parent.mkdir(parents=True, exist_ok=True)
    keluar.write_text(bangun(), encoding="utf-8", newline="\n")
    print(f"ditulis: {keluar.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
