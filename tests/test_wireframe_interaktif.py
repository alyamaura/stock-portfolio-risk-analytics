"""Wireframe interaktif harus selalu sama dengan app/akses.py (tanpa selisih antar anggota)."""
import importlib.util
import json
import re
from pathlib import Path

from app import akses

ROOT = Path(__file__).resolve().parents[1]
HTML = ROOT / "docs" / "wireframe" / "wireframe_interaktif.html"


def _pembangun():
    spec = importlib.util.spec_from_file_location("buat_wi", ROOT / "scripts" / "buat_wireframe_interaktif.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_berkas_html_sama_dengan_hasil_generator():
    assert HTML.read_text(encoding="utf-8") == _pembangun().bangun(), (
        "wireframe_interaktif.html kedaluwarsa; jalankan: python scripts/buat_wireframe_interaktif.py"
    )


def test_matriks_di_html_sama_dengan_akses():
    teks = HTML.read_text(encoding="utf-8")
    data = json.loads(re.search(r'id="akses-data" type="application/json">(.*?)</script>', teks, re.S).group(1))
    assert data["akses"] == akses.AKSES_HALAMAN
    assert data["label"] == akses.LABEL_ROLE
    assert data["roles"] == list(akses.ROLES)
    assert data["aksi"] == {k: sorted(v) for k, v in akses.AKSI.items()}


def test_setiap_halaman_punya_menu_dan_bagian():
    teks = HTML.read_text(encoding="utf-8")
    for pid in akses.HALAMAN:
        assert f'data-page="{pid}"' in teks
        assert f'id="p-{pid}"' in teks


def test_html_mandiri_tanpa_sumber_luar():
    teks = HTML.read_text(encoding="utf-8")
    assert "http://" not in teks and "https://" not in teks
    assert "<link" not in teks and "src=" not in teks
