#!/usr/bin/env python3
"""Ringkasan status repositori untuk ditempel ke chat (hanya metadata, tanpa isi kode).

Jalankan dari akar repositori:
    python scripts/status_mingguan.py                 # 7 hari terakhir, cek berkas sampai minggu 1
    python scripts/status_mingguan.py --hari 7 --minggu 3
    python scripts/status_mingguan.py --minggu 3 --uji   # sertakan hasil pytest -q

Keluaran berupa Markdown. Periksa dulu sebelum ditempel. Skrip ini hanya membaca
(git log, git branch, git tag, daftar berkas) dan tidak mengubah apa pun.
"""
import argparse
import glob
import os
import subprocess
import sys
from collections import defaultdict

# berkas yang diharapkan ada pada akhir tiap progres (kumulatif), dari Lampiran checklist soal
BERKAS = {
    1: ["config.py", "docs/kontrak_silver.md", "docs/hki/ide_invensi.md", "docs/kebutuhan_aplikasi.md",
        "docs/hak_akses.md", "app/main.py"],
    2: ["pipeline/generate.py", "pipeline/bronze.py", "pipeline/silver.py", "pipeline/gold/cube.py",
        "pipeline/gold/ke_duckdb.py", "docs/kontrak_gold.md", "app/data.py", "app/auth.py"],
    3: ["pipeline/streaming.py", "pipeline/gold/risiko.py", "pipeline/gold/metode_orisinal.py",
        "packaging/run_app.py", "packaging/hooks/hook-streamlit.py"],
    4: ["docker-compose.yml", "tests/test_gold.py", "tests/test_auth.py", "docs/hki/metode.md"],
    5: ["pipeline/run_all.py", "pipeline/gold/ke_postgres.py", "packaging/app.spec", "packaging/zip_dist.py",
        "requirements-app.txt", ".github/workflows/release.yml", "tests/test_pipeline.py"],
    6: ["docs/hki/penelusuran.xlsx", "docs/hki/klaim.md"],
    7: ["LICENSE", "THIRD_PARTY_LICENSES"],  # hari H
}


def git(*arg):
    h = subprocess.run(["git", *arg], capture_output=True, text=True, encoding="utf-8", errors="replace")
    return h.stdout.strip() if h.returncode == 0 else ""


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--hari", type=int, default=7, help="jumlah hari ke belakang untuk riwayat commit")
    ap.add_argument("--minggu", type=int, default=1, help="cek berkas wajib sampai progres ini (1-7; 7 = hari H)")
    ap.add_argument("--uji", action="store_true", help="jalankan pytest -q dan sertakan ringkasannya")
    arg = ap.parse_args()

    if not git("rev-parse", "--is-inside-work-tree"):
        sys.exit("Jalankan dari dalam folder repositori git.")

    print(f"# Status repositori ({git('log', '-1', '--format=%cd', '--date=short') or 'tanpa commit'})")
    print(f"- Branch saat ini: {git('branch', '--show-current')}")
    print(f"- Commit terakhir: {git('log', '-1', '--format=%h %an: %s')}")
    print(f"- Perubahan belum di-commit: {len(git('status', '--porcelain').splitlines())} berkas")

    print(f"\n## Commit {arg.hari} hari terakhir (tanpa merge)")
    per_orang = defaultdict(lambda: [0, set()])
    nama = None
    for baris in git("log", f"--since={arg.hari} days ago", "--no-merges", "--name-only",
                     "--format=@%an").splitlines():
        if baris.startswith("@"):
            nama = baris[1:]
            per_orang[nama][0] += 1
        elif baris and nama:
            per_orang[nama][1].add(baris)
    if not per_orang:
        print("- (tidak ada commit)")
    for n, (jml, berkas) in sorted(per_orang.items(), key=lambda x: -x[1][0]):
        folder = sorted({b.split("/")[0] for b in berkas})
        print(f"- {n}: {jml} commit, {len(berkas)} berkas, folder: {', '.join(folder)}")

    print("\n## Branch dan tag")
    print("- Branch: " + (", ".join(b.strip("* ") for b in git("branch", "-a").splitlines()) or "-"))
    print("- Tag: " + (", ".join(git("tag", "--sort=creatordate").splitlines()) or "belum ada"))

    print(f"\n## Berkas wajib sampai progres {arg.minggu}")
    ada_total = total = 0
    for m in range(1, min(arg.minggu, 7) + 1):
        for pola in BERKAS[m]:
            total += 1
            ada = bool(glob.glob(pola))
            ada_total += ada
            if not ada:
                print(f"- [ ] P{m}: {pola}")
    print(f"- Terpenuhi: {ada_total} dari {total}" + (" (semua ada)" if ada_total == total else ""))

    if arg.uji:
        print("\n## pytest -q")
        h = subprocess.run([sys.executable, "-m", "pytest", "-q", "--no-header"], capture_output=True,
                           text=True, encoding="utf-8", errors="replace")
        print("```\n" + "\n".join((h.stdout + h.stderr).strip().splitlines()[-12:]) + "\n```")


if __name__ == "__main__":
    os.chdir(git("rev-parse", "--show-toplevel") or ".")
    main()
