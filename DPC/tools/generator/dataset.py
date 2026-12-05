"""Набір історії візитів C02 для ЛР4 (О4.1, О4.2): /data/clinic/<name>/{visits,doctors} і manifest.json.

Запускається в образі Spark (там є pyarrow), каталог генератора підключено як /generator:
    docker compose exec spark-runner python /generator/dataset.py small                # 10^5 рядків
    docker compose exec spark-runner python /generator/dataset.py big --rows 10000000 --jobs 4

Набір збирається в тимчасовому каталозі й підміняється перейменуванням: задача Spark не побачить
половину набору. Наявний набір із тими самими параметрами не перебудовується (--force - перебудувати).
Ідентифікатор набору в manifest.json пов'язує звіт і еталон з тим самим набором.
"""

import argparse
import json
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
SPEC = HERE / "clinic.spec.json"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("name", help="назва набору: small, big, ...")
    parser.add_argument("--rows", type=int, help="рядків історії (типово - зі специфікації)")
    parser.add_argument("--jobs", type=int, default=2)
    parser.add_argument("--root", type=Path, default=Path("/data/clinic"))
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()

    spec = json.loads(SPEC.read_text(encoding="utf-8"))
    rows = args.rows or spec["facts"]["rows"]
    target = args.root / args.name
    manifest_path = target / "manifest.json"

    if manifest_path.is_file() and not args.force:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest.get("rows") == rows and manifest.get("seed") == spec["seed"]:
            print(f"dataset {args.name} exists: {manifest['id']}")
            return

    tmp = args.root / f".{args.name}-{uuid.uuid4().hex[:6]}"
    started = time.monotonic()
    command = [sys.executable, str(HERE / "generate_history.py"), str(SPEC), "--out", str(tmp),
               "--extend", str(HERE / "clinic_columns.py"), "--rows", str(rows), "--jobs", str(args.jobs)]
    result = subprocess.run(command, capture_output=True, text=True)
    print(result.stdout, end="")
    if result.returncode != 0:
        shutil.rmtree(tmp, ignore_errors=True)
        raise SystemExit(result.stderr)

    hot_share = next((float(line.split("hot key share ")[1].split()[0])
                      for line in result.stdout.splitlines() if "hot key share" in line), None)
    manifest = {
        "id": f"{args.name}-{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}",
        "name": args.name,
        "seed": spec["seed"],
        "rows": rows,
        "doctors": spec["reference"]["rows"],
        "hot_key": spec["reference"]["hot_key"],
        "hot_share": hot_share,
        "bytes": sum(f.stat().st_size for f in tmp.rglob("*.parquet")),
        "files": len(list((tmp / "visits").glob("*.parquet"))),
        "generate_s": round(time.monotonic() - started, 1),
        "command": " ".join(["python", "/generator/dataset.py", args.name, "--rows", str(rows)]),
    }
    (tmp / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    old = args.root / f".{args.name}-old-{uuid.uuid4().hex[:6]}"
    if target.exists():
        target.rename(old)
    tmp.rename(target)
    shutil.rmtree(old, ignore_errors=True)
    print(json.dumps(manifest, ensure_ascii=False))


if __name__ == "__main__":
    main()
