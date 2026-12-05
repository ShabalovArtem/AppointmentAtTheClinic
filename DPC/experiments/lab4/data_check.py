"""О4.1: набори історії в Parquet - кількість рядків, розмір, початкове значення, частка гарячого ключа,
відтворюваність.

Набори створює DPC/tools/generator/dataset.py у контейнері spark-runner (там є pyarrow):
  small - 10^5 рядків (О4.2, служба spark-data), big - 10^7 рядків (О4.4, О4.5).
Відтворюваність: та сама команда ще раз генерує набір в інший каталог, і контрольні суми SHA-256 усіх
файлів Parquet мають збігтися. Частку гарячого ключа вимірює незалежний еталон (reference.py).

Із кореня проєкту:  python DPC/experiments/lab4/data_check.py [--big-rows 10000000]
"""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as c  # noqa: E402

CHECKSUMS = ("cd {d} && find visits doctors -name '*.parquet' -print0 | sort -z | xargs -0 sha256sum | sha256sum"
             " | cut -c1-16")


def checksum(folder: str) -> str:
    return c.compose("exec", "-T", "spark-runner", "sh", "-c", CHECKSUMS.format(d=folder)).strip()


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--big-rows", type=int, default=10_000_000)
    ap.add_argument("--out", default="DPC/results/lab4/dataset")
    args = ap.parse_args()

    results, ok = {}, True
    for name, rows in (("small", None), ("big", args.big_rows)):
        manifest = c.ensure_dataset(name, rows)
        ref = c.reference(name)
        rows = manifest["rows"]
        c.compose("exec", "-T", "spark-runner", "python", "/generator/dataset.py", "repro", "--rows", str(rows),
                  "--jobs", "6", "--root", "/tmp/repro", "--force")
        original, again = checksum(f"/data/clinic/{name}"), checksum("/tmp/repro/repro")
        c.compose("exec", "-T", "spark-runner", "rm", "-rf", "/tmp/repro")
        same = original == again
        ok &= same and ref["stats"]["rows"] == rows
        results[name] = {
            "rows": rows, "bytes": manifest["bytes"], "mb": round(manifest["bytes"] / 2**20, 1),
            "files": manifest["files"], "seed": manifest["seed"], "doctors": manifest["doctors"],
            "hot_key": manifest["hot_key"], "hot_share_spec": 0.35, "hot_share_measured": ref["stats"]["hot_share"],
            "generate_s": manifest["generate_s"], "reference_s": ref["seconds"],
            "command": manifest["command"], "checksum": original, "regenerated_checksum": again,
            "reproducible": same,
        }
        print(f"{'OK  ' if same else 'FAIL'} {name}: {json.dumps(results[name], ensure_ascii=False)}")

    path = c.save(args.out, "summary.json", {"ok": ok, "datasets": results})
    print(f"\n→ {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
