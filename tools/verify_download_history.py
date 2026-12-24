#!/usr/bin/env python3
"""Read-only offline verification of tgdl JSONL receipts against accessible files.

Run on the NAS, not the downloader: python3 verify_download_history.py MANIFEST ROOT
Use --search-by-name only when the original directory structure was changed.
No network, file moves, catalog changes or receipt import is performed.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sys

HEX = re.compile(r"[0-9a-fA-F]{64}\Z")


def load_receipts(path):
    # Parse the complete manifest before reading any media. Corrupt input fails
    # explicitly rather than producing a misleading partial all-green report.
    receipts = []
    with open(path, encoding="utf-8") as source:
        for number, line in enumerate(source, 1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
            except ValueError as exc:
                raise ValueError(f"清单第 {number} 行不是有效 JSON") from exc
            if not isinstance(item, dict) or not isinstance(item.get("path", ""), str):
                raise ValueError(f"清单第 {number} 行字段不合法")
            digest = item.get("sha256", "")
            if not isinstance(digest, str) or (digest and not HEX.fullmatch(digest)):
                raise ValueError(f"清单第 {number} 行 SHA-256 不合法")
            size = item.get("size")
            if isinstance(size, bool) or not isinstance(size, int) or size < 0:
                raise ValueError(f"清单第 {number} 行大小不合法")
            receipts.append(item)
    return receipts


def safe_file(root, path):
    """Reject symlinks escaping ROOT and non-regular files."""
    try:
        resolved = path.resolve(strict=True)
        resolved.relative_to(root)
        return resolved if resolved.is_file() else None
    except (OSError, RuntimeError, ValueError):
        return None


def content_digest(path):
    # Check metadata on the same opened file around the streamed read; report
    # concurrent mutation instead of certifying an unstable read.
    with path.open("rb") as media:
        before = os.fstat(media.fileno())
        digest = hashlib.sha256()
        while chunk := media.read(1024 * 1024):
            digest.update(chunk)
        after = os.fstat(media.fileno())
    stamp = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)
    if stamp(before) != stamp(after) or stamp(after) != stamp(path.stat()):
        raise OSError("校验期间文件发生变化")
    return digest.hexdigest()


def verify(manifest, root, search_by_name=False):
    root = Path(root).resolve(strict=True)
    if not root.is_dir():
        raise ValueError("媒体根路径必须是目录")
    receipts = load_receipts(manifest)
    names = {}
    if search_by_name:
        for directory, _, files in os.walk(root, followlinks=False):
            for name in files:
                names.setdefault(name, []).append(Path(directory) / name)
    results = []
    for item in receipts:
        rel = Path(item.get("path", ""))
        safe_relative = bool(item.get("path")) and not rel.is_absolute() and ".." not in rel.parts
        candidates = [root / rel] if safe_relative else []
        if search_by_name:
            name = Path(item.get("fileName") or rel.name).name
            candidates.extend(names.get(name, []))
        checked = set()
        found = []
        errors = []
        verified_path = None
        digest = item.get("sha256", "").lower()
        for candidate in candidates:
            actual = safe_file(root, candidate)
            if actual is None or actual in checked:
                continue
            checked.add(actual)
            try:
                size = actual.stat().st_size
                found.append((str(actual.relative_to(root)), size))
                if digest and content_digest(actual) == digest:
                    verified_path = str(actual.relative_to(root))
                    break
            except OSError as exc:
                errors.append(str(exc))
        if verified_path is not None:
            status = "verified"
        elif errors:
            status = "read_error"
        elif not found:
            status = "missing" if safe_relative or search_by_name else "unsafe_path"
        elif not digest:
            status = "no_hash"  # A matching filename/size is NOT verification.
        elif all(size != item["size"] for _, size in found):
            status = "size_mismatch"
        else:
            status = "hash_mismatch"
        row = {"mediaKind": item.get("mediaKind"), "mediaId": item.get("mediaId"),
               "path": item.get("path", ""), "status": status}
        if verified_path is not None:
            row["matchedPath"] = verified_path
        if errors:
            row["errors"] = errors
        results.append(row)
    counts = {}
    for row in results:
        counts[row["status"]] = counts.get(row["status"], 0) + 1
    return {"total": len(results), "counts": counts, "results": results}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", help="从下载器导出的 JSONL 凭证清单")
    parser.add_argument("root", help="当前主机上可读取的媒体根目录")
    parser.add_argument("--search-by-name", action="store_true", help="目录结构改变后按文件名寻找候选，仍必须哈希一致才算通过")
    args = parser.parse_args(argv)
    try:
        result = verify(args.manifest, args.root, args.search_by_name)
    except (OSError, ValueError) as exc:
        print("无法校验：" + str(exc), file=sys.stderr)
        return 2
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["total"] > 0 and result["counts"].get("verified", 0) == result["total"] else 1


if __name__ == "__main__":
    sys.exit(main())
