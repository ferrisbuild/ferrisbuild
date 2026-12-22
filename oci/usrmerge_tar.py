"""Rewrites unmerged /bin, /lib, /lib64, and /sbin tar entries under /usr."""

from __future__ import annotations

import sys
import tarfile

MERGED_PREFIXES = ("bin/", "lib/", "lib64/", "sbin/")
MERGED_ROOTS = {"bin", "lib", "lib64", "sbin"}


def normalize_name(raw_name: str) -> str | None:
    """Normalizes a tar member path to merged-/usr relative layout."""
    cleaned = raw_name.lstrip("/")
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    cleaned = cleaned.rstrip("/")
    if not cleaned or cleaned == "." or cleaned in MERGED_ROOTS:
        return None
    for prefix in MERGED_PREFIXES:
        if cleaned.startswith(prefix):
            return "./usr/" + cleaned
    return "./" + cleaned


def rewrite_tar(src_path: str, dst_path: str) -> None:
    """Streams tar entries from src_path to dst_path using merged-/usr paths."""
    seen: set[str] = set()
    with tarfile.open(src_path, "r:*") as src, tarfile.open(dst_path, "w") as dst:
        for member in src.getmembers():
            normalized = normalize_name(member.name)
            if normalized is None or normalized in seen:
                continue
            seen.add(normalized)
            out_info = tarfile.TarInfo(name=normalized)
            out_info.type = member.type
            out_info.mode = member.mode
            out_info.uid = 0
            out_info.gid = 0
            out_info.uname = "root"
            out_info.gname = "root"
            out_info.mtime = 0
            out_info.size = member.size if member.isfile() else 0
            if member.issym():
                out_info.linkname = member.linkname
            elif member.islnk():
                target = normalize_name(member.linkname)
                if target is None:
                    continue
                out_info.linkname = target
            if member.isfile():
                extracted = src.extractfile(member)
                dst.addfile(out_info, extracted)
            else:
                dst.addfile(out_info)


def main() -> None:
    """Entrypoint accepting `<src.tar> <dst.tar>`."""
    if len(sys.argv) != 3:
        raise SystemExit("usage: usrmerge_tar.py <src.tar> <dst.tar>")
    rewrite_tar(sys.argv[1], sys.argv[2])


if __name__ == "__main__":
    main()
