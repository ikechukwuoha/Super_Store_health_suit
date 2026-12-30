"""Private directories for database archives; no broader ACL changes."""
import csv
import os
from pathlib import Path
import re
import subprocess


def private_backup_directory(root):
    base = Path(root).resolve()
    directory = (base / "private").resolve()
    if not directory.is_relative_to(base) or directory == base:
        raise ValueError("backup directory must stay inside its configured root")
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    marker = directory / ".storehub-private-v2"
    if not marker.exists():
        if os.name == "nt":
            result = subprocess.run(["whoami", "/user", "/fo", "csv", "/nh"], check=True,
                                    capture_output=True, text=True, creationflags=subprocess.CREATE_NO_WINDOW)
            sid = next(csv.reader(result.stdout.splitlines()))[1]
            if not re.fullmatch(r"S-1-[0-9-]+", sid):
                raise ValueError("could not identify the backup service account")
            principals = sorted({"S-1-5-18", "S-1-5-32-544", sid})
            subprocess.run(["icacls", str(directory), "/inheritance:r", "/grant:r",
                            *["*" + principal + ":(OI)(CI)F" for principal in principals]],
                           check=True, capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW)
        else:
            directory.chmod(0o700)
        marker.write_text("StoreHub private database archives\n", encoding="utf-8")
    return directory
