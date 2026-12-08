#!/usr/bin/env python3
"""Print the path of the newest *release* Xcode under /Applications.

Run by the "Select newest release Xcode" step of release-ios.yml and the iOS
TestFlight workflows (antdrive-ios-testflight.yml,
antstream-ios-testflight.yml), which hand the path to `xcode-select`.

Why not `ls -d /Applications/Xcode*.app | sort -V | tail -1`: GitHub's
macOS images also carry beta and release-candidate Xcodes
(`Xcode_27.3_beta.app`, `Xcode_27.3_beta_2.app`,
`Xcode_27.3_Release_Candidate.app`), and `sort -V` ranks those above the
newest release (`Xcode_27.2.app`). App Store Connect refuses an upload
built with a pre-release Xcode, and the step's iphoneos SDK >= 27 guard
can't tell them apart, so only a strict `Xcode_<version>.app` name
counts. Symlinks (`Xcode.app`, `Xcode_27.app`) are resolved first, so
one only counts if it points at such a name; a symlink to a beta is a
beta.

Exits non-zero, printing nothing on stdout, if no release Xcode is
installed.

Usage:
  select-xcode.py [APPLICATIONS_DIR]   # default /Applications
"""

import os
import pathlib
import re
import sys

RELEASE = re.compile(r"^Xcode_(\d+(?:\.\d+)*)\.app$")


def release_version(name):
    """The version tuple of a release Xcode bundle name, else None."""
    m = RELEASE.match(name)
    return tuple(int(p) for p in m.group(1).split(".")) if m else None


def newest_release(paths):
    """The newest release Xcode among `paths` (already symlink-resolved),
    or None. Versions compare numerically with missing trailing parts
    as zero, so `Xcode_27.app` and `Xcode_27.0.app` tie and 27.10 beats
    27.9."""
    best, best_key = None, None
    for p in paths:
        v = release_version(pathlib.PurePath(p).name)
        if v is None:
            continue
        key = v + (0,) * (4 - len(v))
        if best_key is None or key > best_key:
            best, best_key = p, key
    return best


def main(argv):
    apps = pathlib.Path(argv[1] if len(argv) > 1 else "/Applications")
    found = sorted(
        {os.path.realpath(p) for p in apps.glob("Xcode*.app") if p.is_dir()}
    )
    pick = newest_release(found)
    if pick is None:
        print(
            f"::error::no release Xcode (Xcode_<version>.app) in {apps}: "
            f"{[pathlib.PurePath(p).name for p in found]}",
            file=sys.stderr,
        )
        return 1
    print(pick)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
