#!/usr/bin/env python3
"""Offline tests for select-xcode.py.

Run with plain python3:
  python3 .github/scripts/test_select_xcode.py
"""

import contextlib
import importlib.util
import io
import os
import pathlib
import tempfile
import unittest

_path = pathlib.Path(__file__).with_name("select-xcode.py")
_spec = importlib.util.spec_from_file_location("select_xcode", _path)
sx = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sx)


class ReleaseVersion(unittest.TestCase):
    def test_release_names(self):
        self.assertEqual(sx.release_version("Xcode_27.2.app"), (27, 2))
        self.assertEqual(sx.release_version("Xcode_26.4.1.app"), (26, 4, 1))
        self.assertEqual(sx.release_version("Xcode_27.app"), (27,))

    def test_prerelease_and_odd_names_are_not_releases(self):
        for name in (
            "Xcode_27.3_beta.app",
            "Xcode_27.3_beta_2.app",
            "Xcode_27.3_Release_Candidate.app",
            "Xcode_27.3_RC.app",
            "Xcode-beta.app",
            "Xcode.app",
        ):
            self.assertIsNone(sx.release_version(name), name)


class NewestRelease(unittest.TestCase):
    def test_beta_ranked_above_by_sort_v_is_skipped(self):
        apps = [
            "/Applications/Xcode_26.6.app",
            "/Applications/Xcode_27.2.app",
            "/Applications/Xcode_27.3_beta.app",
            "/Applications/Xcode_27.3_Release_Candidate.app",
        ]
        self.assertEqual(sx.newest_release(apps), "/Applications/Xcode_27.2.app")

    def test_numeric_not_lexical(self):
        apps = ["/A/Xcode_27.9.app", "/A/Xcode_27.10.app", "/A/Xcode_27.app"]
        self.assertEqual(sx.newest_release(apps), "/A/Xcode_27.10.app")

    def test_none_when_only_prereleases(self):
        self.assertIsNone(sx.newest_release(["/A/Xcode_27.0_beta.app"]))


class Main(unittest.TestCase):
    def run_main(self, apps):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = sx.main(["select-xcode.py", apps])
        return code, out.getvalue().strip(), err.getvalue()

    def test_resolves_symlinks_and_skips_betas(self):
        with tempfile.TemporaryDirectory() as d:
            for name in ("Xcode_26.6.app", "Xcode_27.2.app", "Xcode_27.3_beta.app"):
                os.mkdir(os.path.join(d, name))
            # The image's default `Xcode.app` pointing at the beta must not
            # sneak the beta back in.
            os.symlink(os.path.join(d, "Xcode_27.3_beta.app"), os.path.join(d, "Xcode.app"))
            # A short alias pointing at a release is that release.
            os.symlink(os.path.join(d, "Xcode_27.2.app"), os.path.join(d, "Xcode_27.app"))
            code, out, _ = self.run_main(d)
            self.assertEqual(code, 0)
            self.assertEqual(out, os.path.realpath(os.path.join(d, "Xcode_27.2.app")))

    def test_fails_without_a_release(self):
        with tempfile.TemporaryDirectory() as d:
            os.mkdir(os.path.join(d, "Xcode_27.3_beta.app"))
            code, out, err = self.run_main(d)
            self.assertEqual(code, 1)
            self.assertEqual(out, "")
            self.assertIn("Xcode_27.3_beta.app", err)


if __name__ == "__main__":
    unittest.main()
