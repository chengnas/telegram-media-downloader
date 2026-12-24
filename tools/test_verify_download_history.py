import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("verify_download_history", Path(__file__).with_name("verify_download_history.py"))
assert spec is not None and spec.loader is not None
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class OfflineReceiptVerification(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name)
        self.root = self.base / "media"
        self.root.mkdir()
        self.manifest = self.base / "receipts.jsonl"
        self.receipt = {"schemaVersion": 1, "mediaKind": "document", "mediaId": "123", "size": 5,
                        "path": "group/a.bin", "fileName": "a.bin", "sha256": hashlib.sha256(b"hello").hexdigest()}

    def run_check(self, receipt=None, search=False):
        self.manifest.write_text(json.dumps(receipt or self.receipt) + "\n", encoding="utf-8")
        return module.verify(self.manifest, self.root, search)["results"][0]["status"]

    def put(self, name, content):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        return path

    def test_exact_bytes_verified(self):
        self.put("group/a.bin", b"hello")
        self.assertEqual(self.run_check(), "verified")

    def test_same_size_wrong_bytes_are_not_verified(self):
        self.put("group/a.bin", b"world")
        self.assertEqual(self.run_check(), "hash_mismatch")

    def test_missing_and_size_mismatch(self):
        self.assertEqual(self.run_check(), "missing")
        self.put("group/a.bin", b"h")
        self.assertEqual(self.run_check(), "size_mismatch")

    def test_no_hash_not_verified_even_when_size_matches(self):
        self.put("group/a.bin", b"hello")
        self.assertEqual(self.run_check(dict(self.receipt, sha256="")), "no_hash")

    def test_moved_directory_requires_opt_in_and_real_hash(self):
        self.put("moved/a.bin", b"hello")
        self.assertEqual(self.run_check(), "missing")
        self.assertEqual(self.run_check(search=True), "verified")
        self.put("moved/a.bin", b"world")
        self.assertEqual(self.run_check(search=True), "hash_mismatch")

    def test_path_escape_and_symlink_escape(self):
        external = self.base / "external.bin"
        external.write_bytes(b"hello")
        self.assertEqual(self.run_check(dict(self.receipt, path="../external.bin")), "unsafe_path")
        self.put("group/temp", b"")
        (self.root / "group/a.bin").symlink_to(external)
        self.assertEqual(self.run_check(), "missing")

    def test_corrupt_manifest_rejected_before_partial_verification(self):
        self.manifest.write_text(json.dumps(self.receipt) + "\n{bad json\n")
        with self.assertRaisesRegex(ValueError, "第 2 行"):
            module.verify(self.manifest, self.root)

    def test_invalid_hash_and_boolean_size_rejected(self):
        for row in [dict(self.receipt, sha256="z" * 64), dict(self.receipt, size=True)]:
            with self.subTest(row=row), self.assertRaises(ValueError):
                self.run_check(row)


if __name__ == "__main__":
    unittest.main()
