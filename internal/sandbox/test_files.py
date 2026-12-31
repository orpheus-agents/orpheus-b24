import io
import json
import os
import pathlib
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch
from files import check_origin, prepare


class Portal:
    def __init__(self):
        self.downloads = []
        self.id = 42
        self.headers = {}

    def open(self, request, timeout):
        if isinstance(request, str):
            self.downloads.append(request)
            res = io.BytesIO(b"large" if request.endswith("/1") else b"data")
            res.headers = self.headers
            return res
        if request.full_url.endswith("Bot.get"):
            result = {"bot": {"id": self.id, "eventMode": "fetch"}}
        else:
            fid = json.loads(request.data)["fileId"]
            host = "other.invalid" if fid == 3 else "portal.invalid"
            result = {"downloadUrl": f"https://{host}/{fid}"}
        return io.BytesIO(json.dumps({"result": result}).encode())


class HookTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = pathlib.Path(tmp.name)
        self.portal = Portal()
        self.manifest = dict(files=[dict(message_id=7, file_id=f) for f in [1, 2, 3, 4]],
                             bot_id=42, portal="portal.invalid", max_file=4, max_batch=7,
                             batch="470e044e-d4bc-469f-84ad-67d452a85bb8")
        self.env = patch.dict(os.environ, {"B24_WEBHOOK_URL": "https://portal.invalid/rest/1/test/",
                                          "B24_BOT_TOKEN": "test-token"})
        self.env.start()
        self.addCleanup(self.env.stop)

    def test_limits_and_host(self):
        prepare(self.manifest, self.directory, self.portal)
        base = self.directory / ".orpheus/bitrix24" / self.manifest["batch"]
        results = json.loads((base / "manifest.json").read_text())
        self.assertEqual(["skipped" in x for x in results], [True, False, True, True])
        self.assertEqual(pathlib.Path(results[1]["path"]).read_bytes(), b"data")
        self.assertEqual(len(self.portal.downloads), 3)
        self.assertFalse((base / "7-1").exists())

    def test_https_origin(self):
        check_origin("https://PORTAL.invalid:443/file", "portal.invalid")
        check_origin("https://[::1]:443/rest/1/test/", "[::1]")
        check_origin("https://portal.invalid:8443/file", "portal.invalid:8443")
        for raw in ("http://portal.invalid/file", "https://portal.invalid:8443/file",
                    "https://portal.invalid:99999/file", "https://@portal.invalid/file"):
            with self.assertRaises(ValueError):
                check_origin(raw, "portal.invalid")

    def test_incomplete_download(self):
        self.manifest.update(files=[dict(message_id=7, file_id=2)], max_file=1000, max_batch=1000)
        self.portal.headers = {"Content-Length": "1000"}
        prepare(self.manifest, self.directory, self.portal)
        base = self.directory / ".orpheus/bitrix24" / self.manifest["batch"]
        result = json.loads((base / "manifest.json").read_text())[0]
        self.assertEqual(result["skipped"], "incomplete download")
        self.assertNotIn("path", result)
        self.assertFalse((base / "7-2").exists())

    def test_wrong_owner(self):
        self.portal.id = 43
        with self.assertRaises(ValueError):
            prepare(self.manifest, self.directory, self.portal)
        self.assertFalse(self.portal.downloads)

    def test_symlink(self):
        (self.directory / ".orpheus").symlink_to(self.directory)
        with self.assertRaises(ValueError):
            prepare(self.manifest, self.directory, self.portal)
        self.assertFalse(self.portal.downloads)

    def test_text_without_credentials(self):
        with patch.dict(os.environ, {}, clear=True):
            prepare({"files": []}, self.directory, None)
        self.assertFalse(list(self.directory.iterdir()))


class ImportTests(unittest.TestCase):
    def test_import_skips_oversized_files(self):
        from files import import_files
        manifest = dict(files=[dict(message_id=7, file_id=f) for f in range(1, 6)],
                        max_file=4, max_batch=5, batch="470e044e-d4bc-469f-84ad-67d452a85bb8")
        skip = (-1).to_bytes(8, "big", signed=True)
        frames = skip + (4).to_bytes(8, "big") + b"test" + skip + (1).to_bytes(8, "big") + b"x" + skip
        with tempfile.TemporaryDirectory() as root, redirect_stdout(io.StringIO()) as output:
            import_files(manifest, root, io.BytesIO(frames))
            path = pathlib.Path(root) / ".orpheus/bitrix24" / manifest["batch"]
            result = json.loads((path / "manifest.json").read_text())
            self.assertEqual(output.getvalue(), "OK\n")
            self.assertEqual([x["file_id"] for x in result if "skipped" in x], [1, 3, 5])
            self.assertEqual([pathlib.Path(x["path"]).read_bytes() for x in result if "path" in x],
                             [b"test", b"x"])
            self.assertFalse((path / "7-1").exists())

    def test_import_needs_complete_payload(self):
        from files import import_files
        manifest = dict(files=[dict(message_id=1, file_id=2)], max_file=5, max_batch=5,
                        batch="470e044e-d4bc-469f-84ad-67d452a85bb8")
        with tempfile.TemporaryDirectory() as root, redirect_stdout(io.StringIO()) as output:
            data = (4).to_bytes(8, "big") + b"test"
            path = pathlib.Path(root) / ".orpheus/bitrix24" / manifest["batch"]
            for broken in (b"", data[:-1], data + b"x", (6).to_bytes(8, "big"), b"\xff", b"\xff" * 7 + b"\xfe"):
                with self.assertRaises(ValueError):
                    import_files(manifest, root, io.BytesIO(broken))
                self.assertFalse((path / "manifest.json").exists())
            with patch("files.publish", side_effect=OSError), self.assertRaises(OSError):
                import_files(manifest, root, io.BytesIO(data))
            self.assertEqual(output.getvalue(), "")
            import_files(manifest, root, io.BytesIO(data))
            self.assertEqual(output.getvalue(), "OK\n")
            result = json.loads((path / "manifest.json").read_text())
            self.assertEqual(pathlib.Path(result[0]["path"]).read_bytes(), b"test")
