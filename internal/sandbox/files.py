"""Input hook. Only the run's before_run receives the file service secrets."""
import json
import os
import pathlib
import tempfile
import urllib.parse
import urllib.request
import uuid


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def check_origin(raw, portal):
    url = urllib.parse.urlsplit(raw)
    if url.scheme != "https" or not url.hostname or url.username is not None or url.netloc.endswith(":"):
        raise ValueError("invalid file origin")
    host = url.hostname
    if ":" in host:
        host = f"[{host}]"
    if url.port not in (None, 443):
        host += f":{url.port}"
    if host != portal:
        raise ValueError("unexpected file host")


def prepare(manifest, workspace, opener):
    if not manifest["files"]:
        return
    base = os.environ["B24_WEBHOOK_URL"].rstrip("/") + "/imbot.v2."
    check_origin(base, manifest["portal"])

    def call(method, **params):
        params.update(botId=manifest["bot_id"], botToken=os.environ["B24_BOT_TOKEN"])
        req = urllib.request.Request(base + method, json.dumps(params).encode(),
                                     {"Content-Type": "application/json"})
        with opener.open(req, timeout=15) as response:
            return json.loads(response.read(1024 * 1024))["result"]

    bot = call("Bot.get")["bot"]
    if bot["id"] != manifest["bot_id"] or bot.get("eventMode") != "fetch":
        raise ValueError("bot verification failed")

    path = pathlib.Path(workspace)
    # A previous agent can create symlinks in a reused workspace.
    for part in (".orpheus", "bitrix24", str(uuid.UUID(manifest["batch"]))):
        path = path / part
        path.mkdir(mode=0o700, exist_ok=True)
        if path.is_symlink() or not path.is_dir():
            raise ValueError("unsafe input directory")
    remaining = manifest["max_batch"]
    results = []
    for item in manifest["files"]:
        mid, fid = int(item["message_id"]), int(item["file_id"])
        result = {"message_id": mid, "file_id": fid}
        results.append(result)
        limit = min(remaining, manifest["max_file"])
        if limit <= 0:
            result["skipped"] = "batch limit exceeded"
            continue
        target = path / (str(mid) + "-" + str(fid))
        try:
            link = call("File.download", fileId=fid)["downloadUrl"]
            check_origin(link, manifest["portal"])
            with opener.open(link, timeout=20) as response:
                length = response.headers.get("Content-Length")
                if length is not None and int(length) > limit:
                    result["skipped"] = "file or batch limit exceeded"
                    continue
                data = response.read(limit + 1)
            if length is not None and len(data) != int(length):
                result["skipped"] = "incomplete download"
                continue
            if len(data) > limit:
                result["skipped"] = "file or batch limit exceeded"
                continue
            with tempfile.NamedTemporaryFile(dir=path, delete=False) as tmp:
                tmp.write(data)
            os.replace(tmp.name, target)
            remaining -= len(data)
            result["path"] = str(target)
        except Exception:
            result["skipped"] = "file unavailable"
    with tempfile.NamedTemporaryFile(dir=path, mode="w", delete=False) as tmp:
        json.dump(results, tmp)
    os.replace(tmp.name, path / "manifest.json")


if __name__ == "__main__":
    try:
        prepare(json.loads(os.environ["B24_INPUT_MANIFEST"]),
                os.environ["ORPHEUS_WORKSPACE_PATH"],
                urllib.request.build_opener(NoRedirect()))
    except Exception:
        raise SystemExit("Bitrix24: attachment preparation failed") from None
