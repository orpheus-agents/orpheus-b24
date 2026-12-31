"""Input hook. Only the run's before_run receives the file service secrets."""
import json
import os
import pathlib
import sys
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


def input_directory(workspace, manifest):
    path = pathlib.Path(workspace)
    # A previous agent can create symlinks in a reused workspace.
    for part in (".orpheus", "bitrix24", str(uuid.UUID(manifest["batch"]))):
        path = path / part
        path.mkdir(mode=0o700, exist_ok=True)
        if path.is_symlink() or not path.is_dir():
            raise ValueError("unsafe input directory")
    return path


def import_files(manifest, workspace, stream):
    path = input_directory(workspace, manifest)
    remaining = manifest["max_batch"]
    results = []
    for item in manifest["files"]:
        mid, fid = int(item["message_id"]), int(item["file_id"])
        header = stream.read(8)
        if len(header) != 8:
            raise ValueError("incomplete input header")
        size = int.from_bytes(header, "big", signed=True)
        if size == -1:
            reason = "file or batch limit exceeded" if remaining else "batch limit exceeded"
            results.append(dict(message_id=mid, file_id=fid, skipped=reason))
            continue
        if size < 0 or size > min(remaining, manifest["max_file"]):
            raise ValueError("invalid input size")
        data = stream.read(size)
        if len(data) != size:
            raise ValueError("incomplete input")
        results.append(save_file(path, mid, fid, data))
        remaining -= size
    if stream.read(1):
        raise ValueError("unexpected input")
    publish(path, results)
    print("OK", flush=True)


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

    path = input_directory(workspace, manifest)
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
            result.update(save_file(path, mid, fid, data))
            remaining -= len(data)
        except Exception:
            result["skipped"] = "file unavailable"
    publish(path, results)


def save_file(path, mid, fid, data):
    target = path / f"{mid}-{fid}"
    with tempfile.NamedTemporaryFile(dir=path, delete=False) as tmp:
        tmp.write(data)
    os.replace(tmp.name, target)
    return dict(message_id=mid, file_id=fid, path=str(target))


def publish(path, results):
    with tempfile.NamedTemporaryFile(dir=path, mode="w", delete=False) as tmp:
        json.dump(results, tmp)
    os.replace(tmp.name, path / "manifest.json")


if __name__ == "__main__":
    try:
        request = json.loads(os.environ["B24_INPUT_MANIFEST"])
        root = os.environ["ORPHEUS_WORKSPACE_PATH"]
        if sys.argv[1:] == ["import"]:
            import_files(request, root, sys.stdin.buffer)
        else:
            prepare(request, root, urllib.request.build_opener(NoRedirect()))
    except Exception:
        raise SystemExit("Bitrix24: attachment preparation failed") from None
