"""Private, disposable Bitrix24 and Orpheus HTTP fixtures for scripts/smoke.sh."""
import json
import ssl
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

session = str(uuid.uuid4())
run = str(uuid.uuid4())
message = str(uuid.uuid4())
state = {"posts": 0, "answers": 0, "committed": False, "replays": 0}
published = {}
bot_checks = 0
second_checks = 0


class Mock(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def send(self, data, status=200):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def do_GET(self):
        if self.path == "/state":
            return self.send(state)
        assert self.headers["Authorization"] == "Bearer mock-core"
        if self.path.startswith("/api/v1/profiles?"):
            return self.send({"items": [{"name": "default", "harness": "codex", "active": True,
                                         "account_active": True}], "next_cursor": None, "prev_cursor": None})
        if self.path.startswith("/api/v1/templates?"):
            return self.send({"items": [{"name": "codex", "harnesses": ["codex"], "active": True}],
                              "next_cursor": None, "prev_cursor": None})
        if self.path == f"/api/v1/sessions/{session}/runs/{run}":
            return self.send(dict(session_id=session, id=run, status="completed",
                                  usage=dict(total_tokens=90)))
        if "/events/stream" in self.path:
            assert "after=0" in self.path
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for index, phase in enumerate(["running", "completed"], start=1):
                job = dict(session_id=session, id=run, status=phase)
                if phase == "completed":
                    time.sleep(2.5)
                    job["final_message"] = dict(id=message, text="B24_OK")
                body = json.dumps(dict(id=str(index), type="run.updated", session_id=session, data=job))
                self.wfile.write(f"id: {index}\nevent: run.updated\ndata: {body}\n\n".encode())
                self.wfile.flush()
            self.wfile.write(b": keep-alive\n\n")
            return
        return self.send({}, 404)

    def do_POST(self):
        global bot_checks, second_checks
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/api/v1/sessions":
            assert self.headers["Authorization"] == "Bearer mock-core"
            assert self.headers["Idempotency-Key"] == data["input_fingerprint"]
            assert data["namespace"] == "bitrix24/assistant"
            assert data["allow_multiple_runs"] and "probe" in data["messages"][-1]["text"]
            assert "mock-bot" not in str(data) and "/rest/1/test/" not in str(data)
            assert "hooks" not in data["configuration"] and "env" not in data
            state["posts"] += 1
            return self.send({"session_id": session, "run_id": run, "message_id": message}, 202)

        assert self.path.startswith("/rest/1/test/imbot.v2.")
        if data["botId"] == 457:
            assert data["botToken"] == "second"
            if self.path.endswith("Bot.get"):
                # One preflight for the locked reload and one for the valid reload.
                second_checks += 1
                if second_checks > 2:
                    return self.send({"error": "BOT_NOT_FOUND"}, 400)
                return self.send({"result": {"bot": {"id": 457, "type": "bot", "eventMode": "fetch"}}})
            assert self.path.endswith("Event.get") and data["offset"] == 0
            return self.send({"result": {"events": [], "hasMore": False, "nextOffset": 0}})
        assert data["botId"] == 456
        if self.path.endswith("Bot.get"):
            if data.get("botToken") != "mock-bot":
                return self.send({"result": {"bot": {"id": 456, "type": "bot"}}})
            bot_checks += 1
            if bot_checks == 2:
                # First request from serve, after the one-shot validation.
                return self.send({"error": "TEMPORARY_FAILURE"}, 503)
            result = {"bot": {"id": 456, "type": "bot", "eventMode": "fetch"}}
        elif self.path.endswith("Event.get"):
            assert data["botToken"] == "mock-bot" and bot_checks >= 3
            if data["offset"] == 0 and data["limit"] > 50:
                return self.send({"error": "BITRIX_REST_V3_EXCEPTION_LIMITER_QUERYTIMELIMITEXCEPTION"}, 503)
            event = {"eventId": 15, "type": "ONIMBOTV2MESSAGEADD",
                     "data": {"bot": {"id": 456}, "user": {"id": 12, "bot": False},
                              "chat": {"id": 33, "type": "private", "dialogId": "12"},
                              "message": {"chatId": 33, "id": 10, "authorId": 12,
                                          "text": "probe", "params": []}}}
            assert data["offset"] in (0, 16)
            state["committed"] = data["offset"] == 16
            result = {"events": [] if state["committed"] else [event],
                      "hasMore": False, "nextOffset": 16}
        elif self.path.endswith("Chat.InputAction.notify"):
            assert data["dialogId"] == "12"
            result = {"result": True}
        elif self.path.endswith("Chat.Message.send"):
            assert data["botToken"] == "mock-bot"
            assert data["dialogId"] == "12" and data["fields"]["message"] == "B24_OK"
            delivery = data["fields"]["templateId"]
            identity = uuid.UUID(delivery)
            assert identity.version == 4 and str(identity) == delivery
            if delivery not in published:
                # The portal saved the message, but the client never got its ID.
                state["answers"] += 1
                published[delivery] = 17
                return self.send({"result": {}})
            state["replays"] += 1
            result = {"id": published[delivery]}
        else:
            return self.send({}, 404)
        self.send({"result": result})


server = ThreadingHTTPServer(("0.0.0.0", 8443), Mock)
tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
tls.load_cert_chain("/tmp/cert.pem", "/tmp/key.pem")
server.socket = tls.wrap_socket(server.socket, server_side=True)
threading.Thread(target=server.serve_forever, daemon=True).start()
ThreadingHTTPServer(("0.0.0.0", 8000), Mock).serve_forever()
