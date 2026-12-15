#!/usr/bin/env python3
"""cf_deploy.py 오프라인 시험 — Cloudflare API 를 흉내 내고 올리는 바인딩만 본다.

  python3 deploy/test_cf_deploy.py

2026-12-06 14:30~14:55 KST 사이 재배포에서 RENDER_URL 이 빈 값으로 덮여 Render 깨우기가 16시간 멈췄다
(`/last-tick` render.since_last_s 59,100). 다시 배포해도 지금 값이 유지되는지 확인한다.
"""
from __future__ import annotations

import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("cf_deploy", HERE / "cf_deploy.py")
cfd = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cfd)

TOML_URL = "https://pickle-fleet-view.onrender.com"


class FakeApi:
    def __init__(self, live_bindings=None, settings_status=200, tag=None):
        self.live = live_bindings
        self.tag = tag
        self.settings_status = settings_status
        self.calls = []

    def __call__(self, method, path, token, body=None, ctype="application/json", raw=None):
        self.calls.append((method, path, body, raw))
        if path == "/accounts":
            return 200, {"success": True, "result": [{"id": "acc", "name": "n"}]}
        if path.endswith("/workers/subdomain") and method == "GET":
            return 200, {"result": {"subdomain": "sub"}}
        if "storage/kv/namespaces" in path:
            return 200, {"result": [{"title": "FLEET_KV", "id": "kv1"}]}
        if path.endswith("/workers/scripts") and method == "GET":
            return 200, {"success": True, "result": [{"id": cfd.NAME, "migration_tag": self.tag}] if self.tag is not None else []}
        if path.endswith("/settings") and method == "GET":
            if self.live is None:
                return 404, {"success": False, "errors": [{"message": "not found"}]}
            return self.settings_status, {"success": True, "result": {"bindings": self.live}}
        return 200, {"success": True, "result": {}}

    def metadata(self) -> dict:
        raw = [c[3] for c in self.calls if c[0] == "PUT" and c[1].endswith(f"/scripts/{cfd.NAME}")][0]
        meta = raw.split(b'name="metadata"')[1].split(b"\r\n\r\n", 1)[1].split(b"\r\n--", 1)[0]
        return json.loads(meta)

    def uploaded(self) -> dict:
        return {b["name"]: b for b in self.metadata()["bindings"]}

    def secret_puts(self) -> int:
        return sum(1 for c in self.calls if c[1].endswith("/secrets"))


class CfDeployVars(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.saved = (cfd.call, cfd.ROOT, cfd.TOKEN_FILE, sys.argv, dict(os.environ))
        cfd.ROOT = Path(self.tmp.name)              # deployed.json 은 임시 폴더에
        cfd.TOKEN_FILE = Path(self.tmp.name) / "no-token"
        os.environ["CF_API_TOKEN"] = "dummy"
        for k in ("RENDER_URL", "LLM_DAILY_CAP", "CF_ACCOUNT_ID"):
            os.environ.pop(k, None)

    def tearDown(self):
        cfd.call, cfd.ROOT, cfd.TOKEN_FILE, sys.argv, env = self.saved
        os.environ.clear()
        os.environ.update(env)
        self.tmp.cleanup()

    def deploy(self, api, *argv):
        cfd.call = api
        sys.argv = ["cf_deploy.py", "--code-only", *argv]
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = cfd.main()
        return rc, out.getvalue() + err.getvalue()

    def test_redeploy_keeps_live_render_url(self):
        api = FakeApi([{"type": "plain_text", "name": "RENDER_URL", "text": "https://live.example"},
                       {"type": "plain_text", "name": "LLM_DAILY_CAP", "text": "12"},
                       {"type": "secret_text", "name": "HUB_TOKEN"}])
        rc, out = self.deploy(api)
        b = api.uploaded()
        self.assertEqual(rc, 0, out)
        self.assertEqual(b["RENDER_URL"]["text"], "https://live.example")
        self.assertEqual(b["LLM_DAILY_CAP"]["text"], "12")
        self.assertIn("기존 값 유지", out)
        self.assertEqual(api.secret_puts(), 0)       # --code-only 는 시크릿을 건드리지 않는다

    def test_empty_live_value_falls_back_to_wrangler_toml(self):
        # 지금 라이브 상태 — 14:30~14:55 KST 사이 재배포가 RENDER_URL 을 "" 로 덮어 둔 그대로
        api = FakeApi([{"type": "plain_text", "name": "RENDER_URL", "text": ""}])
        rc, out = self.deploy(api)
        b = api.uploaded()
        self.assertEqual(rc, 0, out)
        self.assertEqual(b["RENDER_URL"]["text"], TOML_URL)
        self.assertEqual(b["LLM_DAILY_CAP"]["text"], "30")
        self.assertIn("wrangler.toml", out)

    def test_first_deploy_without_settings_uses_wrangler_toml(self):
        api = FakeApi(None)
        rc, out = self.deploy(api)
        self.assertEqual(rc, 0, out)
        self.assertEqual(api.uploaded()["RENDER_URL"]["text"], TOML_URL)

    def test_explicit_values_win_and_off_disables(self):
        live = [{"type": "plain_text", "name": "RENDER_URL", "text": "https://live.example"}]
        api = FakeApi(live)
        rc, _ = self.deploy(api, "--render-url", "https://given.example", "--llm-daily-cap", "5")
        self.assertEqual(rc, 0)
        self.assertEqual(api.uploaded()["RENDER_URL"]["text"], "https://given.example")
        self.assertEqual(api.uploaded()["LLM_DAILY_CAP"]["text"], "5")
        api = FakeApi(live)
        rc, out = self.deploy(api, "--render-url", "off")
        self.assertEqual(rc, 0)
        self.assertEqual(api.uploaded()["RENDER_URL"]["text"], "")
        self.assertIn("Render 깨우기 꺼짐", out)

    def test_env_var_counts_as_explicit_but_empty_env_does_not(self):
        os.environ["RENDER_URL"] = ""
        api = FakeApi([{"type": "plain_text", "name": "RENDER_URL", "text": "https://live.example"}])
        self.deploy(api)
        self.assertEqual(api.uploaded()["RENDER_URL"]["text"], "https://live.example")
        os.environ["RENDER_URL"] = "https://env.example"
        api = FakeApi([{"type": "plain_text", "name": "RENDER_URL", "text": "https://live.example"}])
        self.deploy(api)
        self.assertEqual(api.uploaded()["RENDER_URL"]["text"], "https://env.example")

    def test_non_https_render_url_is_refused_before_upload(self):
        api = FakeApi([])
        rc, out = self.deploy(api, "--render-url", "http://plain.example")
        self.assertEqual(rc, 2)
        self.assertFalse([c for c in api.calls if c[0] == "PUT" and c[1].endswith(f"/scripts/{cfd.NAME}")])

    def test_bindings_keep_kv_ai_and_secrets(self):
        api = FakeApi([])
        self.deploy(api)
        b = api.uploaded()
        self.assertEqual(b["FLEET_KV"]["namespace_id"], "kv1")
        self.assertEqual(b["AI"]["type"], "ai")
        cron = [c for c in api.calls if c[1].endswith("/schedules")][0][2]
        self.assertEqual(cron, [{"cron": "*/10 * * * *"}])


    def test_relay_durable_object_binding_and_first_migration(self):
        api = FakeApi([])  # 스크립트 목록에 아직 이주 태그가 없다
        self.deploy(api)
        b = api.uploaded()
        self.assertEqual(b["RELAY"], {"type": "durable_object_namespace", "name": "RELAY", "class_name": "BrowserRelay"})
        self.assertEqual(b["EVENTS"], {"type": "durable_object_namespace", "name": "EVENTS", "class_name": "FleetEventHub"})
        # T29 — 첫 배포면 두 클래스를 한 이주로 만든다
        self.assertEqual(api.metadata()["migrations"],
                         {"new_tag": "v2-events", "new_sqlite_classes": ["BrowserRelay", "FleetEventHub"]})

    def test_relay_migration_only_once_and_chains_old_tag(self):
        api = FakeApi([], tag="v1-relay")   # 중계 DO 는 있고 실시간 DO 는 아직
        self.deploy(api)
        self.assertEqual(api.metadata()["migrations"],
                         {"new_tag": "v2-events", "old_tag": "v1-relay", "new_sqlite_classes": ["FleetEventHub"]})
        self.assertIn("RELAY", api.uploaded())
        self.assertIn("EVENTS", api.uploaded())
        api = FakeApi([], tag="v2-events")  # 둘 다 적용됨 — 이주 없음
        self.deploy(api)
        self.assertNotIn("migrations", api.metadata())
        api = FakeApi([], tag="v0")
        self.deploy(api)
        self.assertEqual(api.metadata()["migrations"]["old_tag"], "v0")
        self.assertEqual(api.metadata()["migrations"]["new_sqlite_classes"], ["FleetEventHub"])

    def test_no_relay_flag(self):
        api = FakeApi([])
        self.deploy(api, "--no-relay")
        self.assertNotIn("RELAY", api.uploaded())
        self.assertNotIn("migrations", api.metadata())


if __name__ == "__main__":
    unittest.main(verbosity=1)
