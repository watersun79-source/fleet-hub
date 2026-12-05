#!/usr/bin/env python3
"""install_oracle.py — 오라클 1·2호기에 상태 푸셔를 심고 크론을 건다.

  python3 deploy/install_oracle.py 132.145.127.123 h1 oracle-1 https://pickle-fleet-hub.<sub>.workers.dev 2
  마지막 인자 = 크론 분 오프셋(호기끼리 겹치지 않게 h1=2, h2=4)

하는 일(호기당):
  · ~/pickle-memory/tools/fleet_push.py 설치
  · ~/.fleet-hub-token (chmod 600) 설치 — 작업공간 .hub-token 과 같은 값
  · crontab 에 '# pickle-fleet-hub' 블록 한 줄 추가(기존 크론은 그대로 둔다)
  · 1회 즉시 실행해 실제 응답 확인
"""
from __future__ import annotations

import base64
import sys
from pathlib import Path

import paramiko

ROOT = Path(__file__).resolve().parent.parent
KEY = "/workspace/recovery/oracle-ssh/ssh-key-2026-12-02.key"
PUSHER = (ROOT / "deploy" / "fleet_push.py").read_text()
TOKEN = (ROOT / ".hub-token").read_text().strip()


def run(c: paramiko.SSHClient, cmd: str, timeout=120):
    i, o, e = c.exec_command(cmd, timeout=timeout)
    out = o.read().decode(errors="replace")
    err = e.read().decode(errors="replace")
    code = o.channel.recv_exit_status()
    return code, out, err


def main() -> int:
    if len(sys.argv) < 5:
        print(__doc__)
        return 2
    host, node_id, role, hub_url = sys.argv[1:5]
    offset = int(sys.argv[5]) if len(sys.argv) > 5 else 2

    key = paramiko.RSAKey.from_private_key_file(KEY)
    c = paramiko.SSHClient()
    c.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    c.connect(host, username="ubuntu", pkey=key, timeout=30, banner_timeout=30, auth_timeout=30)

    try:
        b64 = base64.b64encode(PUSHER.encode()).decode()
        run(c, "mkdir -p ~/pickle-memory/tools")
        code, out, err = run(c, f"echo {b64} | base64 -d > ~/pickle-memory/tools/fleet_push.py && chmod 755 ~/pickle-memory/tools/fleet_push.py && ls -l ~/pickle-memory/tools/fleet_push.py")
        print("pusher:", out.strip(), err.strip())

        run(c, f"printf '%s' '{TOKEN}' > ~/.fleet-hub-token && chmod 600 ~/.fleet-hub-token")
        code, out, err = run(c, "ls -l ~/.fleet-hub-token")
        print("token:", out.strip())

        cron_line = (
            f"{offset}-59/5 * * * * HUB_URL={hub_url} /usr/bin/python3 "
            f"$HOME/pickle-memory/tools/fleet_push.py --id {node_id} --role {role} "
            f">> $HOME/fleet-push.log 2>&1"
        )
        cmd = (
            "crontab -l 2>/dev/null | sed '/# pickle-fleet-hub/,+1d' > /tmp/ct.$$; "
            'grep -q "fleet_push.py" /tmp/ct.$$ || true; '
            f"printf '%s\\n%s\\n' '# pickle-fleet-hub' '{cron_line}' >> /tmp/ct.$$; "
            "crontab /tmp/ct.$$ && crontab -l | sed -n '/pickle-fleet-hub/,+1p'"
        )
        code, out, err = run(c, cmd)
        print("cron:", out.strip(), err.strip())

        code, out, err = run(c, f"HUB_URL={hub_url} /usr/bin/python3 ~/pickle-memory/tools/fleet_push.py --id {node_id} --role {role} --dry-run")
        print("payload 미리보기:\n" + out.strip())
        code, out, err = run(c, f"HUB_URL={hub_url} /usr/bin/python3 ~/pickle-memory/tools/fleet_push.py --id {node_id} --role {role}")
        print("1회 실행:", out.strip(), err.strip(), "exit", code)
        return code
    finally:
        c.close()


if __name__ == "__main__":
    sys.exit(main())
