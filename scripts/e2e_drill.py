#!/usr/bin/env python3
"""本次演练专用端到端实测（仅标准库；与 e2e_native.py 同构但参数严格对齐演练书）。

演练书逐条落地（64 MiB 样盘、32 MiB 分区、4 KiB 块）：

  D. 故障注入（副本只剩前 31 MiB）
     shift=1 MiB、搬完 300 块后自动暂停并停机；把 32 MiB 试读副本截断到 31 MiB，
     重启后：网页试读块 8191 必须失败、原始块下载必须失败；点“继续”续搬必须
     报校验/一致性失败（不能误报完成）。

  E. 关闭自动续搬（AUTO_RESUME=false）+ 完整副本
     用原卷重启应停在“已提交 300 块”位置、盘面不变；网页试读与原始块下载都返回
     搬迁前对应块的完整 4 KiB；点“继续”后搬完并显示校验通过；新址与搬迁前分区
     逐字节一致。

  F. 恢复期间再次强停
     续搬过程中二次 SIGKILL，下次启动仍回到同一 WAL 进度（已提交数不回退、不跳变）。

  G. 全程镜像之外持久文件峰值 <= 36 MiB（临时文件也计入；样盘镜像本身不计）。

用独立端口 PMD_PORT（默认 5010）与独立数据目录 PMD_DATA_DIR（默认 data-drill/），
不影响 scripts/e2e_native.py 的基线证据。任一断言失败退出码 1。
"""

from __future__ import annotations

import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import drill  # noqa: E402

DATA_DIR = Path(os.environ.get("PMD_DATA_DIR", str(ROOT / "data-drill")))
PORT = int(os.environ.get("PMD_PORT", "5010"))
BASE = f"http://127.0.0.1:{PORT}"
EVID = ROOT / "docs" / "evidence-drill"
EVID.mkdir(parents=True, exist_ok=True)
SERVER_PY = os.environ.get("PMD_SERVER_PYTHON", sys.executable)
EXTRA_PYTHONPATH = os.environ.get("PMD_PYTHONPATH", "")

BLOCK = drill.BLOCK_SIZE
PART_BLOCKS = drill.PART_BLOCKS
MiB = drill.MiB
SHIFT = 1
PAUSE_AFTER = 300
SNAP_TRUNC = 31 * MiB  # 故障：32 MiB 副本只剩前 31 MiB

checks: list[dict] = []
evidence: dict = {}


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def check(name: str, cond: bool, detail: str = "") -> bool:
    checks.append({"name": name, "ok": bool(cond), "detail": str(detail)[:500]})
    print(f"  [{'PASS' if cond else 'FAIL'}] {name}" + (f" — {detail}" if detail and not cond else ""), flush=True)
    return bool(cond)


def save_evidence(name: str, obj) -> None:
    (EVID / f"{name}.json").write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str))


def http(method: str, path: str, body=None, timeout: int = 30):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            try:
                return r.status, json.loads(raw.decode())
            except json.JSONDecodeError:
                return r.status, {"_raw": raw.decode(errors="replace")}
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            return e.code, json.loads(raw.decode())
        except json.JSONDecodeError:
            return e.code, {"_raw": raw.decode(errors="replace")}


def wait_health(timeout: float = 60.0) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            st, j = http("GET", "/api/health", timeout=3)
            if st == 200 and j.get("ok"):
                return True
        except Exception:
            pass
        time.sleep(0.25)
    return False


def wait_status(pred, timeout: float = 120.0, interval: float = 0.2):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            st, j = http("GET", "/api/status", timeout=10)
            if st == 200:
                last = j
                if pred(j):
                    return j
        except Exception:
            pass
        time.sleep(interval)
    return last


def port_open() -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(0.5)
    try:
        return s.connect_ex(("127.0.0.1", PORT)) == 0
    finally:
        s.close()


def wait_port_down(timeout: float = 15.0) -> bool:
    t0 = time.time()
    while time.time() - t0 < timeout:
        if not port_open():
            return True
        time.sleep(0.2)
    return not port_open()


def clean_data_dir() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    for p in DATA_DIR.iterdir():
        if p.is_file():
            p.unlink()


def start_server(log_name: str, auto_resume: bool, interval_ms: int = 0):
    env = os.environ.copy()
    env["DATA_DIR"] = str(DATA_DIR)
    env["PORT"] = str(PORT)
    env["AUTO_RESUME"] = "true" if auto_resume else "false"
    env["RESUME_INTERVAL_MS"] = str(interval_ms)
    if EXTRA_PYTHONPATH:
        env["PYTHONPATH"] = EXTRA_PYTHONPATH + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    logf = open(ROOT / "docs" / log_name, "wb")
    proc = subprocess.Popen(
        [SERVER_PY, str(ROOT / "app.py")],
        cwd=str(ROOT), env=env, stdout=logf, stderr=subprocess.STDOUT, start_new_session=True,
    )
    return proc, logf


def kill_server(proc, logf) -> None:
    if proc.poll() is None:
        proc.kill()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    try:
        logf.close()
    except Exception:
        pass


def host_block(path: Path, b: int) -> bytes:
    with open(path, "rb") as f:
        f.seek(b * BLOCK)
        data = f.read(BLOCK)
    return data


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def file_sha(path: Path) -> str:
    return drill.sha256_file(path)


def disk_sha() -> str:
    return file_sha(DATA_DIR / drill.DISK_NAME)


def region_sha(shift_mib: int) -> str:
    """宿主机独立计算：样盘新起址起 32 MiB 的 SHA-256。"""
    new_start = drill.PART_START + shift_mib * MiB
    h = hashlib.sha256()
    with open(DATA_DIR / drill.DISK_NAME, "rb") as f:
        f.seek(new_start)
        remaining = drill.PART_LEN
        while remaining:
            chunk = f.read(min(1 << 20, remaining))
            h.update(chunk)
            remaining -= len(chunk)
    return h.hexdigest()


def external_usage_bytes() -> int:
    """独立于应用采样器：统计 DATA_DIR 内除样盘镜像（含其 .tmp）外全部文件表观大小，
    临时文件同样计入。"""
    total = 0
    for p in DATA_DIR.rglob("*"):
        if not p.is_file():
            continue
        if p.name == drill.DISK_NAME or p.name.startswith(drill.DISK_NAME + "."):
            continue
        total += p.stat().st_size
    return total


# ---------------------------------------------------------------- D 故障注入
def scenario_d(holder: dict) -> None:
    log("=" * 72)
    log("场景 D：副本截断到 31 MiB 的故障注入（shift=1，300 块暂停后停机）")
    clean_data_dir()
    proc, logf = start_server("drill-d-server.log", auto_resume=False)
    holder["proc"], holder["logf"] = proc, logf
    if not wait_health(90):
        raise RuntimeError("D 首个服务启动失败")
    wait_status(lambda s: not s["bootstrapping"], timeout=120)

    st, j = http("POST", "/api/reset")
    check("D 重置环境成功", st == 200 and j.get("ok"), str(j)[:200])
    wait_status(lambda s: not s["bootstrapping"] and s["state"] == "ready", timeout=60)

    # 完整副本下先做一次健康试读基线（块 8191 完整 4 KiB）
    st0, j0 = http("GET", "/api/read?block=8191&shift=1")
    snap8191 = host_block(DATA_DIR / drill.SNAPSHOT_NAME, 8191)
    check("D 截断前块 #8191 试读正常且为完整 4KiB",
          st0 == 200 and j0.get("ok") and j0["read"]["sha256"] == sha256_bytes(snap8191))

    st, j = http("POST", "/api/migrate/start",
                 {"shift_mib": SHIFT, "interval_ms": 0, "auto_pause_after": PAUSE_AFTER})
    check("D 启动 shift=1 且自动暂停点=300", st == 200 and j.get("ok"), str(j)[:300])

    paused = wait_status(
        lambda s: s["state"] == "paused" and s.get("run") and s["run"]["committed_blocks"] >= PAUSE_AFTER,
        timeout=120)
    check("D 搬完 300 块后自动暂停", paused is not None and paused["state"] == "paused"
          and paused["run"]["committed_blocks"] == PAUSE_AFTER,
          f"state={paused and paused['state']} committed={paused and paused['run']['committed_blocks']}")
    save_evidence("D-paused-status", paused)

    # 停机（SIGKILL，等价 docker compose kill）
    log("D 暂停后强停服务…")
    kill_server(proc, logf)
    check("D 强停后端口关闭", wait_port_down(15))

    # —— 故障注入：把 32 MiB 副本截断到前 31 MiB ——
    snap = DATA_DIR / drill.SNAPSHOT_NAME
    full_size = snap.stat().st_size
    check("D 截断前副本为完整 32 MiB", full_size == drill.PART_LEN, str(full_size))
    with open(snap, "r+b") as f:
        f.truncate(SNAP_TRUNC)
    check("D 副本已截断到 31 MiB", snap.stat().st_size == SNAP_TRUNC, str(snap.stat().st_size))
    wal_before = (DATA_DIR / drill.WAL_NAME).stat().st_size

    # 重启（仍 AUTO_RESUME=false，停在 300 块进度）
    proc2, logf2 = start_server("drill-d-restart.log", auto_resume=False)
    holder["proc"], holder["logf"] = proc2, logf2
    check("D 截断后重启 /api/health 恢复", wait_health(60))
    rec = wait_status(lambda s: not s["bootstrapping"], timeout=60)
    check("D 重启后停在 paused（未自动续搬）", rec["state"] == "paused", rec["state"])
    check("D WAL 进度仍为已提交 300 块",
          rec.get("run") and rec["run"]["committed_blocks"] == PAUSE_AFTER,
          str(rec.get("run") and rec["run"]["committed_blocks"]))
    check("D 启动事件包含副本尺寸异常告警",
          any("尺寸异常" in e.get("msg", "") for e in rec.get("events", [])),
          json.dumps(rec.get("events", []), ensure_ascii=False)[:300])

    # —— 网页试读块 8191 必须失败（31 MiB 不含块 8191，偏移 33,550,336 >= 32,505,856）——
    st, j = http("GET", "/api/read?block=8191&shift=1")
    check("D 截断后网页试读块 #8191 失败（非 200/ok=false）",
          not (st == 200 and j.get("ok")) and "短读" in json.dumps(j, ensure_ascii=False),
          f"status={st} body={json.dumps(j, ensure_ascii=False)[:200]}")
    save_evidence("D-read-8191-truncated", {"http_status": st, "body": j})

    # —— 原始块下载也必须失败 ——
    try:
        req = urllib.request.Request(BASE + "/api/read/raw?block=8191", method="GET")
        with urllib.request.urlopen(req, timeout=15) as r:
            raw_status, raw_body = r.status, r.read()
    except urllib.error.HTTPError as e:
        raw_status, raw_body = e.code, e.read()
    check("D 截断后原始块下载 #8191 失败（HTTP 4xx，非 4KiB）",
          raw_status >= 400 and len(raw_body) != BLOCK,
          f"status={raw_status} len={len(raw_body)}")

    # 截断边界块：块 7935 是 31 MiB 内最后一个完整块（7936*4K==31MiB），仍可读
    st, j = http("GET", "/api/read?block=7935&shift=1")
    check("D 截断边界块 #7935（31MiB 内最后完整块）仍可读",
          st == 200 and j.get("ok") and j["read"]["sha256"] == sha256_bytes(host_block(snap, 7935)))
    # 截断区首块 7936 与块 8191 都在 31 MiB 之外，必须失败
    st, j = http("GET", "/api/read?block=7936&shift=1")
    check("D 截断区首块 #7936 试读失败",
          not (st == 200 and j.get("ok")) and "短读" in json.dumps(j, ensure_ascii=False),
          f"status={st}")
    st, j = http("GET", "/api/read?block=100&shift=1")
    check("D 截断后低块号 #100 仍可正常试读", st == 200 and j.get("ok")
          and j["read"]["sha256"] == sha256_bytes(host_block(snap, 100)))

    # —— 点“继续”：续搬必须报一致性/校验失败，不能误报完成 ——
    # 机制：截断区(块>=7936)恰都在已提交集合内，续搬跳过它们；未提交块都在完整的
    # 前 31 MiB，逐块核对可通过；但完成时新址 32 MiB 的 SHA 与被截断成 31 MiB 的
    # 副本 SHA 必然不一致 -> 完成校验失败、进入 error、不写 COMPLETE（即“误报校验失败”）。
    st, j = http("POST", "/api/migrate/resume")
    check("D 续搬请求被接受", st == 200 and j.get("ok"), str(j)[:200])
    final = wait_status(lambda s: s["state"] in ("error", "done"), timeout=120)
    err_text = (final or {}).get("error") or ""
    check("D 续搬进入 error 而非误报 done", final is not None and final["state"] == "error",
          f"state={final and final['state']}")
    check("D 错误为副本短读/校验不一致类失败",
          any(k in err_text for k in ("短读", "校验", "差异", "不一致", "SHA")),
          err_text)
    save_evidence("D-resume-error", final)
    rep = drill.replay_wal(DATA_DIR / drill.WAL_NAME)
    check("D 失败后 WAL 无 COMPLETE（未误报完成）", rep.complete is None)
    check("D 失败后 WAL 未被截断/清空（仍保留原进度）",
          (DATA_DIR / drill.WAL_NAME).stat().st_size >= wal_before)

    kill_server(holder["proc"], holder["logf"])
    check("D 故障场景结束端口关闭", wait_port_down(15))


# ---------------------------------------------------------------- E 完整副本 + AUTO_RESUME=false
def scenario_e(holder: dict) -> None:
    log("=" * 72)
    log("场景 E：完整副本 + AUTO_RESUME=false，停在 300 块、盘面不变、续搬完成")
    clean_data_dir()
    proc, logf = start_server("drill-e-server.log", auto_resume=False)
    holder["proc"], holder["logf"] = proc, logf
    check("E 服务启动", wait_health(90))
    wait_status(lambda s: not s["bootstrapping"], timeout=120)

    http("POST", "/api/reset")
    wait_status(lambda s: not s["bootstrapping"] and s["state"] == "ready", timeout=60)
    st, j = http("POST", "/api/migrate/start",
                 {"shift_mib": SHIFT, "interval_ms": 0, "auto_pause_after": PAUSE_AFTER})
    check("E 启动 shift=1 自动暂停 300", st == 200 and j.get("ok"), str(j)[:200])
    wait_status(lambda s: s["state"] == "paused" and s.get("run")
                and s["run"]["committed_blocks"] >= PAUSE_AFTER, timeout=120)

    # 停机，用原卷（完整副本 + 同 WAL + 同样盘）重启，AUTO_RESUME=false
    log("E 暂停后强停，再以 AUTO_RESUME=false 重启…")
    kill_server(proc, logf)
    wait_port_down(15)
    disk_hash_1 = disk_sha()
    wal_size_1 = (DATA_DIR / drill.WAL_NAME).stat().st_size

    proc2, logf2 = start_server("drill-e-restart.log", auto_resume=False)
    holder["proc"], holder["logf"] = proc2, logf2
    check("E 重启后健康", wait_health(60))
    rec = wait_status(lambda s: not s["bootstrapping"], timeout=60)
    check("E 重启后停在 paused（自动续搬关闭）", rec["state"] == "paused", rec["state"])
    check("E 恢复到已提交 300 块位置",
          rec.get("run") and rec["run"]["committed_blocks"] == PAUSE_AFTER,
          str(rec.get("run") and rec["run"]["committed_blocks"]))
    check("E 恢复信息记录在案", bool(rec.get("recovery")), str(rec.get("recovery"))[:200])
    save_evidence("E-recovered-paused", rec)

    # 盘面不变：暂停空闲期连续两次整盘 SHA 一致，且与重启前一致
    time.sleep(1.0)
    disk_hash_2 = disk_sha()
    time.sleep(1.0)
    disk_hash_3 = disk_sha()
    check("E 暂停空闲期盘面逐字节不变（重启前==重启后两次采样）",
          disk_hash_1 == disk_hash_2 == disk_hash_3,
          f"{disk_hash_1[:12]} / {disk_hash_2[:12]} / {disk_hash_3[:12]}")
    check("E 暂停空闲期 WAL 不增长",
          (DATA_DIR / drill.WAL_NAME).stat().st_size == wal_size_1)

    # 网页试读 + 原始块下载都返回搬迁前完整 4KiB（含原址已被覆盖的高块号 8191）
    snap_path = DATA_DIR / drill.SNAPSHOT_NAME
    for b in (0, 100, 7935, 7936, 8191):
        st, j = http("GET", f"/api/read?block={b}&shift=1")
        expect = host_block(snap_path, b)
        ok_api = st == 200 and j.get("ok") and j["read"]["sha256"] == sha256_bytes(expect)
        check(f"E 试读块 #{b} 返回搬迁前完整 4KiB", ok_api, f"status={st}")
        try:
            req = urllib.request.Request(BASE + f"/api/read/raw?block={b}", method="GET")
            with urllib.request.urlopen(req, timeout=15) as r:
                raw = r.read()
                raw_status = r.status
        except urllib.error.HTTPError as e:
            raw, raw_status = e.read(), e.code
        check(f"E 原始块下载 #{b} 逐字节相同（4096B）",
              raw_status == 200 and raw == expect and len(raw) == BLOCK,
              f"status={raw_status} len={len(raw)}")

    # 块 8191 旧槽已被覆盖但试读仍旧（页面标记语义）
    st, j = http("GET", "/api/read?block=8191&shift=1")
    r = j["read"]
    check("E #8191 旧槽已覆盖而试读仍为搬迁前内容（标记 old_slot=false）",
          r["old_slot_matches_original"] is False
          and r["new_slot"]["new_slot_matches_original"] is True
          and r["new_slot"]["block_committed_in_wal"] is True,
          json.dumps({"old": r["old_slot_matches_original"], "new": r["new_slot"]}, ensure_ascii=False))

    # 点“继续” -> 搬完并校验通过
    st, j = http("POST", "/api/migrate/resume")
    check("E 点击继续成功", st == 200 and j.get("ok"), str(j)[:200])
    done = wait_status(lambda s: s["state"] in ("done", "error"), timeout=180)
    check("E 续搬后到达 done 且校验通过", done is not None and done["state"] == "done"
          and done.get("result", {}).get("match") is True,
          f"state={done and done['state']} err={done and done.get('error')}")
    save_evidence("E-final-status", done)
    res = done["result"]
    check("E shift=1：新起址 9 MiB，腾出 [8,9) 1 MiB",
          res["new_start_mib"] == 9 and res["freed_mib"] == 1 and res["freed_bytes"] == MiB, str(res)[:200])
    check("E 8192 块全部提交、累计写入 32 MiB",
          done["run"]["committed_blocks"] == PART_BLOCKS
          and done["run"]["write_bytes_total"] == drill.PART_LEN)

    # 宿主机独立逐字节核对：新址 32 MiB == 搬迁前分区副本
    check("E 新址与搬迁前分区逐字节一致（独立 SHA-256）",
          region_sha(SHIFT) == file_sha(snap_path))
    rep = drill.replay_wal(DATA_DIR / drill.WAL_NAME)
    check("E WAL 含 COMPLETE 且 match=true", rep.complete is not None
          and rep.complete.get("match") is True and len(rep.commits) == PART_BLOCKS)


# ---------------------------------------------------------------- F 恢复中二次强停
def scenario_f(holder: dict) -> None:
    log("=" * 72)
    log("场景 F：恢复续搬过程中再次强停，下次启动回到同一 WAL 进度")
    clean_data_dir()
    # 第一段：自动续搬关闭，先制造 300 块暂停态并停机
    proc, logf = start_server("drill-f-server.log", auto_resume=False)
    holder["proc"], holder["logf"] = proc, logf
    check("F 服务启动", wait_health(90))
    wait_status(lambda s: not s["bootstrapping"], timeout=120)
    http("POST", "/api/reset")
    wait_status(lambda s: not s["bootstrapping"] and s["state"] == "ready", timeout=60)
    http("POST", "/api/migrate/start",
         {"shift_mib": SHIFT, "interval_ms": 0, "auto_pause_after": PAUSE_AFTER})
    wait_status(lambda s: s["state"] == "paused" and s.get("run")
                and s["run"]["committed_blocks"] >= PAUSE_AFTER, timeout=120)
    kill_server(proc, logf)
    wait_port_down(15)

    # 第二段：以慢速自动续搬重启，搬到中途二次强停
    proc2, logf2 = start_server("drill-f-restart1.log", auto_resume=True, interval_ms=20)
    holder["proc"], holder["logf"] = proc2, logf2
    check("F 重启(自动续搬)健康", wait_health(60))
    mid = wait_status(
        lambda s: s.get("run") and s["run"]["committed_blocks"] >= PAUSE_AFTER + 400
        and s["state"] == "running", timeout=120)
    check("F 续搬越过 300 块到达 ~700 块", mid is not None
          and mid["run"]["committed_blocks"] >= PAUSE_AFTER + 400,
          str(mid and mid["run"]["committed_blocks"]))
    committed_at_kill = mid["run"]["committed_blocks"]
    save_evidence("F-before-second-kill", {"committed": committed_at_kill})
    log(f"F 二次强停，当时已提交 {committed_at_kill} 块…")
    kill_server(proc2, logf2)
    wait_port_down(15)
    wal_commits = len(drill.replay_wal(DATA_DIR / drill.WAL_NAME).commits)

    # 第三段：再次重启（关闭自动续搬），应回到与 WAL 完全相同的进度
    proc3, logf3 = start_server("drill-f-restart2.log", auto_resume=False)
    holder["proc"], holder["logf"] = proc3, logf3
    check("F 第二次重启健康", wait_health(60))
    rec = wait_status(lambda s: not s["bootstrapping"], timeout=60)
    check("F 二次重启后停在 paused", rec["state"] == "paused", rec["state"])
    now_committed = rec.get("run", {}).get("committed_blocks")
    check("F 恢复进度 == 二次强停时 WAL 提交数（同一进度，不回退不跳变）",
          now_committed == wal_commits and now_committed >= committed_at_kill,
          f"status={now_committed} wal={wal_commits} at_kill={committed_at_kill}")
    save_evidence("F-after-second-kill-recovery", rec)

    # 再点继续，跑到完成并校验通过（证明可重复恢复、最终一致）
    http("POST", "/api/migrate/resume")
    done = wait_status(lambda s: s["state"] in ("done", "error"), timeout=180)
    check("F 再次续搬最终 done 且 match=true", done is not None and done["state"] == "done"
          and done["result"]["match"] is True, str(done and done.get("error")))
    check("F 新址逐字节一致",
          region_sha(SHIFT) == file_sha(DATA_DIR / drill.SNAPSHOT_NAME))


# ---------------------------------------------------------------- G 占用预算
def scenario_g() -> None:
    log("=" * 72)
    log("场景 G：镜像之外持久文件峰值 <= 36 MiB（含临时文件）")
    st, j = http("GET", "/api/status")
    fp = st == 200 and j.get("footprint") or {}
    peak = max(fp.get("peak_apparent", 0), fp.get("peak_allocated", 0))
    check("G 应用采样峰值 <= 36 MiB", peak <= drill.EXTERNAL_LIMIT_BYTES,
          f"peak={peak} limit={drill.EXTERNAL_LIMIT_BYTES}")
    check("G within_limit 标志为真", fp.get("within_limit") is True, str(fp.get("within_limit")))
    # 独立口径复核当前 DATA_DIR（临时文件计入；样盘镜像及其 .tmp 不计）
    cur = external_usage_bytes()
    check("G 独立统计当前镜像外占用 <= 36 MiB", cur <= drill.EXTERNAL_LIMIT_BYTES,
          f"current={cur} ({cur / MiB:.3f} MiB)")
    # 预算构成：32 MiB 副本 + WAL（约 1 MiB）+ 少量 JSON，不应出现第二个 32MiB 级文件
    big = [p.name for p in DATA_DIR.rglob("*") if p.is_file()
           and p.name != drill.DISK_NAME and not p.name.startswith(drill.DISK_NAME + ".")
           and p.stat().st_size > drill.PART_LEN]
    check("G 镜像外无超过 32 MiB 的额外文件（无整盘二级副本）", not big, str(big))
    evidence["G_peak_apparent"] = fp.get("peak_apparent")
    evidence["G_peak_allocated"] = fp.get("peak_allocated")
    evidence["G_current_independent_bytes"] = cur
    save_evidence("G-footprint", fp)


def main() -> int:
    if port_open():
        print(f"端口 {PORT} 已被占用，请先释放", flush=True)
        return 2
    holder: dict = {}
    failed = []
    try:
        for name, fn in (("D", scenario_d), ("E", scenario_e), ("F", scenario_f)):
            try:
                fn(holder)
            except Exception as exc:
                failed.append(name)
                import traceback
                traceback.print_exc()
                check(f"场景 {name} 无异常", False, repr(exc))
            finally:
                if holder.get("proc") and holder["proc"].poll() is None:
                    kill_server(holder["proc"], holder.get("logf"))
                    try:
                        os.killpg(os.getpgid(holder["proc"].pid), signal.SIGKILL)
                    except Exception:
                        pass
        try:
            # G 复用 F 完成态的服务读数；若服务已不在则拉起一个只读实例
            if not port_open():
                proc, logf = start_server("drill-g-server.log", auto_resume=False)
                holder["proc"], holder["logf"] = proc, logf
                wait_health(60)
            scenario_g()
        except Exception as exc:
            failed.append("G")
            import traceback
            traceback.print_exc()
            check("场景 G 无异常", False, repr(exc))
    finally:
        if holder.get("proc") and holder["proc"].poll() is None:
            kill_server(holder["proc"], holder.get("logf"))
            try:
                os.killpg(os.getpgid(holder["proc"].pid), signal.SIGKILL)
            except Exception:
                pass

    passed = sum(1 for c in checks if c["ok"])
    total = len(checks)
    summary = {
        "total_checks": total, "passed": passed, "failed": total - passed,
        "failed_scenarios": failed, "checks": checks, "metrics": evidence,
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    (EVID / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2))
    log("=" * 72)
    log(f"演练实测断言：{passed} 通过 / {total - passed} 失败；证据目录 {EVID.relative_to(ROOT)}/")
    if total - passed:
        for c in checks:
            if not c["ok"]:
                log(f"  - {c['name']} :: {c['detail']}")
    return 1 if (total - passed) or failed else 0


if __name__ == "__main__":
    sys.exit(main())
