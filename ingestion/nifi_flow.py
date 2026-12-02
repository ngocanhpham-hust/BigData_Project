#!/usr/bin/env python3
"""Dựng (hoặc cập nhật) luồng NiFi lấy nến phút từ API công khai vào Kafka.

Luồng: GenerateFlowFile (danh sách mã) -> SplitText -> ExtractText -> UpdateAttribute
(cửa sổ thời gian) -> InvokeHTTP -> ExecuteScript (mảng t/o/h/l/c/v thành từng nến JSON)
-> PublishKafka. Chạy lại script khi luồng đã tồn tại sẽ cập nhật tại chỗ, không xóa gì.

Cần: NiFi mở ở NIFI_URL (mặc định https://127.0.0.1:8443, ví dụ bằng
`bash scripts/open-ui.sh`), biến môi trường NIFI_PASSWORD (và NIFI_USER nếu khác admin).
Chỉ dùng thư viện chuẩn.

  python3 ingestion/nifi_flow.py apply [--start]   tạo hoặc cập nhật, tùy chọn bật luôn
  python3 ingestion/nifi_flow.py start | stop      bật hoặc tắt cả nhóm
  python3 ingestion/nifi_flow.py status            xem trạng thái và số liệu từng processor
  python3 ingestion/nifi_flow.py url               in đường dẫn mở NiFi sao cho thấy đủ cả luồng (tự phóng vừa khung)
"""
import argparse
import json
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

BASE = os.getenv("NIFI_URL", "https://127.0.0.1:8443").rstrip("/") + "/nifi-api"
GROUP = os.getenv("NIFI_GROUP", "real-minute-quotes")
SYMBOLS = os.getenv("SYMBOLS", "FPT,HPG,SSI,VCB,VNM").split(",")
WINDOW = int(os.getenv("WINDOW_SECONDS", "900"))
PERIOD = os.getenv("PERIOD", "600 sec")
TOPIC = os.getenv("KAFKA_TOPIC", "stock-quotes-real")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-service:9092")
API = os.getenv("API_URL", "https://dchart-api.vndirect.com.vn/dchart/history")
USER_AGENT = os.getenv("HTTP_USER_AGENT", "lakehouse-stock-analytics-demo/1.0 (student project, low volume)")
VERSION = "1.28.1"
CTX = ssl._create_unverified_context()  # NiFi dùng chứng chỉ tự ký trong demo

GROOVY = r"""import groovy.json.*
import org.apache.nifi.processor.io.StreamCallback
def ff = session.get()
if (!ff) return
def sym = ff.getAttribute('symbol')
def n = 0
try {
  ff = session.write(ff, { inS, outS ->
    def j = new JsonSlurper().parse(inS)
    def sb = new StringBuilder()
    if (j.s == 'ok') {
      def tz = TimeZone.getTimeZone('Asia/Ho_Chi_Minh')
      j.t.eachWithIndex { t, i ->
        def row = [symbol: sym, ts: new Date(((Number) t).longValue() * 1000L).format('yyyy-MM-dd HH:mm:ss', tz),
                   open: j.o[i], high: j.h[i], low: j.l[i], close: j.c[i], volume: j.v[i], source: 'vndirect-dchart']
        sb.append(JsonOutput.toJson(row)).append('\n'); n++
      }
    } else if (j.s != 'no_data') {
      throw new Exception('api status ' + j.s)
    }
    outS.write(sb.toString().getBytes('UTF-8'))
  } as StreamCallback)
  if (n == 0) { session.remove(ff); return }
  ff = session.putAttribute(ff, 'bars', String.valueOf(n))
  session.transfer(ff, REL_SUCCESS)
} catch (Exception e) {
  ff = session.putAttribute(ff, 'convert.error', e.getMessage())
  session.transfer(ff, REL_FAILURE)
}
"""

FUNNEL_POS = (700, 640)  # dưới publish-kafka, nằm trong vùng của luồng để mức phóng vừa khung đủ lớn
LEGACY_NAMES = {"time-window": "time-window-5d"}  # tên cũ ở các luồng dựng bằng bản đầu
STD = "org.apache.nifi.processors.standard."
# (tên, loại, bundle, x, y, thuộc tính, quan hệ tự hủy, lịch)
SPEC = [
    ("symbols", STD + "GenerateFlowFile", "nifi-standard-nar", 0, 0,
     {"generate-ff-custom-text": "\n".join(SYMBOLS), "File Size": "0B"}, [],
     {"schedulingPeriod": PERIOD, "schedulingStrategy": "TIMER_DRIVEN"}),
    ("one-symbol-per-flowfile", STD + "SplitText", "nifi-standard-nar", 560, 0,
     {"Line Split Count": "1", "Header Line Count": "0", "Remove Trailing Newlines": "true"},
     ["failure", "original"], None),
    ("read-symbol", STD + "ExtractText", "nifi-standard-nar", 1120, 0,
     {"symbol": r"(\w+)"}, ["unmatched"], None),
    ("time-window", "org.apache.nifi.processors.attributes.UpdateAttribute", "nifi-update-attribute-nar", 1680, 0,
     {"to": "${now():toNumber():divide(1000)}",
      "from": "${now():toNumber():divide(1000):minus(%d)}" % WINDOW}, [], None),
    ("vndirect-dchart-1m", STD + "InvokeHTTP", "nifi-standard-nar", 1680, 380,
     {"HTTP Method": "GET", "Remote URL": API + "?resolution=1&symbol=${symbol}&from=${from}&to=${to}",
      "Connection Timeout": "30 secs", "Read Timeout": "60 secs", "Useragent": USER_AGENT},
     ["Failure", "No Retry", "Original", "Retry"], None),
    ("to-ndjson-bars", "org.apache.nifi.processors.script.ExecuteScript", "nifi-scripting-nar", 1120, 380,
     {"Script Engine": "Groovy", "Script Body": GROOVY}, [], None),
    ("publish-kafka", "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6", "nifi-kafka-2-6-nar", 560, 380,
     {"bootstrap.servers": BOOTSTRAP, "topic": TOPIC, "acks": "all", "kafka-key": "${symbol}",
      "message-demarcator": "\n", "use-transactions": "false"}, ["success"], None),
]
EDGES = [("symbols", "one-symbol-per-flowfile", "success"), ("one-symbol-per-flowfile", "read-symbol", "splits"),
         ("read-symbol", "time-window", "matched"), ("time-window", "vndirect-dchart-1m", "success"),
         ("vndirect-dchart-1m", "to-ndjson-bars", "Response"), ("to-ndjson-bars", "publish-kafka", "success")]


def call(method, path, data=None, token=None, form=False):
    headers, body = {}, None
    if token:
        headers["Authorization"] = "Bearer " + token
    if data is not None:
        if form:
            body = urllib.parse.urlencode(data).encode()
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        else:
            body = json.dumps(data).encode()
            headers["Content-Type"] = "application/json"
    try:
        req = urllib.request.Request(BASE + path, data=body, headers=headers, method=method)
        return urllib.request.urlopen(req, context=CTX, timeout=90).read().decode()
    except urllib.error.HTTPError as e:
        sys.exit(f"HTTP {e.code} {method} {path}: {e.read().decode()[:300]}")
    except urllib.error.URLError as e:
        sys.exit(f"Không kết nối được NiFi tại {BASE}: {e.reason}. Chạy `bash scripts/open-ui.sh` trước.")


def login():
    password = os.getenv("NIFI_PASSWORD")
    if not password:
        sys.exit("Đặt NIFI_PASSWORD (mật khẩu trong Secret nifi-login).")
    return call("POST", "/access/token", {"username": os.getenv("NIFI_USER", "admin"), "password": password}, form=True)


def find_group(token):
    root = json.loads(call("GET", "/flow/process-groups/root", token=token))["processGroupFlow"]
    for g in root["flow"]["processGroups"]:
        if g["component"]["name"] == GROUP:
            return g["id"]
    return None, root["id"]


def processors(token, group):
    flow = json.loads(call("GET", f"/process-groups/{group}/processors", token=token))
    return {p["component"]["name"]: p for p in flow["processors"]}


def set_group_state(token, group, state):
    call("PUT", f"/flow/process-groups/{group}", {"id": group, "state": state}, token)


def wait_stopped(token, group):
    for _ in range(30):
        busy = [p for p in processors(token, group).values() if p["status"]["aggregateSnapshot"]["activeThreadCount"]]
        if not busy:
            return
        time.sleep(1)


def apply(token, start):
    found = find_group(token)
    if isinstance(found, tuple):
        root = found[1]
        group = json.loads(call("POST", f"/process-groups/{root}/process-groups", {
            "revision": {"version": 0},
            "component": {"name": GROUP, "position": {"x": 100, "y": 100}}}, token))["id"]
        print(f"đã tạo nhóm {GROUP}")
        existing = {}
    else:
        group = found
        set_group_state(token, group, "STOPPED")
        wait_stopped(token, group)
        existing = processors(token, group)
        print(f"nhóm {GROUP} đã có, cập nhật tại chỗ")
    ids = {}
    for name, typ, nar, x, y, props, term, sched in SPEC:
        cfg = {"properties": props, "autoTerminatedRelationships": term}
        if sched:
            cfg.update(sched)
        old = name if name in existing else LEGACY_NAMES.get(name)
        if old in existing:
            p = existing[old]
            ids[name] = p["id"]
            call("PUT", f"/processors/{p['id']}", {"revision": p["revision"],
                                                   "component": {"id": p["id"], "name": name, "position": {"x": x, "y": y}, "config": cfg}}, token)
        else:
            comp = {"name": name, "type": typ, "bundle": {"group": "org.apache.nifi", "artifact": nar, "version": VERSION},
                    "position": {"x": x, "y": y}, "config": cfg}
            ids[name] = json.loads(call("POST", f"/process-groups/{group}/processors",
                                        {"revision": {"version": 0}, "component": comp}, token))["id"]
        print("  ok", name)
    if not existing:
        funnel = json.loads(call("POST", f"/process-groups/{group}/funnels", {
            "revision": {"version": 0}, "component": {"position": {"x": FUNNEL_POS[0], "y": FUNNEL_POS[1]}}}, token))["id"]

        def connect(src, dst, rel, dst_type="PROCESSOR"):
            call("POST", f"/process-groups/{group}/connections", {"revision": {"version": 0}, "component": {
                "source": {"id": src, "groupId": group, "type": "PROCESSOR"},
                "destination": {"id": dst, "groupId": group, "type": dst_type},
                "selectedRelationships": [rel]}}, token)
        for a, b, rel in EDGES:
            connect(ids[a], ids[b], rel)
        connect(ids["to-ndjson-bars"], funnel, "failure", "FUNNEL")
        connect(ids["publish-kafka"], funnel, "failure", "FUNNEL")
    if existing:  # luồng cũ: dời funnel về bố cục mới
        for f in json.loads(call("GET", f"/process-groups/{group}/funnels", token=token))["funnels"]:
            call("PUT", f"/funnels/{f['id']}", {"revision": f["revision"], "component": {
                "id": f["id"], "position": {"x": FUNNEL_POS[0], "y": FUNNEL_POS[1]}}}, token)
    bad = [n for n, i in ids.items()
           if json.loads(call("GET", f"/processors/{i}", token=token))["component"]["validationStatus"] != "VALID"]
    if bad:
        sys.exit(f"Processor chưa hợp lệ: {bad}")
    print("tất cả processor hợp lệ")
    if start:
        set_group_state(token, group, "RUNNING")
        print("đã bật luồng")
    return group


def status(token):
    found = find_group(token)
    if isinstance(found, tuple):
        sys.exit(f"Chưa có nhóm {GROUP}. Chạy `apply` trước.")
    for name, p in processors(token, found).items():
        s = p["status"]["aggregateSnapshot"]
        print(f"{name:26} {p['component']['state']:8} in={s['flowFilesIn']} out={s['flowFilesOut']}")


def view_url(token):
    found = find_group(token)
    if isinstance(found, tuple):
        sys.exit(f"Chưa có nhóm {GROUP}. Chạy `apply` trước.")
    ids = [p["id"] for p in processors(token, found).values()]
    ids += [f["id"] for f in json.loads(call("GET", f"/process-groups/{found}/funnels", token=token))["funnels"]]
    root = BASE.rsplit("/nifi-api", 1)[0]
    return f"{root}/nifi/?processGroupId={found}&componentIds={','.join(ids)}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=["apply", "start", "stop", "status", "url"])
    parser.add_argument("--start", action="store_true", help="bật luồng sau khi apply")
    args = parser.parse_args()
    token = login()
    if args.command == "apply":
        apply(token, args.start)
    elif args.command == "status":
        status(token)
    elif args.command == "url":
        print(view_url(token))
    else:
        found = find_group(token)
        if isinstance(found, tuple):
            sys.exit(f"Chưa có nhóm {GROUP}.")
        set_group_state(token, found, "RUNNING" if args.command == "start" else "STOPPED")
        print("đã", "bật" if args.command == "start" else "tắt", GROUP)


if __name__ == "__main__":
    main()
