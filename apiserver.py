#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SnapDeploy 云桥服务端 v2.2 —— 非 WebSocket 双通道 mux（参考 Render/InstaBox 架构）

v2.2 核心修复（501 毒化事件）：
  根因实锤：所有"提前 return 不读请求 body"的路径（409/413/401/404/healthz 等）
  都会在 keep-alive 上游连接里残留 body 字节；下一个请求被 Python http.server 解析成
  "Unsupported method ('AAAA…')" → 501，网关把它配给后续请求 → 客户端误判隧道坏。
  修复：handle_one_request 层预读全部 CL body（≤64MB），大 body 标记 close 不复用，
  chunked 非 /tun/up 路径预排空。另增 GET/PUT /tun/up/ 备用上行 + /tun/echo 回显探针
  + /tun/status mux 生命周期事件。

免费档无 WebSocket（平台网关 403），改用一对 chunked 长连接承载 mux 协议：
  POST /tun/up/<link>  长上行：chunked body，每条消息 [2B len BE][muxframe]
  GET  /tun/dn/<link>  长下行：chunked 响应，每条消息 [2B len BE][muxframe] + 6 秒心跳
muxframe 与原协议逐字兼容：[4B sid BE][1B flag][2B len BE][payload]
  flag 0=DATA 2=CLOSE；sid=0 flag=1 = KEEPALIVE 控制帧（双向忽略）
限制（实测边缘防御）：全局同时仅 1 对隧道（新连接顶替旧对）；mux 帧 payload ≤ 65500

其他路径（原 v1.0 全部保留）：
  /api/...   下载任务 API（curl/aria2/python 引擎）
  /up/       网页上传    /dav/  WebDAV 最小实现    /files/  文件区
  /          控制台静态页（index.html）              /healthz 健康检查
  POST /tun/sleep   断开全部隧道进入空闲（Basic 认证），平台 15 分钟后自动休眠

认证：Basic dav / $DAV_PASS（默认 dav2026）
环境变量：PORT、DAV_PASS、BRIDGE_DATA（默认 /tmp/bridge-data）
"""

import base64, gc, hashlib, html, io, json, os, queue, re, select, shutil, socket, socketserver, ssl, struct, subprocess, sys, tempfile, threading, time, traceback, urllib.error, urllib.parse, urllib.request, zipfile, zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get('PORT', '8080'))
LISTEN = ('0.0.0.0', PORT)
BASE_DIR = os.environ.get('BRIDGE_DATA') or os.path.join(tempfile.gettempdir(), 'bridge-data')
DL_DIR = os.path.join(BASE_DIR, 'files')
TRASH_DIR = os.path.join(DL_DIR, 'trash')
DAV_DIR = os.path.join(BASE_DIR, 'dav')
LOG_DIR = os.path.join(BASE_DIR, 'dllogs')
HISTORY_FILE = os.path.join(BASE_DIR, 'history.json')
GH_API = 'https://api.github.com'
USER = 'dav'
MAX_RUNNING = 3
MAX_TASKS = 50
MAX_HISTORY = 500
MAX_STREAMS = 32
IDLE_STREAM_KILL = 900
MAX_MUX_PAYLOAD = 65500
PRE_READ_MAX = 64 * 1048576      # CL body 预读上限（与 /up/ 64MB 限制一致）
MAX_CHUNKED_DRAIN = 64 * 1048576  # 非 /tun/up 的 chunked body 排空上限

# ---- 看门狗（v2.7）：180 秒无客户端心跳 -> 调平台 stop 停容器，节约计费时长 ----
WD_SECS = int(os.environ.get('BRIDGE_WD_SECS', '180'))  # 测试可用 BRIDGE_WD_SECS 覆盖
WD = {'last': time.time(), 'key': None, 'cid': None, 'armed': False, 'stopping': False}
WD_LOCK = threading.Lock()


def wd_touch():
    """任何客户端认证流量（dn/up/echo/keepalive）刷新心跳时间戳"""
    with WD_LOCK:
        WD['last'] = time.time()


def wd_arm(key, cid):
    """客户端 keepalive 上报 API key 与容器 ID，看门狗就绪（无上报则不启用，回落平台 15 分钟机制）"""
    with WD_LOCK:
        WD['key'] = (key or '').strip() or None
        WD['cid'] = (cid or '').strip() or None
        WD['armed'] = bool(WD['key'] and WD['cid'])
        WD['last'] = time.time()


def watchdog_loop():
    while True:
        time.sleep(15)
        try:
            with WD_LOCK:
                if not WD['armed'] or WD['stopping']:
                    continue
                idle = time.time() - WD['last']
                key, cid = WD['key'], WD['cid']
            if idle <= WD_SECS:
                continue
            print('[watchdog] %.0fs no client heartbeat (> %ds) -> requesting platform STOP' % (idle, WD_SECS), flush=True)
            with WD_LOCK:
                WD['stopping'] = True
            try:
                req = urllib.request.Request(
                    'https://snapdeploy.dev/api/mobile/containers/%s/stop' % cid,
                    data=b'{}', method='POST',
                    headers={'X-API-Key': key, 'Content-Type': 'application/json',
                             'User-Agent': 'bridge-watchdog/2.7'})
                r = urllib.request.urlopen(req, timeout=20)
                print('[watchdog] stop API => %s %s' % (r.status, r.read(120).decode('utf-8', 'replace')), flush=True)
            except Exception as e:
                print('[watchdog] stop API failed (%s) -> retry next cycle' % e, flush=True)
                with WD_LOCK:
                    WD['stopping'] = False
        except Exception as e:
            print('[watchdog] loop error: %s' % e, flush=True)

# ---- 自更新（免部署配额改代码）----
APP_DIR = os.path.dirname(os.path.abspath(__file__))
APP_MAIN = os.path.abspath(__file__)
UPDATE_MAX_ZIP = 32 * 1048576
UPDATE_MAX_FILE = 16 * 1048576
UPDATE_OK_EXT = ('.py', '.html', '.css', '.js', '.json', '.sh', '.txt', '.md', '.pem')
PROCESS_START = time.time()
RE_REPO = re.compile(r'^[\w.-]+/[\w.-]{1,100}$')

threading.stack_size(512 * 1024)

os.makedirs(DL_DIR, exist_ok=True)
os.makedirs(TRASH_DIR, exist_ok=True)
os.makedirs(DAV_DIR, exist_ok=True)
os.makedirs(LOG_DIR, exist_ok=True)

TASKS = {}
HISTORY = []
LOCK = threading.Lock()
TUNS = []                 # 活跃 MuxLink（最多 1 个）
TUNS_LOCK = threading.Lock()
STREAM_COUNT = [0]
MUX_EVENTS = []           # mux 生命周期事件（诊断用，最多留 30 条）
MUX_EVENTS_LOCK = threading.Lock()


def mux_log(event, link, reason=''):
    with MUX_EVENTS_LOCK:
        MUX_EVENTS.append({'t': time.time(), 'event': event, 'link': link, 'reason': reason})
        if len(MUX_EVENTS) > 30:
            del MUX_EVENTS[:len(MUX_EVENTS) - 30]


def _free_port():
    s = socket.socket()
    s.bind(('127.0.0.1', 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _preflight_main(new_path):
    """起子进程实测新主程序能否启动：绑定预检端口并响应 /healthz 200。
    返回 (ok, 日志尾部) —— 这一步挡住"新代码启动即崩"的最致命更新事故。"""
    port = _free_port()
    pfdata = os.path.join(tempfile.gettempdir(), 'pf-bridge-%s-%s' % (os.getpid(), int(time.time())))
    env = dict(os.environ, PORT=str(port), BRIDGE_DATA=pfdata)
    try:
        proc = subprocess.Popen([sys.executable, new_path], env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    except Exception as e:
        return False, ['spawn failed: %r' % e]
    deadline = time.time() + 8
    ok = False
    while time.time() < deadline and proc.poll() is None:
        try:
            c = socket.create_connection(('127.0.0.1', port), timeout=1.0)
            c.sendall(b'GET /healthz HTTP/1.0\r\n\r\n')
            c.settimeout(2)
            buf = c.recv(4096)
            c.close()
            if buf.startswith(b'HTTP/') and b' 200 ' in buf.split(b'\r\n', 1)[0]:
                ok = True
                break
        except OSError:
            time.sleep(0.4)
    out = b''
    try:
        if proc.poll() is None:
            proc.kill()
        out = proc.communicate(timeout=3)[0] or b''
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
    tail = [l for l in out.decode('utf-8', 'replace').strip().splitlines() if l.strip()][-5:]
    shutil.rmtree(pfdata, ignore_errors=True)
    return ok, tail


def _write_app_file(name, data):
    """写 App 目录文件，旧文件备份 .bak1；原子替换。返回备份文件名或 None"""
    dst = os.path.join(APP_DIR, name)
    bak = dst + '.bak1'
    if os.path.exists(dst):
        shutil.copyfile(dst, bak)
    tmp = dst + '.tmp-%s' % os.getpid()
    with open(tmp, 'wb') as f:
        f.write(data)
    os.replace(tmp, dst)
    return os.path.basename(bak) if os.path.exists(bak) else None


def _execv_restart():
    """原地重载磁盘代码：POSIX（容器）上 execv 替换进程映像，PID 不变，
    平台视角进程从未退出。socket 是 CLOEXEC 的，随 exec 自动关闭并由新进程重绑。
    注意：绝不能在 execv 前手动关监听 socket——serve_forever 的 selector 会炸，
    主线程先死，execv 就永远不会执行（Windows 实验实锤）。"""
    os.execv(sys.executable, [sys.executable, APP_MAIN])

ROOT_PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'index.html')


def dav_pass():
    return os.environ.get('DAV_PASS', 'dav2026')


def check_auth(header):
    if not header or not header.startswith('Basic '):
        return False
    try:
        raw = base64.b64decode(header[6:].strip()).decode('utf-8')
    except Exception:
        return False
    u, _, p = raw.partition(':')
    return u == USER and p == dav_pass()


def safe_name(name):
    name = os.path.basename((name or '').strip())
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', '_', name).strip('. ')
    return name[:150]


def unique_path(dirp, name):
    if not name:
        name = 'dl-%d.bin' % int(time.time())
    cand = os.path.join(dirp, name)
    if not os.path.exists(cand):
        return cand
    root, ext = os.path.splitext(name)
    i = 1
    while True:
        cand = os.path.join(dirp, '%s-%d%s' % (root, i, ext))
        if not os.path.exists(cand):
            return cand
        i += 1


def load_history():
    global HISTORY
    try:
        with open(HISTORY_FILE, 'r', encoding='utf-8') as f:
            HISTORY = json.load(f)
    except Exception:
        HISTORY = []


def save_history():
    try:
        with open(HISTORY_FILE, 'w', encoding='utf-8') as f:
            json.dump(HISTORY, f, ensure_ascii=False)
    except Exception:
        pass


def append_history(t):
    size = 0
    try:
        size = os.path.getsize(t['path'])
    except OSError:
        pass
    HISTORY.insert(0, {'hid': '%d-%s' % (int(time.time()), os.urandom(2).hex()),
                       'filename': t['filename'], 'url': t['url'],
                       'engine': t['engine'], 'size': size,
                       'started': t['started'],
                       'ended': t['ended'] or time.time(),
                       'status': t['status']})
    del HISTORY[MAX_HISTORY:]
    save_history()


def filename_from_url(url):
    p = urllib.parse.urlparse(url)
    return safe_name(os.path.basename(urllib.parse.unquote(p.path)))


PY_DL_CODE = (
    "import sys, urllib.request\n"
    "path, url = sys.argv[1], sys.argv[2]\n"
    "req = urllib.request.Request(url, headers={'User-Agent': 'bridge-downloader/1.0'})\n"
    "n = 0\n"
    "with urllib.request.urlopen(req, timeout=60) as r, open(path, 'wb') as f:\n"
    "    while True:\n"
    "        chunk = r.read(1 << 16)\n"
    "        if not chunk:\n"
    "            break\n"
    "        f.write(chunk)\n"
    "        n += len(chunk)\n"
    "print('DONE %d bytes' % n, flush=True)\n"
)


def new_task(url, engine, filename):
    tid = '%d-%s' % (int(time.time()), os.urandom(3).hex())
    path = unique_path(DL_DIR, filename)
    logf = os.path.join(LOG_DIR, tid + '.log')
    if engine == 'aria2' and shutil.which('aria2c'):
        cmd = ['aria2c', '-x', '16', '-s', '16', '-k', '1M',
               '--file-allocation=none', '--console-log-level=warn',
               '--summary-interval=5', '--allow-overwrite=true',
               '--auto-file-renaming=false', '--max-tries=5',
               '--retry-wait=3', '--timeout=30',
               '-d', os.path.dirname(path), '-o', os.path.basename(path), url]
    elif engine == 'curl' and shutil.which('curl'):
        cmd = ['curl', '-L', '--fail', '--retry', '3', '--retry-delay', '2',
               '--connect-timeout', '20', '--max-time', '7200',
               '-o', path, url]
    else:
        engine = 'python'
        cmd = [sys.executable, '-c', PY_DL_CODE, path, url]
    lf = open(logf, 'w')
    proc = subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT,
                            stdin=subprocess.DEVNULL)
    t = {'id': tid, 'url': url, 'engine': engine,
         'filename': os.path.basename(path), 'path': path, 'log': logf,
         'proc': proc, 'status': 'running', 'started': time.time(),
         'ended': None, 'ret': None, 'err': ''}
    with LOCK:
        TASKS[tid] = t
        if len(TASKS) > MAX_TASKS:
            finished = sorted([k for k, v in TASKS.items() if v['status'] != 'running'],
                              key=lambda k: TASKS[k]['started'])
            for k in finished[:len(TASKS) - MAX_TASKS]:
                TASKS.pop(k, None)
    return t


def reap(t):
    if t['status'] == 'running':
        rc = t['proc'].poll()
        if rc is not None:
            t['ret'] = rc
            t['ended'] = time.time()
            try:
                with open(t['log'], 'r', errors='replace') as f:
                    tail = f.read()[-600:].strip()
            except Exception:
                tail = ''
            if rc == 0 and os.path.exists(t['path']):
                t['status'] = 'done'
            else:
                t['status'] = 'error'
                t['err'] = tail or ('exit code %s' % rc)
                try:
                    os.remove(t['path'] + '.aria2')
                except OSError:
                    pass
            append_history(t)
    return t


def list_dir(dirp):
    out = []
    try:
        for n in sorted(os.listdir(dirp)):
            if n.startswith('.'):
                continue
            p = os.path.join(dirp, n)
            if os.path.isdir(p):
                continue
            try:
                st = os.stat(p)
                out.append({'name': n, 'size': st.st_size, 'mtime': int(st.st_mtime)})
            except OSError:
                pass
    except OSError:
        pass
    return out


def do_trash(name):
    src = os.path.join(DL_DIR, safe_name(name))
    if not os.path.isfile(src):
        return False, '文件不存在'
    dst = unique_path(TRASH_DIR, os.path.basename(src))
    os.rename(src, dst)
    return True, os.path.basename(dst)


def do_delete(dirp, name):
    p = os.path.join(dirp, safe_name(name))
    if not os.path.isfile(p):
        return False, '文件不存在'
    os.remove(p)
    try:
        os.remove(p + '.aria2')
    except OSError:
        pass
    return True, ''


def gh_get(path, token):
    req = urllib.request.Request(GH_API + path, headers={
        'User-Agent': 'dl-console/1.0',
        'Accept': 'application/vnd.github+json',
    })
    if token:
        req.add_header('Authorization', 'Bearer ' + token)
    try:
        with urllib.request.urlopen(req, timeout=25) as r:
            return r.status, json.loads(r.read().decode('utf-8'))
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode('utf-8'))
        except Exception:
            body = {}
        msg = body.get('message', '') if isinstance(body, dict) else ''
        return e.code, msg
    except Exception as e:
        return 0, str(e)


def _is_private_ip(ip):
    if ip.startswith('127.') or ip.startswith('10.') or ip.startswith('192.168.'):
        return True
    if ip.startswith('169.254.') or ip == '0.0.0.0':
        return True
    if ip.startswith('172.'):
        try:
            second = int(ip.split('.')[1])
            if 16 <= second <= 31:
                return True
        except ValueError:
            pass
    return False


""" ---------- 双通道 mux：一对 chunked 长连接承载全部逻辑流 ---------- """

MAX_HEAD = 65536

# v2.6 DNS 缓存：同 host 短窗内只解析一次（图片站几十个流并发建连时避免重复同步 DNS）
DNS_CACHE = {}
DNS_TTL = 60.0
_dns_lock = threading.Lock()
_UP_BEAT = [0]   # v2.6：up 批计数（每 20 批打一行节拍日志，验证自适应攒批节奏）


def _resolve(host):
    now = time.time()
    with _dns_lock:
        hit = DNS_CACHE.get(host)
        if hit and now - hit[1] < DNS_TTL:
            return hit[0]
    ip = socket.gethostbyname(host)
    with _dns_lock:
        DNS_CACHE[host] = (ip, now)
    return ip


class TStream(object):
    """一条浏览器逻辑连接（复用共享通道对）。首个数据即代理请求。"""

    def __init__(self, conn, sid):
        self.conn = conn
        self.sid = sid
        self.pending = bytearray()
        self.started = False
        self.alive = True
        self.up = None
        self.q = queue.Queue()
        self.last = time.time()

    def feed(self, data):
        if not self.alive:
            return
        self.last = time.time()
        if self.started:
            self.q.put(bytes(data))
            return
        self.pending += data
        if b'\r\n\r\n' in self.pending[:MAX_HEAD]:
            # v2.6 异步建连：拆头同步（保序），建连/DNS 丢独立线程，
            # 消除同连接批次间的队头阻塞（图片站几十个新流并行建连）
            head, _, rest = bytes(self.pending).partition(b'\r\n\r\n')
            self.pending = bytearray()
            self.started = True
            if rest:
                self.q.put(bytes(rest))
            threading.Thread(target=self._begin_with_head, args=(head,), daemon=True).start()
        elif len(self.pending) > MAX_HEAD:
            self.conn._mux(self.sid, 0,
                           b'HTTP/1.1 431 Request Header Fields Too Large\r\n'
                           b'Content-Length: 0\r\nConnection: close\r\n\r\n')
            self._end()

    def _allowed(self, host, port):
        if not host or host.lower() == 'localhost' or host.endswith('.local'):
            return False
        if not (1 <= port <= 65535):
            return False
        try:
            ip = _resolve(host)
        except OSError:
            return False
        return not _is_private_ip(ip)

    def _begin_with_head(self, head):
        lines = head.decode('latin-1').split('\r\n')
        parts = lines[0].split()
        if len(parts) < 3:
            self._reply_simple(400, 'Bad Request')
            return
        method, target = parts[0].upper(), parts[1]
        if method == 'CONNECT':
            host, port = target, 443
            if ':' in target:
                host, _, ps = target.rpartition(':')
                if ps.isdigit():
                    port = int(ps)
            if not self._allowed(host, port):
                self._reply_simple(403, 'Forbidden')
                return
            try:
                self.up = socket.create_connection((host, port), timeout=25)
            except OSError:
                self._reply_simple(502, 'Bad Gateway')
                return
            self.conn._mux(self.sid, 0, b'HTTP/1.1 200 Connection established\r\n\r\n')
        elif target.lower().startswith('http://'):
            u = urllib.parse.urlsplit(target)
            host = u.hostname or ''
            port = u.port or 80
            if not self._allowed(host, port):
                self._reply_simple(403, 'Forbidden')
                return
            hdrs = []
            has_host = False
            for ln in lines[1:]:
                low = ln.lower()
                if low.startswith('proxy-connection:') or low.startswith('proxy-authorization:') \
                        or low.startswith('connection:') or low.startswith('keep-alive:'):
                    continue
                if low.startswith('host:'):
                    has_host = True
                hdrs.append(ln)
            if not has_host:
                hdrs.insert(0, 'Host: %s' % u.netloc)
            path = urllib.parse.urlunsplit(('', '', u.path, u.query, u.fragment)) or '/'
            req = ('%s %s HTTP/1.1\r\n' % (method, path)).encode('latin-1') \
                  + ('\r\n'.join(hdrs) + '\r\n').encode('latin-1') \
                  + b'Connection: close\r\n\r\n'
            try:
                self.up = socket.create_connection((host, port), timeout=25)
            except OSError:
                self._reply_simple(502, 'Bad Gateway')
                return
            self.up.sendall(req)
        else:
            self._reply_simple(400, 'Bad Request')
            return
        self.started = True
        threading.Thread(target=self._up_reader, daemon=True).start()
        threading.Thread(target=self._q_drain, daemon=True).start()

    def _reply_simple(self, code, text):
        self.conn._mux(self.sid, 0,
                       ('HTTP/1.1 %d %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
                        % (code, text)).encode('latin-1'))
        self._end()

    def _up_reader(self):
        try:
            while self.alive:
                data = self.up.recv(MAX_MUX_PAYLOAD)
                if not data:
                    break
                self.last = time.time()
                self.conn._mux(self.sid, 0, data)
        except OSError:
            pass
        self._end()

    def _q_drain(self):
        while self.alive:
            try:
                item = self.q.get(timeout=1)
            except queue.Empty:
                continue
            try:
                self.up.sendall(item)
            except OSError:
                self._end()
                return

    def _end(self):
        if not self.alive:
            return
        self.alive = False
        if self.up is not None:
            try:
                self.up.close()
            except OSError:
                pass
        self.conn._drop(self.sid)

    def _server_close(self):
        if not self.alive:
            return
        self.alive = False
        if self.up is not None:
            try:
                self.up.close()
            except OSError:
                pass


class MuxLink(object):
    """一对 chunked 长连接（up 上行 + dn 下行）承载的 mux 通道。
    muxframe: [4B sid BE][1B flag][2B len BE][payload]（与原 WS 协议逐字兼容）
    chunked 消息: [2B len BE][muxframe]
    """

    def __init__(self, link_id):
        self.link = link_id
        self.wlock = threading.Lock()
        self.slock = threading.Lock()
        self.streams = {}
        self.dn = None            # H handler（dn 写端）
        self.dn_gen = 0           # dn 写端换代计数（轮换接管时 +1，旧心跳线程据此退出）
        self.alive = True
        self.last = time.time()
        self.created = time.time()
        self.beats = 0
        with TUNS_LOCK:
            for old in list(TUNS):
                if old is not self:
                    old.shutdown('replaced')
            TUNS.append(self)
        mux_log('created', link_id)
        print('MUX link=%s established' % link_id, flush=True)

    def bind_dn(self, handler):
        """换写端（原子，wlock 保护）。返回新代际号；旧心跳线程发现代际过期后退出。
        不杀流——流/会话全部保留，客户端轮换 dn 时浏览器连接无感。"""
        with self.wlock:
            self.dn = handler
            self.dn_gen += 1
            return self.dn_gen

    def _send_chunk(self, msg):
        with self.wlock:
            if self.dn is None:
                raise OSError('dn not ready')
            self.dn.write_chunk(msg)

    def _mux(self, sid, flag, payload):
        if not self.alive:
            return
        frame = struct.pack('>IBH', sid, flag, len(payload)) + payload
        msg = struct.pack('>H', len(frame)) + frame
        try:
            self._send_chunk(msg)
        except (OSError, ValueError):
            self.shutdown('dn write failed')

    def feed_up(self, data):
        """上行一条 chunked 消息 payload（muxframe）"""
        self.last = time.time()
        if len(data) < 7:
            return
        sid, flag, ln = struct.unpack('>IBH', data[:7])
        if sid == 0 and flag == 1:
            return                      # KEEPALIVE 控制帧
        if len(data) < 7 + ln:
            return
        payload = data[7:7 + ln]
        if flag == 2:
            with self.slock:
                st = self.streams.pop(sid, None)
            if st is not None:
                st._server_close()
            return
        with self.slock:
            st = self.streams.get(sid)
            if st is None:
                if len(self.streams) >= MAX_STREAMS:
                    self._mux(sid, 2, b'')
                    return
                st = TStream(self, sid)
                self.streams[sid] = st
                STREAM_COUNT[0] += 1
        st.feed(payload)

    def _drop(self, sid):
        with self.slock:
            st = self.streams.pop(sid, None)
        if st is not None:
            STREAM_COUNT[0] -= 1
        self._mux(sid, 2, b'')

    def shutdown(self, reason=''):
        if not self.alive:
            return
        self.alive = False
        mux_log('closed', self.link, reason)
        print('MUX link=%s closed (%s) lifetime=%.0fs beats=%d' % (
            self.link, reason, time.time() - self.created, self.beats), flush=True)
        with self.slock:
            streams = list(self.streams.values())
            self.streams.clear()
        for st in streams:
            st._server_close()
        if self.dn is not None:
            try:
                self.dn.close_connection = True
                self.dn.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
        with TUNS_LOCK:
            if self in TUNS:
                TUNS.remove(self)


def janitor():
    while True:
        time.sleep(60)
        now = time.time()
        killed = 0
        with TUNS_LOCK:
            conns = list(TUNS)
        for conn in conns:
            with conn.slock:
                idle = [sid for sid, st in conn.streams.items()
                        if now - st.last > IDLE_STREAM_KILL]
            for sid in idle:
                with conn.slock:
                    st = conn.streams.get(sid)
                if st is not None and now - st.last > IDLE_STREAM_KILL:
                    st._end()
                    killed += 1
        gc.collect()
        mem = ''
        for p in ('/sys/fs/cgroup/memory.current',
                  '/sys/fs/cgroup/memory/memory.usage_in_bytes'):
            try:
                with open(p, 'r') as f:
                    mem = '%d MB' % (int(f.read().strip()) // 1048576)
                break
            except OSError:
                continue
        print('MEM %s threads=%d streams=%d idle_killed=%d'
              % (mem or '?', threading.active_count(), STREAM_COUNT[0], killed),
              flush=True)


def _autoindex_html(dirp, title):
    rows = []
    try:
        for n in sorted(os.listdir(dirp)):
            if n.startswith('.'):
                continue
            p = os.path.join(dirp, n)
            if os.path.isdir(p):
                rows.append('<tr><td><a href="%s/">%s/</a></td><td>-</td></tr>'
                            % (urllib.parse.quote(n), html.escape(n)))
            else:
                st = os.stat(p)
                rows.append('<tr><td><a href="%s">%s</a></td><td>%d bytes</td></tr>'
                            % (urllib.parse.quote(n), html.escape(n), st.st_size))
    except OSError:
        pass
    body = ('<!doctype html><html><head><meta charset="utf-8"><title>%s</title></head>'
            '<body style="font-family:sans-serif;background:#2C5F8A;color:#fff;padding:24px">'
            '<h2>%s</h2><table cellpadding="6">%s</table>'
            '<p style="margin-top:18px"><a style="color:#cfe3f5" href="/">返回控制台</a></p></body></html>'
            % (html.escape(title), html.escape(title), ''.join(rows) or '<tr><td>(空)</td></tr>'))
    return body.encode('utf-8')


class H(BaseHTTPRequestHandler):
    server_version = 'BRIDGE/2.6'
    rbufsize = 0
    protocol_version = 'HTTP/1.1'

    def log_message(self, fmt, *args):
        pass

    def handle_one_request(self):
        # v2.2 重写：派发前预读请求 body，彻底杜绝残留 body 毒化 keep-alive 上游连接。
        # 之前的现象：GET/healthz 带体或任何 409/413/401 早退路径 → body 残留在上游连接，
        # 下一个请求被解析成 "Unsupported method ('AAAA…')" → 501（已被实锤）。
        try:
            self.raw_requestline = self.rfile.readline(65537)
            if len(self.raw_requestline) > 65536:
                self.requestline = ''
                self.request_version = ''
                self.command = ''
                self.send_error(414)
                self.close_connection = True
                return
            if not self.raw_requestline:
                self.close_connection = True
                return
            if not self.parse_request():
                return
            self._body = b''
            self._body_stream = False       # True：交给处理器流式读（仅 /tun/up chunked）
            self._cl_total = 0
            te = (self.headers.get('Transfer-Encoding') or '').lower()
            p0 = self.path.split('?', 1)[0]
            if 'chunked' in te:
                if p0.startswith('/tun/up/'):
                    self._body_stream = True   # 隧道 chunked 模式由处理器逐块消费
                else:
                    self._drain_chunked()
            else:
                try:
                    n = int(self.headers.get('Content-Length') or 0)
                except ValueError:
                    n = 0
                self._cl_total = n
                if n > PRE_READ_MAX:
                    # 大 body（WebDAV 大文件等）：不预读，直接标记不复用连接，杜绝毒化
                    self.close_connection = True
                elif n > 0:
                    buf = b''
                    while len(buf) < n:
                        d = self.rfile.read(min(1 << 16, n - len(buf)))
                        if not d:
                            break
                        buf += d
                    self._body = buf
            mname = 'do_' + self.command
            if not hasattr(self, mname):
                self.send_error(501, 'Unsupported method (%r)' % self.command)
                return
            method = getattr(self, mname)
            method()
            self.wfile.flush()
        except (ConnectionError, BrokenPipeError, socket.timeout):
            self.close_connection = True

    def _drain_chunked(self):
        """排空 chunked body（非隧道路径），防止毒化；超限则关闭连接"""
        try:
            total = 0
            while True:
                line = self.rfile.readline(1024)
                if not line:
                    break
                try:
                    clen = int(line.strip(), 16)
                except ValueError:
                    self.close_connection = True
                    return
                if clen == 0:
                    self.rfile.readline()
                    return
                total += clen
                if total > MAX_CHUNKED_DRAIN:
                    self.close_connection = True
                    return
                left = clen
                while left > 0:
                    d = self.rfile.read(min(1 << 16, left))
                    if not d:
                        self.close_connection = True
                        return
                    left -= len(d)
                self.rfile.readline()          # chunk 尾 CRLF
        except (ConnectionError, BrokenPipeError, socket.timeout):
            self.close_connection = True

    def _cors(self):
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS, PROPFIND')
        self.send_header('Access-Control-Allow-Headers', 'Authorization, Content-Type, X-GH-Token, Depth')
        self.send_header('Access-Control-Max-Age', '86400')

    def _send(self, code, obj):
        body = json.dumps(obj, ensure_ascii=False).encode('utf-8')
        self.send_response(code)
        self._cors()
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _plain(self, code, body, ctype='text/plain; charset=utf-8', extra=None):
        data = body if isinstance(body, bytes) else body.encode('utf-8')
        self.send_response(code)
        if extra:
            for k, v in extra:
                self.send_header(k, v)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _authed(self, realm='dlapi'):
        if check_auth(self.headers.get('Authorization')):
            return True
        self.send_response(401)
        self.send_header('WWW-Authenticate', 'Basic realm="%s"' % realm)
        self._cors()
        self.send_header('Content-Length', '0')
        self.end_headers()
        return False

    def _dav_path(self):
        rel = self.path[len('/dav/'):].split('?', 1)[0]
        rel = urllib.parse.unquote(rel)
        p = os.path.normpath(os.path.join(DAV_DIR, rel))
        if p != os.path.normpath(DAV_DIR) and not p.startswith(os.path.normpath(DAV_DIR) + os.sep):
            return None
        return p

    def do_OPTIONS(self):
        if self.path.startswith('/dav'):
            if not self._authed('WebDAV'):
                return
            self.send_response(200)
            self.send_header('Allow', 'OPTIONS, GET, PUT, DELETE, MKCOL, PROPFIND')
            self.send_header('DAV', '1')
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        self.send_response(204)
        self._cors()
        self.send_header('Content-Length', '0')
        self.end_headers()

    def _tun_echo(self):
        body = getattr(self, '_body', b'')
        self._send(200, {'ok': True, 'method': self.command, 'bytes': len(body),
                         'crc32': '%08x' % (zlib.crc32(body) & 0xFFFFFFFF),
                         'head': body[:16].hex()})

    def _tun_update(self):
        """免部署自更新：接收 zip → 语法预检 → 主程序启动实测 → 落盘带备份。
        任何一步失败都不触碰现有文件。激活需另行 POST /tun/restart。"""
        body = getattr(self, '_body', b'')
        if not body:
            self._send(400, {'ok': False, 'error': 'empty body: send a zip file'})
            return
        if len(body) > UPDATE_MAX_ZIP:
            self._plain(413, 'zip too large (max 32 MB)')
            return
        try:
            zf = zipfile.ZipFile(io.BytesIO(body))
            infos = [i for i in zf.infolist() if not i.filename.endswith('/')]
        except Exception as e:
            self._send(400, {'ok': False, 'error': 'bad zip: %r' % e})
            return
        if not infos:
            self._send(400, {'ok': False, 'error': 'zip has no files'})
            return
        plan = []
        for info in infos:
            flat = info.filename.replace('\\', '/').rstrip('/')
            base = os.path.basename(flat)
            if not base or flat != base or not re.match(r'^[A-Za-z0-9._-]+$', base):
                self._send(400, {'ok': False, 'error': 'entry must be a flat safe filename: %r' % info.filename})
                return
            if os.path.splitext(base)[1].lower() not in UPDATE_OK_EXT:
                self._send(400, {'ok': False, 'error': 'unsupported file type: %s' % base})
                return
            try:
                data = zf.read(info)
            except Exception as e:
                self._send(400, {'ok': False, 'error': 'read %s: %r' % (base, e)})
                return
            if len(data) > UPDATE_MAX_FILE:
                self._plain(413, 'file too large: %s' % base)
                return
            plan.append((base, data))
        errs = []
        for base, data in plan:
            if base.endswith('.py'):
                try:
                    compile(data.decode('utf-8-sig'), base, 'exec')
                except SyntaxError as e:
                    errs.append('%s: %s (line %s)' % (base, e.msg, e.lineno))
                except Exception as e:
                    errs.append('%s: %r' % (base, e))
        if errs:
            self._send(400, {'ok': False, 'error': 'compile check failed (nothing written)',
                             'details': errs})
            return
        pf = {'ok': None, 'log': []}
        for base, data in plan:
            if base == os.path.basename(APP_MAIN):
                new_path = os.path.join(APP_DIR, base + '.new')
                with open(new_path, 'wb') as f:
                    f.write(data)
                ok, tail = _preflight_main(new_path)
                pf = {'ok': ok, 'log': tail}
                if not ok:
                    try:
                        os.remove(new_path)
                    except OSError:
                        pass
                    self._send(400, {'ok': False, 'error': 'startup preflight failed (nothing written)',
                                     'preflight': pf})
                    return
                break
        updated = []
        for base, data in plan:
            bak = _write_app_file(base, data)
            updated.append({'file': base, 'bytes': len(data),
                            'sha12': hashlib.sha256(data).hexdigest()[:12], 'bak': bak})
        try:
            stale = os.path.join(APP_DIR, os.path.basename(APP_MAIN) + '.new')
            if os.path.exists(stale):
                os.remove(stale)
        except OSError:
            pass
        self._send(200, {'ok': True, 'updated': updated, 'preflight': pf,
                         'note': 'call POST /tun/restart to activate'})

    def _tun_restart(self):
        self._send(200, {'ok': True, 'message': 're-exec with on-disk code in ~1s; '
                         'tunnels drop and clients auto-reconnect'})
        self.wfile.flush()
        self.close_connection = True
        threading.Timer(1.0, _execv_restart).start()

    def do_GET(self):
        p = self.path.split('?', 1)[0]
        if p.startswith('/tun/dn/'):
            if not check_auth(self.headers.get('Authorization')):
                self._plain(401, '', extra=[('WWW-Authenticate', 'Basic realm="tunnel"')])
                return
            wd_touch()
            rotate = (self.headers.get('X-Dn-Rotate') or '').strip()
            self._tunnel_dn(p[len('/tun/dn/'):], rotate=rotate)
            return
        if p.startswith('/tun/up/'):
            if not check_auth(self.headers.get('Authorization')):
                self._plain(401, '', extra=[('WWW-Authenticate', 'Basic realm="tunnel"')])
                return
            wd_touch()
            if self._body_stream:
                self._plain(400, 'GET uplink requires Content-Length batch mode')
                return
            self._tunnel_up(p[len('/tun/up/'):])
            return
        if p == '/tun/keepalive':
            if not check_auth(self.headers.get('Authorization')):
                self._plain(401, '', extra=[('WWW-Authenticate', 'Basic realm="tunnel"')])
                return
            q = urllib.parse.urlparse(self.path).query
            kv = dict(part.split('=', 1) for part in q.split('&') if '=' in part)
            wd_arm(kv.get('k'), kv.get('cid'))
            wd_touch()
            with WD_LOCK:
                self._send(200, {'ok': True, 'wd_secs': WD_SECS, 'armed': WD['armed']})
            return
        if p == '/tun/echo':
            if not self._authed('tunnel'):
                return
            wd_touch()
            self._tun_echo()
            return
        if p == '/healthz':
            with WD_LOCK:
                wd_info = {'armed': WD['armed'], 'idle_s': round(time.time() - WD['last'], 1), 'secs': WD_SECS}
            self._send(200, {'ok': True, 'service': 'bridge', 'version': '2.7', 'watchdog': wd_info})
            return
        if p.startswith('/api/'):
            if not self._authed():
                return
            if p.startswith('/api/gh/search'):
                self._gh_search()
            elif p.startswith('/api/gh/releases'):
                self._gh_releases()
            elif p.startswith('/api/status'):
                self._status()
            else:
                self._send(404, {'ok': False, 'error': 'not found'})
            return
        if p == '/up/' or p == '/up':
            if not self._authed('upload'):
                return
            self._up_page()
            return
        if p == '/dav/' or p == '/dav':
            if not self._authed('WebDAV'):
                return
            self._plain(200, _autoindex_html(DAV_DIR, 'WebDAV 根目录'), 'text/html; charset=utf-8')
            return
        if p.startswith('/dav/'):
            if not self._authed('WebDAV'):
                return
            self._dav_get(p)
            return
        if p == '/files/' or p == '/files':
            self._plain(200, _autoindex_html(DL_DIR, '文件区'), 'text/html; charset=utf-8')
            return
        if p.startswith('/files/'):
            self._serve_file(DL_DIR, p[len('/files/'):])
            return
        if p in ('/', '/index.html'):
            try:
                with open(ROOT_PAGE, 'rb') as f:
                    data = f.read()
                self._plain(200, data, 'text/html; charset=utf-8')
            except OSError:
                self._plain(200, '<!doctype html><html><body><h1>SnapDeploy Bridge</h1>'
                                 '<p><a href="/files/">/files/</a> · <a href="/up/">/up/</a></p></body></html>',
                            'text/html; charset=utf-8')
            return
        self._plain(404, 'not found')

    """ ---------- 双通道隧道 ---------- """

    def write_chunk(self, msg):
        self.wfile.write(('%x\r\n' % len(msg)).encode() + msg + b'\r\n')
        self.wfile.flush()

    def _tunnel_dn(self, link_id, rotate=''):
        self.send_response(200)
        self.send_header('Content-Type', 'application/octet-stream')
        self.send_header('Cache-Control', 'no-cache')
        self.send_header('Transfer-Encoding', 'chunked')
        self.end_headers()
        with TUNS_LOCK:
            mux = None
            for m in TUNS:
                if m.link == link_id and m.alive:
                    mux = m
                    break
        if mux is None:
            mux = MuxLink(link_id)
        elif rotate == link_id:
            # v2.5 无缝轮换：仅当请求携带轮换凭证（X-Dn-Rotate: <link>，v1.3 客户端）
            # 才允许接管写端；其余 dn 请求（v1.2 重连/外部探测）走顶替路径，
            # 防止任意新 dn 连接抢走现任写端造成互相踩踏
            mux_log('dn_takeover', link_id)
            gen = mux.bind_dn(self)
            self.close_connection = True
            beats = 0
            try:
                while mux.alive and mux.dn_gen == gen:
                    time.sleep(6.0)
                    if not mux.alive or mux.dn_gen != gen:
                        break
                    frame = struct.pack('>IBH', 0, 1, 8) + struct.pack('>d', time.time())
                    msg = struct.pack('>H', len(frame)) + frame
                    # 心跳必须写“自己”的 socket（而非 mux.dn 现任写端）：
                    # 接管窗口内旧线程若误写新 socket 会与新线程双写竞争
                    with mux.wlock:
                        self.write_chunk(msg)
                    beats += 1
            except (ConnectionError, BrokenPipeError, socket.timeout, OSError):
                pass
            if mux.dn_gen == gen:
                # 我是现任写端且循环结束 = 连接真死；被接管时绝不 shutdown（流还在跑）
                mux.shutdown('dn loop end (beats=%d)' % beats)
            return
        else:
            mux = MuxLink(link_id)
        mux.bind_dn(self)
        self.close_connection = True
        beats = 0
        try:
            while mux.alive:
                time.sleep(6.0)
                if not mux.alive:
                    break
                frame = struct.pack('>IBH', 0, 1, 8) + struct.pack('>d', time.time())
                msg = struct.pack('>H', len(frame)) + frame
                mux._send_chunk(msg)   # 走 wlock，与 up 线程的响应帧互斥
                beats += 1
        except (ConnectionError, BrokenPipeError, socket.timeout, OSError):
            pass
        mux.shutdown('dn loop end (beats=%d)' % beats)

    def _find_mux(self, link_id, wait=10):
        deadline = time.time() + wait
        while time.time() < deadline:
            with TUNS_LOCK:
                for m in TUNS:
                    if m.link == link_id and m.alive:
                        return m
            if wait <= 0:
                return None
            time.sleep(0.5)
        return None

    def _tunnel_up(self, link_id):
        is_chunked = self._body_stream
        if not is_chunked:
            # CL 批模式：完整 body = [2B len BE][muxframe] 串联；解析后立即 200。
            # v2.2：body 已在 handle_one_request 预读完毕（self._body），socket 无残留。
            mux = self._find_mux(link_id, wait=10)
            if mux is None:
                self._plain(409, 'no dn tunnel ready for link %s (open dn first)' % link_id)
                return
            data = getattr(self, '_body', b'')
            if len(data) > 8 << 20:
                self._plain(413, 'payload too large')
                return
            frames = 0
            off = 0
            while off + 2 <= len(data):
                ml = struct.unpack('>H', data[off:off + 2])[0]
                if off + 2 + ml > len(data):
                    break
                mux.feed_up(data[off + 2:off + 2 + ml])
                frames += 1
                off += 2 + ml
            _UP_BEAT[0] += 1
            if _UP_BEAT[0] % 20 == 0:
                print('UP_BEAT #%d frames=%d bytes=%d t=%s' % (
                    _UP_BEAT[0], frames, len(data), time.strftime('%H:%M:%S')), flush=True)
            self._send(200, {'ok': True, 'frames': frames})
            return
        # chunked 挂起模式（Always-On 状态下网关直通时可用）
        mux = self._find_mux(link_id, wait=10)
        if mux is None:
            self._plain(409, 'no dn tunnel ready for link %s (open dn first)' % link_id)
            return
        self.close_connection = True
        frames = 0
        try:
            while mux.alive:
                line = self.rfile.readline(1024)
                if not line:
                    break
                try:
                    clen = int(line.strip(), 16)
                except ValueError:
                    break
                if clen == 0:
                    self.rfile.readline()
                    break
                data = b''
                while len(data) < clen:
                    d = self.rfile.read(min(1 << 16, clen - len(data)))
                    if not d:
                        break
                    data += d
                self.rfile.readline()          # chunk 尾 CRLF
                if clen >= 7:
                    ln = struct.unpack('>H', data[:2])[0]     # muxframe 总长（含 7B 头）
                    if len(data) >= 2 + ln:
                        mux.feed_up(data[2:2 + ln])
                        frames += 1
        except (ConnectionError, BrokenPipeError, socket.timeout, OSError):
            pass
        mux.shutdown('up ended (frames=%d)' % frames)

    """ ---------- 以下与 v1.0 相同 ---------- """

    def _dav_get(self, p):
        fp = self._dav_path()
        if fp is None:
            self._plain(403, 'forbidden')
            return
        if os.path.isdir(fp):
            if not p.endswith('/'):
                self.send_response(301)
                self.send_header('Location', p + '/')
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
            self._plain(200, _autoindex_html(fp, 'WebDAV: ' + p), 'text/html; charset=utf-8')
            return
        if not os.path.isfile(fp):
            self._plain(404, 'not found')
            return
        self._send_file(fp)

    def _serve_file(self, base, rel):
        rel = urllib.parse.unquote(rel.split('?', 1)[0])
        fp = os.path.normpath(os.path.join(base, rel))
        if fp != os.path.normpath(base) and not fp.startswith(os.path.normpath(base) + os.sep):
            self._plain(403, 'forbidden')
            return
        if not os.path.isfile(fp):
            self._plain(404, 'not found')
            return
        self._send_file(fp)

    def _send_file(self, fp):
        size = os.path.getsize(fp)
        name = os.path.basename(fp)
        self.send_response(200)
        self.send_header('Content-Type', 'application/octet-stream')
        self.send_header('Content-Length', str(size))
        self.send_header('Content-Disposition', "attachment; filename*=UTF-8''%s"
                         % urllib.parse.quote(name))
        self.end_headers()
        if self.command == 'HEAD':
            return
        with open(fp, 'rb') as f:
            while True:
                chunk = f.read(1 << 16)
                if not chunk:
                    break
                self.wfile.write(chunk)

    def _up_page(self):
        page = ('<!doctype html><html><head><meta charset="utf-8"><title>Upload</title></head>'
                '<body style="font-family:sans-serif;background:#2C5F8A;color:#fff;text-align:center;padding-top:60px">'
                '<h2>上传文件</h2>'
                '<form method="post" enctype="multipart/form-data">'
                '<input type="file" name="f" required><br><br>'
                '<button type="submit" style="padding:8px 24px">上传</button>'
                '</form>'
                '<p><a style="color:#cfe3f5" href="/files/">查看已上传文件</a></p></body></html>')
        self._plain(200, page, 'text/html; charset=utf-8')

    def do_HEAD(self):
        p = self.path.split('?', 1)[0]
        if p.startswith('/files/') or p.startswith('/dav/'):
            if p.startswith('/dav/') and not self._authed('WebDAV'):
                return
            base = DAV_DIR if p.startswith('/dav/') else DL_DIR
            rel = p[len('/dav/'):] if p.startswith('/dav/') else p[len('/files/'):]
            rel = urllib.parse.unquote(rel.split('?', 1)[0])
            fp = os.path.normpath(os.path.join(base, rel))
            if (fp == os.path.normpath(base) or fp.startswith(os.path.normpath(base) + os.sep)) \
                    and os.path.isfile(fp):
                self._send_file(fp)
                return
        self.send_response(404)
        self.send_header('Content-Length', '0')
        self.end_headers()

    def do_POST(self):
        p = self.path.split('?', 1)[0]
        if p.startswith('/tun/up/'):
            if not check_auth(self.headers.get('Authorization')):
                self._plain(401, '', extra=[('WWW-Authenticate', 'Basic realm="tunnel"')])
                return
            wd_touch()
            self._tunnel_up(p[len('/tun/up/'):])
            return
        if p == '/tun/keepalive':
            if not check_auth(self.headers.get('Authorization')):
                self._plain(401, '', extra=[('WWW-Authenticate', 'Basic realm="tunnel"')])
                return
            q = urllib.parse.urlparse(self.path).query
            kv = dict(part.split('=', 1) for part in q.split('&') if '=' in part)
            wd_arm(kv.get('k'), kv.get('cid'))
            wd_touch()
            with WD_LOCK:
                self._send(200, {'ok': True, 'wd_secs': WD_SECS, 'armed': WD['armed']})
            return
        if p == '/tun/sleep':
            if not self._authed('tunnel'):
                return
            with TUNS_LOCK:
                conns = list(TUNS)
            for m in conns:
                m.shutdown('sleep requested')
            self._send(200, {'ok': True, 'message': 'tunnels closed; host goes idle, '
                             'platform auto-sleeps after ~15min of no requests'})
            return
        if p == '/tun/status':
            if not self._authed('tunnel'):
                return
            with TUNS_LOCK:
                conns = [{'link': m.link, 'alive': m.alive, 'streams': len(m.streams),
                          'age_s': int(time.time() - m.created), 'beats': m.beats,
                          'last_up_s': int(time.time() - m.last)} for m in TUNS]
            with MUX_EVENTS_LOCK:
                evts = [{'t': time.strftime('%H:%M:%S', time.localtime(e['t'])),
                         'event': e['event'], 'link': e['link'], 'reason': e['reason']}
                        for e in MUX_EVENTS]
            try:
                with open(APP_MAIN, 'rb') as f:
                    main_sha = hashlib.sha256(f.read()).hexdigest()[:12]
            except OSError:
                main_sha = None
            baks = []
            pending_new = os.path.exists(os.path.join(APP_DIR, os.path.basename(APP_MAIN) + '.new'))
            try:
                baks = sorted(f for f in os.listdir(APP_DIR) if f.endswith('.bak1'))[:10]
            except OSError:
                pass
            self._send(200, {'ok': True, 'version': '2.5', 'tunnels': conns,
                             'streams': STREAM_COUNT[0], 'events': evts,
                             'app': {'main_sha12': main_sha, 'uptime_s': int(time.time() - PROCESS_START),
                                     'pending_new': pending_new, 'baks': baks}})
            return
        if p == '/tun/echo':
            if not self._authed('tunnel'):
                return
            self._tun_echo()
            return
        if p == '/tun/update':
            if not check_auth(self.headers.get('Authorization')):
                self._plain(401, '', extra=[('WWW-Authenticate', 'Basic realm="tunnel"')])
                return
            if self._body_stream:
                self._plain(400, 'update requires Content-Length zip body')
                return
            self._tun_update()
            return
        if p == '/tun/restart':
            if not check_auth(self.headers.get('Authorization')):
                self._plain(401, '', extra=[('WWW-Authenticate', 'Basic realm="tunnel"')])
                return
            self._tun_restart()
            return
        if p.startswith('/api/'):
            if not self._authed():
                return
            try:
                data = json.loads(self._body.decode('utf-8') or '{}')
            except Exception:
                self._send(400, {'ok': False, 'error': 'bad json'})
                return
            if p.startswith('/api/download'):
                self._do_download(data)
            elif p.startswith('/api/cancel'):
                self._do_cancel(data)
            elif p.startswith('/api/file-op'):
                self._do_fileop(data)
            else:
                self._send(404, {'ok': False, 'error': 'not found'})
            return
        if p == '/up/' or p == '/up':
            if not self._authed('upload'):
                return
            self._up_post()
            return
        self._plain(404, 'not found')

    def _up_post(self):
        try:
            length = int(self.headers.get('Content-Length', '0'))
            if length > 64 * 1048576:
                self._plain(413, 'file too large (max 64 MB)')
                return
            ctype = self.headers.get('Content-Type', '')
            boundary = ctype.split('boundary=')[1].strip().encode()
        except Exception:
            self._plain(400, 'bad request')
            return
        body = self._body
        saved = ''
        for part in body.split(b'--' + boundary):
            if b'filename="' not in part:
                continue
            head, _, data = part.partition(b'\r\n\r\n')
            fname = ''
            for line in head.split(b'\r\n'):
                if b'filename="' in line:
                    fname = line.decode('utf-8', 'ignore').split('filename="')[1].split('"')[0]
            if not fname:
                continue
            fname = safe_name(fname)
            if data.endswith(b'\r\n'):
                data = data[:-2]
            dst = unique_path(DL_DIR, fname)
            with open(dst, 'wb') as f:
                f.write(data)
            saved = os.path.basename(dst)
            break
        if saved:
            page = ("<html><body style='font-family:sans-serif;background:#2C5F8A;color:#fff;"
                    "text-align:center;padding-top:80px'><h2>上传成功: %s</h2>"
                    "<p><a style='color:#cfe3f5' href='/files/'>去下载页</a> | "
                    "<a style='color:#cfe3f5' href='/up/'>再传一个</a></p></body></html>"
                    % html.escape(saved))
            self._plain(200, page, 'text/html; charset=utf-8')
        else:
            self._plain(400, 'no file found')

    def do_PUT(self):
        p = self.path.split('?', 1)[0]
        if p.startswith('/tun/up/'):
            if not check_auth(self.headers.get('Authorization')):
                self._plain(401, '', extra=[('WWW-Authenticate', 'Basic realm="tunnel"')])
                return
            wd_touch()
            if self._body_stream:
                self._plain(400, 'PUT uplink requires Content-Length batch mode')
                return
            self._tunnel_up(p[len('/tun/up/'):])
            return
        if p == '/tun/echo':
            if not self._authed('tunnel'):
                return
            self._tun_echo()
            return
        if not p.startswith('/dav/'):
            self._plain(405, 'method not allowed')
            return
        if not self._authed('WebDAV'):
            return
        fp = self._dav_path()
        if fp is None:
            self._plain(403, 'forbidden')
            return
        if os.path.isdir(fp):
            self._plain(409, 'target is a directory')
            return
        n = self._cl_total
        if n > 1024 * 1048576:
            self._plain(413, 'payload too large')
            return
        existed = os.path.exists(fp)
        d = os.path.dirname(fp)
        if d and not os.path.isdir(d):
            os.makedirs(d, exist_ok=True)
        if self._body_stream:
            self.close_connection = True
            self._plain(400, 'chunked PUT not supported')
            return
        data = self._body if len(self._body) == n else None
        if data is not None:
            with open(fp, 'wb') as f:
                f.write(data)
        else:
            remaining = n
            with open(fp, 'wb') as f:
                while remaining > 0:
                    chunk = self.rfile.read(min(1 << 16, remaining))
                    if not chunk:
                        break
                    f.write(chunk)
                    remaining -= len(chunk)
        self.send_response(204 if existed else 201)
        self.send_header('Content-Length', '0')
        self.end_headers()

    def do_DELETE(self):
        if not self.path.startswith('/dav/'):
            self._plain(405, 'method not allowed')
            return
        if not self._authed('WebDAV'):
            return
        fp = self._dav_path()
        if fp is None or fp == os.path.normpath(DAV_DIR):
            self._plain(403, 'forbidden')
            return
        if os.path.isdir(fp):
            shutil.rmtree(fp, ignore_errors=True)
            self._plain(204, '')
        elif os.path.isfile(fp):
            os.remove(fp)
            self._plain(204, '')
        else:
            self._plain(404, 'not found')

    def do_MKCOL(self):
        if not self.path.startswith('/dav/'):
            self._plain(405, 'method not allowed')
            return
        if not self._authed('WebDAV'):
            return
        fp = self._dav_path()
        if fp is None:
            self._plain(403, 'forbidden')
            return
        try:
            os.makedirs(fp, exist_ok=False)
            self._plain(201, '')
        except FileExistsError:
            self._plain(405, 'already exists')
        except OSError as e:
            self._plain(409, str(e))

    def do_PROPFIND(self):
        if not self.path.startswith('/dav'):
            self._plain(405, 'method not allowed')
            return
        if not self._authed('WebDAV'):
            return
        fp = self._dav_path()
        if fp is None:
            self._plain(403, 'forbidden')
            return
        if not os.path.exists(fp):
            self._plain(404, 'not found')
            return
        host = self.headers.get('Host', 'localhost')
        if os.path.isdir(fp):
            base_url = 'http://%s%s' % (host, self.path.rstrip('/') + '/')
            items = [(base_url, True, 0)]
            try:
                for n in sorted(os.listdir(fp)):
                    full = os.path.join(fp, n)
                    st = os.stat(full)
                    items.append((base_url.rstrip('/') + '/' + urllib.parse.quote(n),
                                  os.path.isdir(full), st.st_size))
            except OSError:
                pass
        else:
            items = [('http://%s%s' % (host, self.path), False, os.path.getsize(fp))]

        def one(href, isdir, size):
            dt = time.strftime('%a, %d %b %Y %H:%M:%S GMT', time.gmtime())
            name = urllib.parse.unquote(href.rstrip('/').rsplit('/', 1)[-1]) or '/'
            if isdir:
                return ('<D:response><D:href>%s</D:href><D:propstat><D:prop>'
                        '<D:displayname>%s</D:displayname><D:getlastmodified>%s</D:getlastmodified>'
                        '<D:resourcetype><D:collection/></D:resourcetype>'
                        '</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>'
                        % (html.escape(href), html.escape(name), dt))
            return ('<D:response><D:href>%s</D:href><D:propstat><D:prop>'
                    '<D:displayname>%s</D:displayname><D:getcontentlength>%d</D:getcontentlength>'
                    '<D:getlastmodified>%s</D:getlastmodified><D:resourcetype/>'
                    '</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>'
                    % (html.escape(href), html.escape(name), size, dt))

        xml = ('<?xml version="1.0" encoding="utf-8"?>'
               '<D:multistatus xmlns:D="DAV:">' +
               ''.join(one(*it) for it in items) + '</D:multistatus>')
        self._plain(207, xml, 'application/xml; charset=utf-8')

    def _qs(self, key, default=''):
        qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
        v = (qs.get(key) or [default])[0]
        return v.strip()

    def _gh_search(self):
        q = self._qs('q')
        page = re.sub(r'\D', '', self._qs('page', '1')) or '1'
        if not q or len(q) > 200:
            self._send(400, {'ok': False, 'error': '搜索词为空或过长'})
            return
        path = '/search/repositories?q=' + urllib.parse.quote(q, safe='') + \
               '&per_page=20&page=' + page
        code, data = gh_get(path, self.headers.get('X-GH-Token') or '')
        if code != 200:
            msg = data or ('HTTP %s' % code)
            if code in (403, 429):
                msg += '（匿名限速：搜索约 10 次/分钟；可在设置里填 GitHub Token 提升）'
            self._send(502, {'ok': False, 'error': 'GitHub API：' + msg})
            return
        items = []
        for it in data.get('items', []):
            items.append({'full_name': it.get('full_name', ''),
                          'description': it.get('description') or '',
                          'stars': it.get('stargazers_count', 0),
                          'updated': (it.get('updated_at') or '')[:10],
                          'url': it.get('html_url', '')})
        self._send(200, {'ok': True, 'total': data.get('total_count', len(items)),
                         'page': int(page), 'items': items})

    def _gh_releases(self):
        repo = self._qs('repo').strip().strip('/')
        if not RE_REPO.match(repo):
            self._send(400, {'ok': False, 'error': '仓库格式应为 owner/name'})
            return
        path = '/repos/%s/releases?per_page=15' % repo
        code, data = gh_get(path, self.headers.get('X-GH-Token') or '')
        if code == 404:
            self._send(404, {'ok': False, 'error': '仓库不存在，或没有任何 Release'})
            return
        if code != 200:
            msg = data or ('HTTP %s' % code)
            if code in (403, 429):
                msg += '（匿名限速：核心接口约 60 次/小时；可在设置里填 GitHub Token 提升）'
            self._send(502, {'ok': False, 'error': 'GitHub API：' + msg})
            return
        rels = []
        for r in data:
            assets = [{'name': a.get('name', ''), 'size': a.get('size', 0),
                       'url': a.get('browser_download_url', '')}
                      for a in r.get('assets', [])]
            rels.append({'tag': r.get('tag_name', ''),
                         'name': r.get('name') or r.get('tag_name', ''),
                         'published': (r.get('published_at') or '')[:10],
                         'assets': assets})
        self._send(200, {'ok': True, 'repo': repo, 'releases': rels})

    def _status(self):
        with LOCK:
            for t in list(TASKS.values()):
                reap(t)
            dead = [k for k, t in TASKS.items()
                    if t['status'] != 'running' and not os.path.exists(t['path'])]
            for k in dead:
                TASKS.pop(k, None)
            tasks = [self._view(t) for t in
                     sorted(TASKS.values(), key=lambda x: x['started'], reverse=True)]
            history = list(HISTORY)
        du = shutil.disk_usage(DL_DIR)
        self._send(200, {'ok': True, 'now': time.time(),
                         'disk': {'free_mb': round(du.free / 1048576),
                                  'total_mb': round(du.total / 1048576)},
                         'tasks': tasks,
                         'files': list_dir(DL_DIR),
                         'trash': list_dir(TRASH_DIR),
                         'history': history[:100]})

    def _do_download(self, data):
        url = (data.get('url') or '').strip()
        engine = data.get('engine') or 'python'
        if engine not in ('curl', 'aria2', 'python'):
            engine = 'python'
        if not re.match(r'^https?://', url) or len(url) > 2048:
            self._send(400, {'ok': False, 'error': 'URL 必须以 http(s):// 开头'})
            return
        with LOCK:
            running = sum(1 for t in TASKS.values() if t['status'] == 'running')
        if running >= MAX_RUNNING:
            self._send(429, {'ok': False, 'error': '同时下载任务已达上限（%d 个）' % MAX_RUNNING})
            return
        fn = safe_name(data.get('filename') or '') or filename_from_url(url)
        t = new_task(url, engine, fn)
        self._send(200, {'ok': True, 'task': self._view(t)})

    def _do_cancel(self, data):
        tid = data.get('id') or ''
        with LOCK:
            t = TASKS.get(tid)
        if not t:
            self._send(404, {'ok': False, 'error': '任务不存在'})
            return
        if t['status'] == 'running':
            try:
                t['proc'].terminate()
            except Exception:
                pass
            for _ in range(10):
                if t['proc'].poll() is not None:
                    break
                time.sleep(0.1)
            if t['proc'].poll() is None:
                try:
                    t['proc'].kill()
                except Exception:
                    pass
            reap(t)
            t['status'] = 'canceled'
            t['ended'] = time.time()
            append_history(t)
        self._send(200, {'ok': True, 'task': self._view(t)})

    def _do_fileop(self, data):
        action = data.get('action') or ''
        name = data.get('name') or ''
        if action == 'trash':
            ok, msg = do_trash(name)
        elif action == 'delete':
            ok, msg = do_delete(DL_DIR, name)
        elif action == 'trash-delete':
            ok, msg = do_delete(TRASH_DIR, name)
        elif action == 'trash-clear':
            n = 0
            try:
                for fn in os.listdir(TRASH_DIR):
                    p = os.path.join(TRASH_DIR, fn)
                    if os.path.isfile(p):
                        os.remove(p)
                        n += 1
            except OSError as e:
                self._send(500, {'ok': False, 'error': str(e)})
                return
            ok, msg = True, '已清空 %d 个文件' % n
        else:
            self._send(400, {'ok': False, 'error': '未知操作'})
            return
        if ok:
            self._send(200, {'ok': True, 'result': msg})
        else:
            self._send(400, {'ok': False, 'error': msg})

    def _view(self, t):
        size = 0
        try:
            size = os.path.getsize(t['path'])
        except OSError:
            pass
        return {'id': t['id'], 'url': t['url'], 'engine': t['engine'],
                'filename': t['filename'], 'status': t['status'],
                'size': size, 'started': t['started'], 'ended': t['ended'],
                'ret': t['ret'], 'err': t['err']}


class BridgeServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == '__main__':
    load_history()
    threading.Thread(target=janitor, daemon=True).start()
    threading.Thread(target=watchdog_loop, daemon=True).start()
    print('BRIDGE v2.7 (双通道 mux + body 预读防毒化 + 免部署自更新 + dn 凭证轮换 + 心跳看门狗) listening on %s:%s' % LISTEN, flush=True)
    print('DATA  dir = %s' % BASE_DIR, flush=True)
    print('TUNNEL /tun/dn/<link> + /tun/up/<link> (1 pair max)  SLEEP /tun/sleep  WATCHDOG /tun/keepalive (%ds)' % WD_SECS, flush=True)
    HTTPD = BridgeServer(LISTEN, H)
    HTTPD.serve_forever()
