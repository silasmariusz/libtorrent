"""One adapter per BitTorrent client for bench: start it in a network namespace, give it torrents, read its
progress, its CPU time and its memory. Every client runs as a plain child process of the runner: rtorrent from its
binary, the others from the root folder of their container image (rig.sh unpacks them), so CPU time and memory come
from /proc the same way for all.

transport: "both" (uTP and TCP allowed, how the client ships), "tcp" (uTP off), "utp" (TCP off, where the client can).
"""
import http.client
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import time
import urllib.parse
import xmlrpc.client

ROOT = "/b/root"
HERTZ = os.sysconf("SC_CLK_TCK")
_home = os.open("/proc/self/ns/net", os.O_RDONLY)


def socket_in(namespace, family=socket.AF_INET):
    """a TCP socket that belongs to a namespace; the calling thread comes back to its own"""
    fd = os.open("/run/netns/" + namespace, os.O_RDONLY)
    try:
        os.setns(fd, os.CLONE_NEWNET)
        return socket.socket(family, socket.SOCK_STREAM)
    finally:
        os.setns(_home, os.CLONE_NEWNET)
        os.close(fd)


def open_root(root):
    """what a program in an unpacked image needs from the container: the work folder, /proc, /dev, the name localhost"""
    with open(root + "/etc/hosts", "w") as hosts:
        hosts.write("127.0.0.1 localhost\n")
    for folder in ("/work", "/proc", "/dev"):
        inside = root + folder
        os.makedirs(inside, exist_ok=True)
        if not os.path.ismount(inside):
            subprocess.run(["mount", "--bind", folder, inside], check=True)


class Client:
    name = ""
    transports = ("both", "tcp")

    def __init__(self, namespace, folder, port, transport="both", binary=None, extra="", equal=False):
        if transport not in self.transports:
            raise SystemExit("%s has no transport %s" % (self.name, transport))
        self.namespace, self.folder, self.port = namespace, folder, port
        self.transport, self.binary, self.extra, self.equal = transport, binary, extra, equal
        self.data = folder + "/data"
        self.process = None
        shutil.rmtree(folder, ignore_errors=True)
        os.makedirs(self.data)

    # ---- the process ----

    def spawn(self, argv, root=None, environment=None):
        command = ["/usr/sbin/ip", "netns", "exec", self.namespace] if self.namespace else []
        if root:
            open_root(root)
            command += ["/usr/sbin/chroot", root]
        self.process = subprocess.Popen(command + argv, stdin=subprocess.DEVNULL,
                                        stdout=open(self.folder + "/out", "w"), stderr=subprocess.STDOUT,
                                        env=dict(os.environ, **(environment or {})))

    def start(self):
        self.launch()
        deadline = time.time() + 60
        while not self.ready():
            if self.process.poll() is not None or time.time() > deadline:
                raise SystemExit("%s did not start:\n%s" % (self.name, open(self.folder + "/out").read()[-2000:]))
            time.sleep(0.1)

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(30)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()

    def usage(self):
        """CPU seconds (user, system) and the largest resident memory in MiB since the start"""
        fields = open("/proc/%d/stat" % self.process.pid).read().rsplit(")", 1)[1].split()
        peak = re.search(r"VmHWM:\s+(\d+)", open("/proc/%d/status" % self.process.pid).read())
        return int(fields[11]) / HERTZ, int(fields[12]) / HERTZ, int(peak.group(1)) / 1024

    def private_memory(self):
        """MiB of the process's own memory now: without the pages of mapped files, which the kernel can take back"""
        status = open("/proc/%d/status" % self.process.pid).read()
        return int(re.search(r"RssAnon:\s+(\d+)", status).group(1)) / 1024

    # ---- what each client answers for itself ----

    def launch(self):
        raise NotImplementedError

    def ready(self):
        raise NotImplementedError

    def add(self, torrent, path=None):
        """add a torrent; path = the folder that already holds all of its data, None = download to self.data"""
        raise NotImplementedError

    def progress(self):
        """(torrents, complete torrents, bytes had)"""
        raise NotImplementedError

    def details(self):
        """lines for the record: which transport the client itself reports"""
        return []

    def version(self):
        """what the running client calls itself, with its BitTorrent library where that is another project"""
        raise NotImplementedError

    # ---- HTTP ----

    def http(self, method, path, body=None, headers=None, port=None):
        connection = http.client.HTTPConnection("127.0.0.1", port or self.port + 1000, timeout=60)
        connection.sock = socket_in(self.namespace)
        connection.sock.settimeout(60)
        connection.sock.connect(("127.0.0.1", port or self.port + 1000))
        connection.request(method, path, body, headers or {})
        answer = connection.getresponse()
        data = answer.read()
        connection.close()
        return answer, data


class Rtorrent(Client):
    name = "rtorrent"
    # "both" and "utp" run uTP in the mode full, "safe" is both transports with uTP in the mode safe
    transports = ("both", "tcp", "utp", "safe")

    def utp_setting(self):
        """the line that chooses the transport; engines from before the modes only know yes and no"""
        program = open(self.binary, "rb").read()
        if b"protocol.utp.mode" in program:
            return ["protocol.utp.mode.set = %s" % {"tcp": "off", "safe": "safe"}.get(self.transport, "full")]
        if self.transport == "safe":
            raise SystemExit("%s has no safe uTP mode" % self.binary)
        return ["protocol.utp.set = %s" % ("no" if self.transport == "tcp" else "yes")] if b"protocol.utp" in program else []

    def launch(self):
        os.makedirs(self.folder + "/session")
        lines = ["session.path.set = %s/session" % self.folder,
                 "directory.default.set = %s" % self.data,
                 "network.listen.port.range.set = %d-%d" % (self.port, self.port),
                 "network.listen.port.random.set = no",
                 "dht.mode.set = disable",
                 # rtorrent closes its downloads when the disk has less than 500 MB left, and memory disks are small.
                 "schedule.remove = low_diskspace",
                 "dht.override_port.set = %d" % (self.port + 2000),
                 "trackers.use_udp.set = no",
                 "pieces.hash.on_completion.set = no",
                 "network.scgi.open_local = %s/rpc" % self.folder,
                 "system.daemon.set = true",
                 "log.open_file = main, %s/log" % self.folder,
                 *("log.add_output = %s, main" % group for group in (
                     "connection_listen", "connection_handshake", "peer_list_events", "protocol_network_errors",
                     "protocol_storage_errors"))]
        lines += self.utp_setting()
        if self.equal:
            lines += ["throttle.max_uploads.global.set = 0", "throttle.max_downloads.global.set = 0",
                      "throttle.max_peers.normal.set = 2000", "throttle.max_uploads.set = 2000",
                      "network.max_open_sockets.set = 8000", "network.max_open_files.set = 8000", "trackers.numwant.set = 200"]
        lines += [line for line in self.extra.split(";") if line]
        open(self.folder + "/rc", "w").write("\n".join(lines) + "\n")
        self.spawn([self.binary, "-n", "-o", "import=%s/rc" % self.folder])

    def call(self, method, *args):
        body = xmlrpc.client.dumps(tuple(args), method).encode()
        head = b"CONTENT_LENGTH\0%d\0SCGI\x001\0" % len(body)
        connection = socket.socket(socket.AF_UNIX)
        connection.connect(self.folder + "/rpc")
        connection.sendall(b"%d:" % len(head) + head + b"," + body)
        answer = b""
        while chunk := connection.recv(1 << 16):
            answer += chunk
        connection.close()
        return xmlrpc.client.loads(answer.split(b"\r\n\r\n", 1)[1])[0][0]

    def ready(self):
        try:
            return bool(self.call("system.client_version"))
        except OSError:
            return False

    def add(self, torrent, path=None):
        self.call("load.start", "", torrent, "d.directory.set=%s" % (path or self.data))

    def progress(self):
        rows = self.call("d.multicall2", "", "main", "d.complete=", "d.bytes_done=")
        return len(rows), sum(row[0] for row in rows), sum(row[1] for row in rows)

    def details(self):
        lines = []
        try:
            lines.append("utp " + " ".join("%s=%s" % pair for pair in self.call("protocol.utp.statistics").items()))
        except (xmlrpc.client.Fault, OSError):
            pass
        log = open(self.folder + "/log", errors="replace").read().splitlines()
        lines += [line for line in log if "_errors" in line or "closed idle" in line][:4]
        lines += [line.split("stream ended : ", 1)[1].strip() for line in log if "stream ended" in line][:4]
        if len([line for line in log if "stream ended" in line]) > 1:
            shutil.copy(self.folder + "/log", "%s/odd-%s-%d.log" % (os.path.dirname(self.folder), self.namespace, time.time()))
        return lines

    def version(self):
        return "%s, libtorrent %s" % (self.call("system.client_version"), self.call("system.library_version"))


class Qbittorrent(Client):
    name = "qbittorrent"
    transports = ("both", "tcp", "utp")

    def launch(self):
        os.makedirs(self.folder + "/profile/qBittorrent/config")
        root = ROOT + "/qbittorrent"
        session = {"Port": self.port, "BTProtocol": {"both": "Both", "tcp": "TCP", "utp": "UTP"}[self.transport],
                   "DHTEnabled": "false", "LSDEnabled": "false", "PeXEnabled": "true", "AddTorrentStopped": "false",
                   "DefaultSavePath": self.data}
        if self.equal:
            session.update({"QueueingSystemEnabled": "false", "MaxConnections": -1, "MaxConnectionsPerTorrent": -1,
                            "MaxUploads": -1, "MaxUploadsPerTorrent": -1, "ConnectionSpeed": 500, "Encryption": 2})
        lines = ["[LegalNotice]", "Accepted=true", "", "[BitTorrent]"]
        lines += ["Session\\%s=%s" % pair for pair in session.items()]
        lines += [line for line in self.extra.split(";") if line]
        lines += ["", "[Preferences]", "WebUI\\Port=%d" % (self.port + 1000), "WebUI\\Address=127.0.0.1",
                  "WebUI\\LocalHostAuth=false", "WebUI\\CSRFProtection=false", "WebUI\\HostHeaderValidation=false"]
        open(self.folder + "/profile/qBittorrent/config/qBittorrent.conf", "w").write("\n".join(lines) + "\n")
        self.spawn(["/app/qbittorrent-nox", "--profile=%s/profile" % self.folder], root=root,
                   environment={"HOME": self.folder, "LD_LIBRARY_PATH": ""})

    def ready(self):
        try:
            return self.http("GET", "/api/v2/app/version")[0].status == 200
        except OSError:
            return False

    def add(self, torrent, path=None):
        fields = {"savepath": path or self.data, "stopped": "false", "autoTMM": "false"}
        if path:
            fields["skip_checking"] = "true"
        mark = "utpbenchboundary"
        body = b""
        for key, value in fields.items():
            body += b"--%s\r\nContent-Disposition: form-data; name=\"%s\"\r\n\r\n%s\r\n" % (
                mark.encode(), key.encode(), value.encode())
        body += b"--%s\r\nContent-Disposition: form-data; name=\"torrents\"; filename=\"t.torrent\"\r\n" % mark.encode()
        body += b"Content-Type: application/x-bittorrent\r\n\r\n" + open(torrent, "rb").read() + b"\r\n--%s--\r\n" % mark.encode()
        answer, data = self.http("POST", "/api/v2/torrents/add", body,
                                 {"Content-Type": "multipart/form-data; boundary=" + mark})
        if answer.status != 200:
            raise SystemExit("qbittorrent refused the torrent: %d %s" % (answer.status, data[:200]))

    def progress(self):
        rows = json.loads(self.http("GET", "/api/v2/torrents/info")[1])
        return len(rows), sum(row["amount_left"] == 0 and row["progress"] == 1 for row in rows), sum(
            row["size"] - row["amount_left"] for row in rows)

    def details(self):
        rows = json.loads(self.http("GET", "/api/v2/torrents/info")[1])
        kinds = {}
        for row in rows[:20]:
            peers = json.loads(self.http("GET", "/api/v2/sync/torrentPeers?hash=" + row["hash"])[1]).get("peers", {})
            for peer in peers.values():
                kinds[peer.get("connection")] = kinds.get(peer.get("connection"), 0) + 1
        return ["peers by transport: %s" % kinds]

    def version(self):
        library = json.loads(self.http("GET", "/api/v2/app/buildInfo")[1])["libtorrent"]
        return "%s, libtorrent-rasterbar %s" % (self.http("GET", "/api/v2/app/version")[1].decode(), library)


class Transmission(Client):
    name = "transmission"
    transports = ("both", "tcp", "utp")
    session_id = ""

    def launch(self):
        os.makedirs(self.folder + "/config")
        settings = {"peer-port": self.port, "rpc-port": self.port + 1000, "rpc-bind-address": "127.0.0.1",
                    "rpc-authentication-required": False, "rpc-host-whitelist-enabled": False,
                    "utp-enabled": self.transport != "tcp", "tcp-enabled": self.transport != "utp",
                    "dht-enabled": False, "lpd-enabled": False, "port-forwarding-enabled": False,
                    "download-dir": self.data, "incomplete-dir-enabled": False}
        if self.equal:
            settings.update({"download-queue-enabled": False, "seed-queue-enabled": False, "peer-limit-global": 4000,
                             "peer-limit-per-torrent": 2000, "upload-slots-per-torrent": 2000, "encryption": 0})
        settings.update(json.loads(self.extra or "{}"))
        json.dump(settings, open(self.folder + "/config/settings.json", "w"))
        self.spawn(["/usr/bin/transmission-daemon", "-f", "-g", self.folder + "/config"], root=ROOT + "/transmission",
                   environment={"HOME": self.folder})

    def rpc(self, method, **arguments):
        for _ in range(3):
            answer, data = self.http("POST", "/transmission/rpc", json.dumps({"method": method, "arguments": arguments}),
                                     {"X-Transmission-Session-Id": self.session_id})
            if answer.status == 409:
                self.session_id = answer.getheader("X-Transmission-Session-Id")
                continue
            return json.loads(data)["arguments"]
        raise SystemExit("transmission: no session id")

    def ready(self):
        try:
            return bool(self.rpc("session-get"))
        except OSError:
            return False

    def add(self, torrent, path=None):
        self.rpc("torrent-add", filename=torrent, **{"download-dir": path or self.data})

    def progress(self):
        rows = self.rpc("torrent-get", fields=["leftUntilDone", "haveValid", "haveUnchecked", "percentDone", "status"])["torrents"]
        return len(rows), sum(row["leftUntilDone"] == 0 and row["percentDone"] == 1 and row["status"] in (4, 5, 6) for row in rows), sum(
            row["haveValid"] + row["haveUnchecked"] for row in rows)

    def details(self):
        kinds = {}
        for row in self.rpc("torrent-get", fields=["peers"])["torrents"]:
            for peer in row["peers"]:
                kind = "uTP" if peer["isUTP"] else "TCP"
                kinds[kind] = kinds.get(kind, 0) + 1
        return ["peers by transport: %s" % kinds]

    def version(self):
        return self.rpc("session-get")["version"]


class Deluge(Client):
    """Deluge has no switch for uTP, so it runs as it ships."""
    name = "deluge"
    transports = ("both",)
    helper = None

    def launch(self):
        os.makedirs(self.folder + "/config")
        settings = {"listen_ports": [self.port, self.port], "random_port": False, "listen_random_port": None,
                    "outgoing_ports": [0, 0], "random_outgoing_ports": True, "daemon_port": self.port + 1000,
                    "dht": False, "lsd": False, "upnp": False, "natpmp": False, "utpex": True,
                    "download_location": self.data, "new_release_check": False, "allow_remote": False}
        if self.equal:
            settings.update({"max_active_limit": -1, "max_active_downloading": -1, "max_active_seeding": -1,
                             "max_connections_global": -1, "max_upload_slots_global": -1,
                             "max_connections_per_torrent": -1, "max_upload_slots_per_torrent": -1,
                             "max_connections_per_second": 500, "max_half_open_connections": -1,
                             "enc_in_policy": 2, "enc_out_policy": 2})
        settings.update(json.loads(self.extra or "{}"))
        open(self.folder + "/config/core.conf", "w").write(json.dumps({"file": 1, "format": 1}) + json.dumps(settings))
        open(self.folder + "/config/auth", "w").write("bench:bench:10\n")
        self.spawn(["/lsiopy/bin/deluged", "-d", "-c", self.folder + "/config", "-L", "error"], root=ROOT + "/deluge",
                   environment={"HOME": self.folder, "PATH": "/lsiopy/bin:/usr/bin:/bin", "PYTHONDONTWRITEBYTECODE": "1"})

    def ready(self):
        if self.helper is None:
            try:
                probe = socket_in(self.namespace)
                probe.connect(("127.0.0.1", self.port + 1000))
                probe.close()
            except OSError:
                return False
            shutil.copy(os.path.dirname(os.path.abspath(__file__)) + "/deluge_rpc.py", ROOT + "/deluge/deluge_rpc.py")
            self.helper = subprocess.Popen(
                ["ip", "netns", "exec", self.namespace, "chroot", ROOT + "/deluge", "/lsiopy/bin/python3", "/deluge_rpc.py",
                 str(self.port + 1000)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        return bool(self.rpc("daemon.info"))

    def rpc(self, method, *args, **kwargs):
        self.helper.stdin.write(json.dumps([method, args, kwargs]) + "\n")
        self.helper.stdin.flush()
        answer = json.loads(self.helper.stdout.readline())
        if "error" in answer:
            raise SystemExit("deluge: %s: %s" % (method, answer["error"]))
        return answer["result"]

    def add(self, torrent, path=None):
        import base64
        options = {"download_location": path or self.data, "add_paused": False}
        if path:
            options["seed_mode"] = True
        self.rpc("core.add_torrent_file", os.path.basename(torrent),
                 base64.b64encode(open(torrent, "rb").read()).decode(), options)

    def progress(self):
        rows = self.rpc("core.get_torrents_status", {}, ["total_wanted", "total_done", "is_finished", "state"]).values()
        return len(rows), sum(bool(row["is_finished"]) and row["state"] == "Seeding" for row in rows), sum(
            row["total_done"] for row in rows)

    def version(self):
        return "%s, libtorrent-rasterbar %s" % (self.rpc("daemon.info"), self.rpc("core.get_libtorrent_version"))

    def stop(self):
        if self.helper:
            self.helper.stdin.close()
            self.helper.wait(10)
            self.helper = None
        super().stop()


CLIENTS = {client.name: client for client in (Rtorrent, Qbittorrent, Transmission, Deluge)}
