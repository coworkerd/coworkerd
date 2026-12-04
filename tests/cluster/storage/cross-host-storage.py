import argparse
import concurrent.futures
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import signal
import subprocess
import tempfile
import time

parser = argparse.ArgumentParser(description="Run RustFS conformance on three test hosts.")
parser.add_argument("--product-image", help="run product qualification with this preloaded amd64 Docker image")
parser.add_argument("--product-takeover-only", action="store_true",
                    help="run the healthy product baseline and the ownership handoff case")
parser.add_argument("--product-partition-only", action="store_true",
                    help="run the healthy product baseline and the storage-member partition case")
parser.add_argument("--partition-sides", action="store_true",
                    help="run the partition twice with writers confined to each side")
parser.add_argument("--member-restart-runs", type=int, choices=range(1, 6),
                    help="run only the standalone member restart case this many times (1–5)")
parser.add_argument("--member-disk-full", action="store_true",
                    help="run only the disk-full case on a bounded temporary member volume")
parser.add_argument("hosts", nargs=3, help="SSH destinations for dedicated Linux test hosts")
args = parser.parse_args()
if args.partition_sides and args.product_image:
    parser.error("choose either the partition-side run or the product run")
if args.member_restart_runs and (args.partition_sides or args.product_image):
    parser.error("--member-restart-runs is a standalone storage run")
if (args.product_takeover_only or args.product_partition_only) and not args.product_image:
    parser.error("a product-only case needs --product-image")
if sum((args.product_takeover_only, args.product_partition_only, args.member_disk_full,
        bool(args.member_restart_runs), args.partition_sides)) > 1:
    parser.error("select one fault subset")
hosts = args.hosts
if len(set(hosts)) != 3 or any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._@-]*", host) for host in hosts):
    parser.error("provide three distinct SSH destinations")
sources = Path(__file__).resolve().parent
image = "sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c"
ssh_opts = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
            "-o", "ExitOnForwardFailure=yes", "-o", "ConnectTimeout=7"]
stamp = secrets.token_hex(4)
network = "rustfs-qualify-" + stamp
network_bridge = "rfq-" + stamp
if args.member_disk_full and args.product_image:
    test_prefix, base_local = "10.217.168", 46880
elif args.member_disk_full:
    test_prefix, base_local = "10.217.167", 46580
elif args.product_partition_only:
    test_prefix, base_local = "10.217.166", 46280
elif args.product_takeover_only:
    test_prefix, base_local = "10.217.165", 45980
elif args.product_image:
    test_prefix, base_local = "10.217.164", 45680
else:
    test_prefix, base_local = "10.217.163", 45380
subnet = test_prefix + ".0/24"


def ip(member):
    return f"{test_prefix}.{10+member}"


def nodeip(node):
    return f"{test_prefix}.{20+node}"


members = {0: [1, 2], 1: [3], 2: [4]}
root = []
processes = []
base_remote = base_local + 100
product_peers = [(n, nodeip(n), 8934) for n in range(1, 4)] if args.product_image else []

def remote(h, cmd, data=None, check=True, timeout=80):
    p = subprocess.run(ssh_opts + [h, cmd], input=data, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout)
    if check and p.returncode:
        raise RuntimeError(f"remote setup stage failed ({p.returncode}): {p.stderr.strip()[-600:]}")
    return p

def bash(tokens):
    return shlex.join(tokens)

def parallel(jobs):
    with concurrent.futures.ThreadPoolExecutor() as pool:
        fs = [pool.submit(f) for f in jobs]
        for f in fs: f.result()

def session(h, options):
    p = subprocess.Popen(ssh_opts + options + ["-N", h], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    processes.append(p)
    return p

with tempfile.TemporaryDirectory(prefix="cow-a-318-") as local:
    access = secrets.token_hex(12)
    secret = secrets.token_hex(24)
    def preflight(i):
        h = hosts[i]
        if remote(h, f"docker network inspect {network}",check=False).returncode == 0:
            raise RuntimeError("a test network by this name already exists")
        dirs = remote(h, "umask 077; mktemp -d /tmp/cow-a-rustfs318.XXXXXXXX").stdout.strip()
        root.append((h,dirs))
        remote(h, f"umask 077; cat > {dirs}/rustfs.env", f"RUSTFS_ACCESS_KEY={access}\nRUSTFS_SECRET_KEY={secret}\n")
        remote(h,bash(["docker","network","create","--label","org.coworkerd.rustfs-conformance="+stamp,"--internal","--subnet",subnet,"-o",f"com.docker.network.bridge.name={network_bridge}",network]))
    def start_proxy(i):
        h=hosts[i]
        dest=[n for n in range(1,5) if n not in members[i]]
        for n in dest:
            remote(h,bash(["sudo","-n","ip","addr","add",ip(n)+"/32","dev",network_bridge]))
        peers = [(n, address, port) for n, address, port in product_peers if n != i + 1]
        for n, address, port in peers:
            remote(h, bash(["sudo", "-n", "ip", "addr", "add", address+"/32", "dev", network_bridge]))
        d=next(d for source,d in root if source==h)
        remote(h,f"umask 077; cat > {d}/relay.py",(sources/"cross-host-relay.py").read_text())
        p=subprocess.Popen(ssh_opts+[h,bash(["python3","-u",d+"/relay.py",*[f"{ip(n)}:{base_remote+n}:8333" for n in dest], *[f"{address}:{base_remote+10+n}:{port}" for n,address,port in peers]])],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        processes.append(p)
        if p.stdout.readline().strip()!="relay ready":
            raise RuntimeError("test proxy could not bind")
    def start_store(i):
        h=hosts[i]
        d=next(d for a,d in root if a==h)
        if remote(h,bash(["docker","image","inspect",image]),check=False).returncode != 0:
            raise RuntimeError("the pinned RustFS image is absent")
        for n in members[i]:
            vol=f"{network}-{stamp}-{n}"
            if args.member_disk_full and n == 4:
                data_mount = ["--tmpfs", "/data:size=256m,mode=0777"]
            else:
                remote(h,bash(["docker","volume","create",vol]))
                data_mount = ["--mount", f"type=volume,source={vol},target=/data"]
            tokens=["docker","run","-d","--name",vol,"--network",network,"--ip",ip(n),"--hostname",f"rustfs-{n}",
                    "--env-file",d+"/rustfs.env","-e","RUSTFS_ADDRESS=:8333","-e","RUSTFS_CONSOLE_ENABLE=false",
                    "-e","RUSTFS_OBS_LOGGER_LEVEL=error","--init","-m","768m",
                    *data_mount,"-e",
                    "RUSTFS_VOLUMES="+" ".join(f"http://rustfs-{j}:8333/data/store" for j in range(1,5))]
            for j in range(1,5):
                tokens.extend(["--add-host",f"rustfs-{j}:{ip(j)}"])
            remote(h,bash(tokens+[image]))
    def cleanup():
        for p in processes:
            if p.stdin is not None:
                p.stdin.close()
                try: p.wait(timeout=6)
                except subprocess.TimeoutExpired: p.terminate()
            elif p.poll() is None: p.terminate()
        for h,d in root:
            for i,nodes in members.items():
                if hosts[i]!=h: continue
                for n in nodes:
                    vol=f"{network}-{stamp}-{n}"
                    remote(h,bash(["docker","rm","-f",vol]),check=False,timeout=15)
                    remote(h,bash(["docker","volume","rm",vol]),check=False,timeout=15)
            if args.product_image:
                for suffix in ("node", "api", "private", "scratch"):
                    item = f"{network}-{stamp}-{suffix}"
                    remote(h, bash(["docker","rm","-f",item]),check=False,timeout=15)
                    remote(h, bash(["docker","volume","rm",item]),check=False,timeout=15)
            inspected = remote(h, bash(["docker","network","inspect",network,"--format",
                '{{index .Labels "org.coworkerd.rustfs-conformance"}}']),check=False,timeout=15)
            if inspected.stdout.strip() == stamp:
                remote(h,bash(["docker","network","rm",network]),check=False,timeout=15)
            remote(h,bash(["rm","-f",d+"/rustfs.env",d+"/relay.py",d+"/setup.sh",d+"/rustfs-deploy-policy.json",d+"/rustfs-node-policy.json"])+" && "+bash(["rmdir",d]),check=False,timeout=15)
    def stopped(_signal_number, _frame):
        raise KeyboardInterrupt()
    signal.signal(signal.SIGTERM, stopped)
    signal.signal(signal.SIGINT, stopped)
    try:
        boot_ids = []
        for host in hosts:
            boot_ids.append(remote(host, "cat /proc/sys/kernel/random/boot_id").stdout.strip())
        if len(set(boot_ids)) != 3 or any(not value for value in boot_ids):
            raise RuntimeError("the trial needs three separate Linux kernels")
        print(json.dumps({"stage": "topology", "hosts": 3, "membersPerHost": list(map(len,members.values())),
            "storeImage": image}), flush=True)
        parallel([lambda i=i: preflight(i) for i in range(3)])
        print("three test bridges created", flush=True)
        for i,h in enumerate(hosts):
            options=[]
            for n in range(1,5):
                if n in members[i]:
                    options.extend(["-L",f"127.0.0.1:{base_local+n}:{ip(n)}:8333"])
                else:
                    options.extend(["-R",f"127.0.0.1:{base_remote+n}:127.0.0.1:{base_local+n}"])
            for n, address, port in product_peers:
                if n == i + 1:
                    options.extend(["-L", f"127.0.0.1:{base_local+10+n}:{address}:{port}",
                                    "-L", f"127.0.0.1:{base_local+20+n}:{address}:8930"])
                else:
                    options.extend(["-R", f"127.0.0.1:{base_remote+10+n}:127.0.0.1:{base_local+10+n}"])
            if args.product_image and i == 0:
                options.extend(["-L", f"127.0.0.1:{base_local+30}:{nodeip(4)}:8940"])
            session(h,options)
        time.sleep(1)
        if any(p.poll() is not None for p in processes): raise RuntimeError("test SSH forwarding failed to bind")
        parallel([lambda i=i: start_proxy(i) for i in range(3)])
        parallel([lambda i=i: start_store(i) for i in range(3)])
        print("four storage members started", flush=True)
        deadline=time.monotonic()+180
        while True:
            statuses=[]
            for n in range(1,5):
                try:
                    conn=http.client.HTTPConnection("127.0.0.1",base_local+n,timeout=2)
                    conn.request("GET","/health/ready")
                    with conn.getresponse() as x: statuses.append(x.status)
                except OSError: statuses.append(0)
                finally: conn.close()
            if statuses==[200]*4: break
            if time.monotonic()>deadline:
                print(f"health never ready: {statuses}",flush=True)
                for i,h in enumerate(hosts):
                    for n in members[i]:
                        v=f"{network}-{stamp}-{n}"
                        p=remote(h,bash(["docker","logs","--tail","10",v]),check=False)
                        for line in (p.stderr+p.stdout).splitlines():
                            line=line.replace(access,"<redacted>").replace(secret,"<redacted>")
                            print(line,flush=True)
                raise SystemExit(2)
            time.sleep(3)
        def operate(member, action):
            i=next(i for i, nodes in members.items() if member in nodes)
            c=f"{network}-{stamp}-{member}"
            remote(hosts[i],bash(["docker",*action,c]))
        def disk_full(enabled):
            target = f"{network}-{stamp}-4"
            # Prove the target is the disposable, size-limited mount before any
            # write. Verify zero free blocks rather than relying on dd's status.
            verify = (
                'test "$(stat -f -c %T /data)" = tmpfs; '
                'set -- $(df -Pk /data | tail -n 1); '
                'test "$2" -eq 262144; '
            )
            if enabled:
                operation = (
                    'dd if=/dev/zero of=/data/.qualification-fill bs=1M count=256 2>/dev/null || :; '
                    'set -- $(df -Pk /data | tail -n 1); test "$4" -eq 0; '
                )
            else:
                operation = (
                    'rm -f /data/.qualification-fill; '
                    'set -- $(df -Pk /data | tail -n 1); test "$4" -gt 0; '
                )
            state = remote(hosts[2], bash(["docker", "exec", target, "sh", "-ec",
                verify + operation + 'printf "%s\n" "$4"']), timeout=30)
            print(json.dumps({"stage": "disk-capacity", "member": 4,
                "full": enabled, "availableKiB": int(state.stdout.strip())}), flush=True)

        def partition(enabled):
            for index, host in enumerate(hosts):
                destinations = [1, 2, 3] if index == 2 else [4]
                # The peer traffic reaches these relay addresses on the host.
                # Leave Coworkerd and its client-to-gateway path on the bridge.
                for source in members[index]:
                    for target in destinations:
                        rule = ["sudo", "-n", "iptables", "-I" if enabled else "-D", "INPUT",
                            "-i", network_bridge, "-s", ip(source), "-d", ip(target), "-p", "tcp",
                            "--dport", "8333", "-m", "comment", "--comment", stamp, "-j", "REJECT"]
                        remote(host, bash(rule), check=enabled)
        for name,data in {"config.json":json.dumps({
            "credential":{"accessKey":access,"secretKey":secret},"ports":[base_local+n for n in range(1,5)]})}.items():
            fd=os.open(f"{local}/{name}",os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
            with os.fdopen(fd,"w") as f: f.write(data)
        if args.product_image:
            from cross_host_product import run_product
            run_product(args.product_image, hosts, sources, local, root, network, stamp, image,
                        base_local, ip, nodeip, remote, bash, ssh_opts, parallel, partition, operate,
                        take_over_only=args.product_takeover_only, partition_only=args.product_partition_only,
                        disk_fault=(lambda: disk_full(True), lambda: disk_full(False)) if args.member_disk_full else None)
            raise SystemExit(0)
        def invoke(phase, previous=None):
            args=["node",str(sources/"cross-host-probe.mjs"),f"{local}/config.json",phase]
            if previous is not None:
                evidence=f"{local}/acknowledged.json"
                with open(evidence,"w") as f: json.dump(previous,f)
                args.append(evidence)
            return subprocess.Popen(args,stdout=subprocess.PIPE,text=True)
        failures = []
        def observations(p, fault=None, unacknowledged=None, unavailable=None):
            results=[]
            phase = None
            rounds = 0
            for line in p.stdout:
                event=json.loads(line)
                print(line,end="",flush=True)
                phase = event.get("phase")
                if "wins" in event:
                    rounds += 1
                    if len(event["wins"]) > 1:
                        failures.append((phase, event["key"], "multiple-winners"))
                    if unacknowledged is not None and not event["wins"]:
                        unacknowledged.append({name: event[name] for name in ("key", "kind", "calls")})
                if event.get("same") is False:
                    if event["wrong"]:
                        failures.append((phase, event["key"], "acknowledged-body-mismatch-or-missing"))
                    elif unavailable is not None:
                        unavailable.add(event["key"])
                    else:
                        failures.append((phase, event["key"], "read-back-unavailable"))
                outcome = event.get("outcome")
                if outcome == "read-unavailable" and unavailable is not None:
                    unavailable.add(event["key"])
                elif outcome in ("read-unavailable", "divergent-read-back", "unexpected-read-back"):
                    failures.append((phase, event["key"], outcome))
                if event.get("stage") == "seed":
                    failures.append((phase, event["kind"], "pre-fault-seed-failed"))
                if event.get("stage")=="traffic-start" and fault:
                    fault()
                for win in event.get("wins",[]):
                    results.append({"key":event["key"],"hash":win["hash"]})
            if p.wait(timeout=10):
                raise RuntimeError("test client failed")
            if phase == "baseline" and (rounds != 8 or len(results) != 8):
                failures.append((phase, "unhealthy-baseline"))
            elif fault and rounds != 10:
                failures.append((phase, "incomplete-fault-workload"))
            return results
        def confirm_after_healing(phase, keys, suffix):
            if not keys:
                return
            unavailable = set()
            observations(invoke(phase + suffix, keys), unavailable=unavailable)
            if unavailable:
                # Preserve the initial unavailable response and settle the
                # read-back once more. A wrong successful read still fails.
                observations(invoke(phase + "-retry" + suffix,
                    [entry for entry in keys if entry["key"] in unavailable]))

        def ready(phase):
            deadline=time.monotonic()+150
            while time.monotonic()<deadline:
                checks=[]
                for n in range(1,5):
                    check = {"gateway": n, "status": 0}
                    try:
                        conn=http.client.HTTPConnection("127.0.0.1",base_local+n,timeout=3)
                        conn.request("GET","/health/ready")
                        with conn.getresponse() as x:
                            check["status"] = x.status
                            data = json.loads(x.read(65536))
                            details = data.get("details", {})
                            storage = details.get("storage", {})
                            facts = {"ready": data.get("ready"), "readQuorum": storage.get("readQuorum"),
                                "writeQuorum": storage.get("writeQuorum"),
                                "lockQuorum": details.get("lock", {}).get("ready")}
                            check.update({k: v for k, v in facts.items() if isinstance(v, bool)})
                    except (OSError, ValueError, http.client.HTTPException):
                        pass
                    finally: conn.close()
                    check["atMs"] = int(time.time()*1000)
                    checks.append(check)
                statuses=[check["status"] for check in checks]
                if statuses==[200]*4:
                    print(json.dumps({"phase":phase,"stage":"gateway-readiness","checks":checks}),flush=True)
                    return True
                time.sleep(3)
            print(json.dumps({"stage":"heal-timeout","statuses":statuses}),flush=True)
            return False
        def note(phase,stage):
            print(json.dumps({"phase":phase,"stage":stage,"atMs":int(time.time()*1000)}),flush=True)
        print("all storage endpoints ready",flush=True)
        previous=observations(invoke("baseline"))
        observations(invoke("baseline-verify",previous))
        phases={
            "member-restart":(lambda: operate(4,["kill"]),lambda: operate(4,["start"])),
            "member-pause-resume":(lambda: operate(3,["pause"]),lambda: operate(3,["unpause"])),
            "link-partition-heal":(lambda: partition(True),lambda: partition(False)),
            "whole-store-restart":(lambda: parallel([lambda n=n:operate(n,["stop","-t","2"]) for n in range(1,5)]),
                lambda: parallel([lambda n=n:operate(n,["start"]) for n in range(1,5)])),
        }
        if args.partition_sides:
            phases = {name: (lambda: partition(True), lambda: partition(False))
                      for name in ("partition-minority", "partition-majority")}
        if args.member_restart_runs:
            restart = phases["member-restart"]
            phases = {f"member-restart-{n}": restart for n in range(1, args.member_restart_runs + 1)}
        if args.member_disk_full:
            phases = {"member-disk-full": (lambda: disk_full(True), lambda: disk_full(False))}
        for phase,(down,up) in phases.items():
            def fault():
                note(phase,"fault-start")
                try:
                    down()
                    note(phase,"fault-active")
                    time.sleep(8)
                finally:
                    up()
                    note(phase,"healing-started")
            unacknowledged = []
            new = observations(invoke(phase), fault, unacknowledged)
            previous.extend(new)
            if not ready(phase): raise RuntimeError("storage readiness was not restored")
            note(phase,"all-gateways-ready")
            confirm_after_healing(phase, previous, "-verify")
            confirm_after_healing(phase, unacknowledged, "-outcomes-verify")
        if failures:
            print(json.dumps({"stage":"conformance-failures","failures":failures}),flush=True)
            raise SystemExit(1)
    finally:
        cleanup()
