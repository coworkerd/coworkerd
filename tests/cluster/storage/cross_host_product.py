"""Coworkerd probes on the test network created by cross-host-storage.py."""

import concurrent.futures
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time


def run_product(product_image, hosts, sources, local, temporary_dirs, network, stamp, store_image,
                base_local, ip, nodeip, remote, bash, ssh_opts, parallel, partition, operate,
                take_over_only=False, partition_only=False, disk_fault=None):
    root = temporary_dirs
    image = store_image
    trial = sources.parents[2]
    cli = trial / "cli" / "bin" / "cowctl.mjs"
    images={h:remote(h,bash(["docker","image","inspect",product_image,"--format","{{.Id}}"])).stdout.strip() for h in hosts}
    assert len(set(images.values()))==1
    candidate=next(iter(images.values()))
    print(json.dumps({"stage":"product-image","digest":candidate}),flush=True)
    ownership=f"{network}-{stamp}-private"
    nodevolume=f"{network}-{stamp}-node"
    scratch=f"{network}-{stamp}-scratch"
    for h in hosts:
        remote(h,bash(["docker","volume","create",ownership]))
        remote(h,bash(["docker","volume","create",nodevolume]))
    remote(hosts[0],bash(["docker","volume","create",scratch]))
    secret_mount=["-v",ownership+":/var/lib/coworkerd-secrets"]
    remote(hosts[0],bash(["docker","run","--rm","--network","none",*secret_mount,
        "-v",scratch+":/var/lib/coworkerd-storage",candidate,"secrets"]))
    def copy_node_only(i):
        src_cmd=bash(["docker","run","--rm","--network","none","--user","0",*secret_mount,
            "--entrypoint","tar",candidate,"-C","/var/lib/coworkerd-secrets","-cf","-",f"nodes/node-{i+1}"])
        dst_cmd=bash(["docker","run","--rm","-i","--network","none","--user","0",*secret_mount,
            "--entrypoint","tar",candidate,"-C","/var/lib/coworkerd-secrets","-xpf","-"])
        with subprocess.Popen(ssh_opts+[hosts[0],src_cmd],stdout=subprocess.PIPE,stderr=subprocess.DEVNULL) as sender:
            p=subprocess.run(ssh_opts+[hosts[i],dst_cmd],stdin=sender.stdout,stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,timeout=45)
            sender.stdout.close()
            if p.returncode or sender.wait(timeout=15): raise RuntimeError("node identity copy failed")
    parallel([lambda i=i: copy_node_only(i) for i in [1,2]])
    names = [f"rustfs-{n}:{ip(n)}" for n in range(1,5)] + [f"node-{n}-peer:{nodeip(n)}" for n in range(1,4)]
    access_hosts = [arg for name in names+["storage:"+ip(1)] for arg in ["--add-host",name]]
    h0 = hosts[0]
    d = next(d for h,d in root if h==h0)
    fixtures = sources
    for src,dest in [("rustfs-setup.sh","setup.sh"),("rustfs-deploy-policy.json","rustfs-deploy-policy.json"),
        ("rustfs-node-policy.json","rustfs-node-policy.json")]:
        remote(h0,f"umask 022; cat > {d}/{dest}",(fixtures/src).read_text())
    setup_files=[token for fname in ["setup.sh","rustfs-deploy-policy.json","rustfs-node-policy.json"]
        for token in ["-v",f"{d}/{fname}:/acceptance/{fname}:ro"]]
    remote(h0,bash(["docker","run","--rm","--network",network,*access_hosts,*setup_files,
        "--env-file",d+"/rustfs.env","-v",ownership+":/secrets:ro","--user","10001:10001",
        "--entrypoint","/bin/sh",image,"/acceptance/setup.sh"]),timeout=95)
    print("product IAM policies installed",flush=True)
    configured=["docker","run","--rm","--network",network,*access_hosts]
    init=remote(h0,bash([*configured,*secret_mount,"-e","COWORKERD_STORAGE_ENDPOINT=http://rustfs-1:8333",
        candidate,"init"]),timeout=240)
    for line in init.stdout.splitlines():
        if line.startswith('[init] {"contract"'):
            data=json.loads(line[len('[init] '):])["contract"]
            print(json.dumps({"stage":"product-storage-check","contract":data.get("ok"),
                "conditionalPutAtomic":data.get("conditionalPutAtomic"),"policy":data.get("policy",{}).get("ok")}),flush=True)
            if not (data.get("ok") and data.get("conditionalPutAtomic") and data.get("policy", {}).get("ok")):
                raise RuntimeError("the packaged storage probe failed its contract or identity checks")
            break
    else:
        raise RuntimeError("packaged init did not publish its storage probe record")
    print("three-node product init succeeded",flush=True)
    for i,h in enumerate(hosts):
        n=i+1
        named=f"node-{n}-peer:8934"
        args=["docker","run","-d","--name",nodevolume,"--network",network,"--ip",nodeip(n),*access_hosts,
            "--mount",f"type=volume,source={ownership},target=/var/lib/coworkerd-secrets,volume-subpath=nodes/node-{n},readonly",
            "-v",nodevolume+":/var/lib/coworkerd","-e",f"COWORKERD_STORAGE_ENDPOINT=http://rustfs-{n}:8333",
            "-e",f"COWORKERD_NODE_ID=node-{n}","-e",f"COWORKERD_PEER_ADDRESS={named}",
            "-e",f"COWORKERD_PEER_LISTEN_ADDRESS={named}","--init","--cpus=2","-m","3072m",candidate,"node"]
        remote(h,bash(args))
    api=f"{network}-{stamp}-api"
    # The disk-pressure run measures deployment through a healthy member of
    # the set while another member exhausts its dedicated volume.
    api_gateway = 1 if disk_fault is not None else 4
    print(json.dumps({"stage": "product-control-storage", "gateway": api_gateway}), flush=True)
    args=["docker","run","-d","--name",api,"--network",network,"--ip",nodeip(4),*access_hosts,
        "--mount",f"type=volume,source={ownership},target=/var/lib/coworkerd-secrets,volume-subpath=apiserver,readonly",
        "-e",f"COWORKERD_STORAGE_ENDPOINT=http://rustfs-{api_gateway}:8333","--init","-m","768m",candidate,"apiserver"]
    remote(h0,bash(args))
    api_port=base_local+30
    ingress=[base_local+20+n for n in range(1,4)]
    admin=remote(h0,bash(["docker","run","--rm","--network","none","--user","0",*secret_mount,"--entrypoint","cat",candidate,
        "/var/lib/coworkerd-secrets/apiserver/admin-credential"])).stdout.strip()
    def product_get(port,path,token=None):
        conn=http.client.HTTPConnection("127.0.0.1",port,timeout=9)
        try:
            conn.request("GET",path,headers={"Authorization":"Bearer "+token} if token else {})
            with conn.getresponse() as r: return r.status,r.read()
        finally: conn.close()
    before=time.monotonic()
    known=[]
    while time.monotonic()-before<100:
        try:
            status,body=product_get(api_port,"/v1/status",admin)
            if status==200:
                known=json.loads(body).get("nodes",[])
                if len(known)==3:break
        except OSError: pass
        time.sleep(2)
    present=sorted(n.get("nodeId") for n in known)
    print(json.dumps({"stage":"membership","nodes":present}),flush=True)
    if len(known)!=3: raise RuntimeError("product membership was incomplete")
    if not (trial/"cli/node_modules").exists(): raise RuntimeError("Cowctl dependencies are not ready")
    example=trial/"examples"/"durable-counter"
    workspace=Path(local)/"durable-counter"
    shutil.copytree(example,workspace)
    wrangler=workspace/"wrangler.jsonc"
    worker=json.loads(wrangler.read_text())
    worker.pop("d1_databases",None)
    wrangler.write_text(json.dumps(worker))
    worker_source = """import { DurableObject } from 'cloudflare:workers';
export class Counter extends DurableObject {
  async fetch(request) {
    const id = new URL(request.url).searchParams.get('id');
    if (!id) return new Response('__TEST_VERSION__');
    const key = 'write/' + id;
    if (request.method === 'POST') await this.ctx.storage.put(key, id);
    return Response.json({ id: await this.ctx.storage.get(key) ?? null });
  }
}
export default { fetch(request, env) { return env.COUNTERS.getByName('cross-host').fetch(request); } };
"""
    def write_worker(version):
        (workspace/"src/index.js").write_text(worker_source.replace("__TEST_VERSION__", version))

    write_worker("v1")
    settings={"controlPlane":f"http://127.0.0.1:{api_port}","ingress":f"http://127.0.0.1:{ingress[0]}","tenant":"cow318"}
    (workspace/"cowctl.json").write_text(json.dumps(settings))
    def cowctl(args,token, trace=None):
        command = ["node"]
        env = {**os.environ, "COWCTL_TOKEN": token}
        if trace is not None:
            command.extend(["--import", str(sources/"cross-host-control-trace.mjs")])
            env["COWORKERD_TRIAL_CONTROL"] = settings["controlPlane"]
        p=subprocess.run([*command,str(cli),*args],cwd=workspace,env=env,
            capture_output=True,text=True,timeout=90)
        if trace is not None:
            prefix = "cow318-control "
            trace.extend(json.loads(line[len(prefix):]) for line in p.stderr.splitlines()
                if line.startswith(prefix))
        if p.returncode:
            err=p.stderr.replace(token,"<redacted>")
            raise RuntimeError("cowctl command failed: "+err[-650:])
        return p.stdout
    cowctl(["tenant","create","cow318"],admin)
    issued=cowctl(["credential","create","--tenant","cow318"],admin)
    tenant=issued.strip().splitlines()[-1].strip()
    if len(tenant)<15 or len(tenant)>220: raise RuntimeError("unrecognized tenant credential shape")
    cowctl(["deploy","--no-wait"],tenant)
    print("product durable example deployed",flush=True)
    method_path="/cow318/durable-counter"
    before=time.monotonic()
    while time.monotonic()-before<75:
        try:
            if all(product_get(port,method_path)[0]==200 for port in ingress): break
        except OSError: pass
        time.sleep(2)
    else: raise RuntimeError("deployment did not converge through all three ingresses")

    def write(port, id):
        conn=http.client.HTTPConnection("127.0.0.1",port,timeout=20)
        try:
            conn.request("POST",method_path+"?id="+id)
            with conn.getresponse() as r:
                payload = r.read()
                replied = json.loads(payload).get("id") if r.status==200 else None
                return {"id":id,"status":r.status,"acknowledged":r.status==200 and replied==id}
        except (OSError,http.client.HTTPException):
            return {"id":id,"status":0,"acknowledged":False}
        finally:
            conn.close()
    def valid(port,id):
        try:
            code,body=product_get(port,method_path+"?id="+id)
            return code==200 and json.loads(body).get("id")==id
        except (OSError, http.client.HTTPException):
            return False
    def check_matches(ids):
        return all(valid(port,id) for port in ingress for id in ids)

    def write_readback(port, key):
        try:
            status, body = product_get(port, method_path + "?id=" + key)
            value = json.loads(body).get("id") if status == 200 else None
        except (OSError, http.client.HTTPException, ValueError):
            return {"status": 0, "state": "unavailable"}
        state = "unavailable"
        if status == 200:
            state = "present" if value == key else "absent" if value is None else "unexpected"
        return {"status": status, "state": state}

    base=[write(port,f"baseline-{i}") for i,port in enumerate(ingress)]
    print(json.dumps({"stage":"product-baseline","writes":base,"perGatewayConsistent":check_matches([w["id"] for w in base])}),flush=True)
    assert all(w["acknowledged"] for w in base) and check_matches([w["id"] for w in base])
    ledger=[w["id"] for w in base]
    management=remote(h0,bash(["docker","run","--rm","--network","none","--user","0",*secret_mount,
        "--entrypoint","cat",candidate,"/var/lib/coworkerd-secrets/init/management-token"])).stdout.strip()
    def inspect(node_port):
        status, body = product_get(node_port,"/__coworkerd/state",management)
        if status!=200: return {"http":status}
        doc=json.loads(body)
        held=doc.get("durableShards",{}).get("held",{}).get("namespaces",{})
        positions=[(namespace,row.get("shard"),row.get("epoch")) for namespace,state in held.items()
            for row in state.get("shards",[])]
        active = doc.get("deployment", {}).get("activeVersions", {})
        return {"held": positions, "activeVersion": active.get("cow318/durable-counter", {}).get("versionId")}
    def snapshot(label):
        with concurrent.futures.ThreadPoolExecutor() as pool:
            samples=list(pool.map(inspect,ingress))
        owners={}
        for i,sample in enumerate(samples):
            for ns,shard,epoch in sample.get("held",[]):
                owners.setdefault((ns,shard),[]).append((i+1,epoch))
        overlaps=[{"namespaceTag":hashlib.sha256(ns.encode()).hexdigest()[:12],"shard":shard,
            "claims":claims} for (ns,shard),claims in owners.items() if len(claims)>1]
        print(json.dumps({"stage":"product-shard-snapshot","label":label,"holdersSeen":len(owners),
            "readableNodes":sum("held" in s for s in samples),"overlaps":overlaps,
            "activeVersions":[x.get("activeVersion") for x in samples]}),flush=True)
        if not owners or not all("held" in sample for sample in samples):
            raise RuntimeError("the ownership snapshot is incomplete")
        return overlaps
    revision_failures = []
    def check_revisions(label):
        probe = subprocess.run(["node", str(sources/"cross-host-probe.mjs"),
            str(Path(local)/"config.json"), "product-revisions"], capture_output=True, text=True, timeout=120)
        if not probe.stdout:
            raise RuntimeError("the revision probe did not publish a result")
        report = json.loads(probe.stdout)
        report["label"] = label
        print(json.dumps(report), flush=True)
        if probe.returncode:
            revision_failures.append(label)
    assert not snapshot("healthy")
    check_revisions("healthy")
    if take_over_only:
        claims = [(index, row) for index, port in enumerate(ingress) for row in inspect(port).get("held", [])]
        if len(claims) != 1:
            raise RuntimeError("the test object did not have exactly one holder")
        old_owner, (namespace, shard, old_epoch) = claims[0]
        survivors = [index for index in range(3) if index != old_owner]
        old_host = hosts[old_owner]
        stopped_owner = False
        new_claim = None
        operate(3, ["pause"])
        try:
            remote(old_host, bash(["docker", "stop", "-t", "35", nodevolume]), timeout=65)
            stopped_owner = True
            deadline = time.monotonic() + 160
            while time.monotonic() < deadline:
                for index in survivors:
                    try:
                        if not valid(ingress[index], ledger[0]):
                            continue
                        entries = inspect(ingress[index]).get("held", [])
                    except (OSError, http.client.HTTPException):
                        continue
                    for ns, sh, epoch in entries:
                        if (ns, sh) == (namespace, shard) and int(epoch) > int(old_epoch):
                            new_claim = (index, epoch)
                            break
                    if new_claim:
                        break
                if new_claim:
                    break
                time.sleep(2)
            if new_claim is None:
                raise RuntimeError("no new shard owner took over while the storage member was paused")
            result = write(ingress[new_claim[0]], "handoff-while-paused")
            if not result["acknowledged"]:
                raise RuntimeError("the new owner did not acknowledge a write while storage was degraded")
            ledger.append(result["id"])
            print(json.dumps({"stage":"product-owner-handoff","oldNode":old_owner+1,"oldEpoch":old_epoch,
                "newNode":new_claim[0]+1,"newEpoch":new_claim[1],"write":result}),flush=True)
        finally:
            operate(3, ["unpause"])
            if stopped_owner:
                remote(old_host, bash(["docker", "start", nodevolume]))
        deadline = time.monotonic() + 95
        while time.monotonic() < deadline and not check_matches(ledger):
            time.sleep(2)
        if not check_matches(ledger):
            raise RuntimeError("the post-handoff read-back did not match all acknowledged writes")
        assert not snapshot("owner-handoff-healed")
        check_revisions("owner-handoff-healed")
        if revision_failures:
            raise RuntimeError("gateway revision read-back failed for " + ", ".join(revision_failures))
        return
    version_failures = []

    def worker_state():
        status, body = product_get(api_port, "/v1/tenants/cow318/workers/durable-counter", tenant)
        if status != 200:
            raise RuntimeError(f"Worker version state returned HTTP {status}")
        state = json.loads(body)
        return state["activeVersion"], sorted(v["versionId"] for v in state["versions"])

    def experiment(name, down, up):
        active_before, versions_before = worker_state()
        write_worker(name)
        began=time.time()
        started=[]
        def workload():
            for i in range(12):
                at=time.time()
                receipt=write(ingress[i%3],f"{name}-{i}")
                receipt.update(startedAtMs=round(at*1000),endedAtMs=round(time.time()*1000))
                started.append(receipt)
                time.sleep(0.4)
        def deployment():
            trace = []
            try:
                cowctl(["deploy","--no-wait","--version",name],tenant,trace)
                return {"ok": True, "requests": trace}
            except RuntimeError as error:
                match = re.search(r"[A-Z][A-Z_]+:", str(error))
                return {"ok": False, "code": match.group()[:-1] if match else "unknown", "requests": trace}
        gateway_status = None
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            writes=pool.submit(workload)
            time.sleep(0.5)
            try:
                down()
                active=time.time()
                moved=pool.submit(deployment)
                if name == "network-partition" and partition_only:
                    # Probe from the actual control-plane container. A
                    # readiness error still proves the HTTP path is reachable.
                    command = (
                        "exec 3<>/dev/tcp/rustfs-4/8333 && "
                        "printf 'GET /health/ready HTTP/1.1\\r\\nHost: rustfs-4:8333\\r\\n"
                        "Connection: close\\r\\n\\r\\n' >&3 && "
                        "IFS= read -r line <&3 && printf '%s\\n' \"$line\""
                    )
                    check = remote(h0, bash(["docker", "exec", api, "timeout", "4", "bash", "-c", command]),
                        check=False, timeout=12)
                    match = re.match(r"HTTP/\d\.\d ([1-5]\d\d)", check.stdout)
                    gateway_status = int(match.group(1)) if match else 0
                time.sleep(8)
            finally:
                up()
                healing=time.time()
            writes.result()
            deployed=moved.result()
        ledger.extend(w["id"] for w in started if w["acknowledged"])
        deadline=time.monotonic()+110
        while time.monotonic()<deadline:
            if check_matches(ledger): break
            time.sleep(4)
        else:
            print(json.dumps({"stage":"product-missing-after-heal","fault":name}),flush=True)
            raise RuntimeError("one or more acknowledged Durable Object writes could not be read after healing")
        assert not snapshot(name+"-healed")
        check_revisions(name+"-healed")
        print(json.dumps({"stage":"product-fault","fault":name,"faultStartedAtMs":round(began*1000),
            "faultActiveAtMs":round(active*1000),"healingAtMs":round(healing*1000),"writes":started,
            "deploymentAcknowledged":deployed["ok"],"deploymentCode":deployed.get("code"),
            "deploymentRequests":deployed["requests"],"controlPlaneGatewayReadiness":gateway_status,
            "acknowledgedAcrossAllGateways":len(ledger)}),flush=True)

        active_after, versions_after = worker_state()
        retry = None
        if not deployed["ok"] and active_after == active_before and versions_after == versions_before:
            retry = deployment()
        expected_versions = sorted([*versions_before, name])
        deadline = time.monotonic() + 90
        serving = []
        while time.monotonic() < deadline:
            try:
                serving = [product_get(port, method_path) == (200, name.encode()) for port in ingress]
                if all(serving):
                    break
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(2)
        active_final, versions_final = worker_state()
        reads_match = check_matches(ledger)
        for write_result in started:
            if write_result["acknowledged"]:
                continue
            key = write_result["id"]
            readback = [write_readback(port, key) for port in ingress]
            print(json.dumps({"stage": "product-write-outcome-after-heal", "fault": name, "key": key,
                "writeStatus": write_result["status"], "readback": readback}), flush=True)
            states = {read["state"] for read in readback}
            if states not in ({"present"}, {"absent"}):
                version_failures.append(name + ": " + key + " read-back incomplete or inconsistent")
        print(json.dumps({"stage": "product-deploy-recovery", "fault": name,
            "activeBefore": active_before, "activeAfterFault": active_after,
            "versionPresentAfterFault": name in versions_after, "retried": retry is not None,
            "retryAcknowledged": retry["ok"] if retry else None,
            "retryRequests": retry["requests"] if retry else [],
            "activeFinal": active_final, "singleNewVersion": versions_final == expected_versions,
            "servingNewVersion": serving, "acknowledgedKeysReadable": reads_match}), flush=True)
        if not (active_final == name and versions_final == expected_versions
                and len(serving) == len(ingress) and all(serving) and reads_match):
            version_failures.append(name)
        assert not snapshot(name+"-deployment-final")
        check_revisions(name+"-deployment-final")

    if disk_fault is not None:
        experiment("member-disk-full", *disk_fault)
    else:
        if not partition_only:
            experiment("member-restart",lambda:operate(4,["kill"]),lambda:operate(4,["start"]))
            experiment("member-pause",lambda:operate(3,["pause"]),lambda:operate(3,["unpause"]))
        experiment("network-partition",lambda:partition(True),lambda:partition(False))
        if not partition_only:
            experiment("store-restart",
                lambda:parallel([lambda n=n:operate(n,["stop","-t","2"]) for n in range(1,5)]),
                lambda:parallel([lambda n=n:operate(n,["start"]) for n in range(1,5)]))
    if revision_failures:
        raise RuntimeError("gateway revision read-back failed for " + ", ".join(revision_failures))
    if version_failures:
        raise RuntimeError("deployment recovery failed for " + ", ".join(version_failures))
