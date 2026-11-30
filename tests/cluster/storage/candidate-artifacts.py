import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import zipfile

CSI = re.compile(rb'\x1b\[[0-?]*[ -/]*[@-~]')
OSC = re.compile(rb'\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)')
BINARIES = ('coworkerd', 'coworkerd-apiserver', 'coworkerd-launcher', 'coworkerd-threaded', 'workerd')
ALLOWLIST = ('allowlist/coworkerd-syscalls-startup.txt', 'allowlist/coworkerd-syscalls-steady.txt')


class NonEquivalentBuild(RuntimeError):
    pass


def github_download(repository, endpoint, destination):
    # curl writes the HTTP body byte-for-byte. Authorization stays on api.github.com
    # across redirects and the token is only passed over stdin.
    header = f"Authorization: Bearer {os.environ['GH_TOKEN']}\n"
    subprocess.run(['curl', '--fail', '--silent', '--show-error', '--location', '--max-time', '300',
                    '--proto', '=https', '--proto-redir', '=https', '--header', '@-',
                    '--output', str(destination), f'https://api.github.com/repos/{repository}/{endpoint}'],
                   input=header, text=True, check=True)


def verify_checkout(raw_log):
    clean = CSI.sub(b'', OSC.sub(b'', raw_log))
    lines = clean.splitlines()
    checkouts = {match.group(1).decode() for index, line in enumerate(lines) if b'git log -1 --format=%H' in line
                 for following in lines[index + 1:index + 4]
                 if (match := re.search(rb'\b([0-9a-f]{40})\s*$', following))}
    if len(checkouts) != 1:
        raise RuntimeError('Could not identify the Linux job checkout')
    return checkouts.pop()


def verify_archive(archive, digest, size, unpack):
    with archive.open('rb') as stream:
        if archive.stat().st_size != size or 'sha256:' + hashlib.file_digest(stream, 'sha256').hexdigest() != digest:
            raise RuntimeError('CI artifact size or SHA-256 mismatch')
    expected = set(BINARIES + ALLOWLIST)
    receipts = {}
    with zipfile.ZipFile(archive) as bundled, bundled.open('cluster-inputs.tar') as inputs:
        with tarfile.open(fileobj=inputs, mode='r|') as contents:
            for entry in contents:
                if entry.name not in expected:
                    continue
                if not entry.isfile() or entry.name in receipts:
                    raise RuntimeError('Unexpected type or duplicate CI artifact member')
                source = contents.extractfile(entry)
                checksum = hashlib.sha256()
                if unpack:
                    output = unpack / entry.name
                    output.parent.mkdir(exist_ok=True, parents=True)
                    with output.open('xb') as dest:
                        while chunk := source.read(1024*1024):
                            checksum.update(chunk)
                            dest.write(chunk)
                    output.chmod(0o755 if entry.name in BINARIES else 0o644)
                else:
                    while chunk := source.read(1024*1024):
                        checksum.update(chunk)
                receipts[entry.name] = checksum.hexdigest()
    if set(receipts) != expected:
        raise RuntimeError('Required binaries or kernel allowlists are missing')
    return receipts


def verify_build_source(repository, product_head, run_id, job_id):
    with TemporaryDirectory(prefix='candidate-provenance-') as directory:
        response = Path(directory) / 'response'

        def get(endpoint):
            github_download(repository, endpoint, response)
            return json.loads(response.read_bytes())

        run = get(f'actions/runs/{run_id}')
        job = get(f'actions/jobs/{job_id}')
        ci_head = run['head_sha']
        from_review = run['event'] == 'pull_request' and any(pull['number'] == 224 for pull in run['pull_requests'])
        from_main = run['event'] == 'push' and run['head_branch'] == 'main' and ci_head == product_head
        if not (from_review or from_main) or run['path'] != '.github/workflows/ci.yml' or (
                job['run_id'] != run_id or job['head_sha'] != ci_head or job['conclusion'] != 'success'
                or job['name'] != 'Linux build and unit tests' or run['run_attempt'] != job['run_attempt']):
            raise RuntimeError('CI run or Linux build does not match the allowed source and attempt')
        product_tree = get(f'git/commits/{product_head}')['tree']['sha']
        github_download(repository, f'actions/jobs/{job_id}/logs', response)
        raw_log = response.read_bytes()
        checkout_sha = verify_checkout(raw_log)
        checkout = get(f'git/commits/{checkout_sha}')
        review_merge_ref = from_review and ci_head in {parent['sha'] for parent in checkout['parents']}
        if checkout_sha != ci_head and not review_merge_ref:
            raise RuntimeError('The CI checkout does not correspond to its workflow source')
        if checkout['tree']['sha'] != product_tree:
            raise NonEquivalentBuild(f'CI checkout {checkout_sha} has a different tree from {product_head}')
        candidates = get(f'actions/runs/{run_id}/artifacts')['artifacts']
        matches = [item for item in candidates if item['name'] == 'cluster-inputs' and not item['expired']]
        if len(matches) != 1:
            raise RuntimeError('Expected one unexpired cluster-inputs artifact')
        item = matches[0]
        source = item.get('workflow_run') or {}
        if source.get('head_sha') != ci_head or source.get('id') != run_id or not re.fullmatch(
                r'sha256:[0-9a-f]{64}', item.get('digest') or ''):
            raise RuntimeError('CI artifact source or digest mismatch')
        return {'productHead': product_head, 'productTree': product_tree, 'ciCheckout': checkout_sha,
                'ciBuildHead': ci_head, 'ciEvent': run['event'], 'ciRun': run_id, 'ciJob': job_id,
                'runAttempt': job['run_attempt'], 'ciLogSha256': hashlib.sha256(raw_log).hexdigest(),
                'ciLogEscapeBytes': raw_log.count(b'\x1b'), 'inputArtifact': item['id'],
                'inputZipSha256': item['digest'], 'inputZipBytes': item['size_in_bytes']}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('repository')
    parser.add_argument('head')
    parser.add_argument('run', type=int)
    parser.add_argument('job', type=int)
    parser.add_argument('receipt', type=Path)
    parser.add_argument('archive', type=Path)
    parser.add_argument('--unpack', type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r'[0-9A-Za-z_.-]+/[0-9A-Za-z_.-]+', args.repository) or not re.fullmatch(r'[0-9a-f]{40}', args.head):
        raise ValueError('Invalid repository or candidate head')
    args.receipt.parent.mkdir(parents=True, exist_ok=True)

    receipt = verify_build_source(args.repository, args.head, args.run, args.job)
    scratch = args.archive
    if not args.archive.exists():
        scratch = args.archive.with_suffix('.partial')
        github_download(args.repository, f"actions/artifacts/{receipt['inputArtifact']}/zip", scratch)
    receipt['runtimeMembersSha256'] = verify_archive(scratch, receipt['inputZipSha256'], receipt['inputZipBytes'], args.unpack)
    if scratch != args.archive:
        scratch.replace(args.archive)
    args.receipt.write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')


if __name__ == '__main__':
    main()
