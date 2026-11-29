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

    with TemporaryDirectory(prefix='candidate-provenance-') as directory:
        temp = Path(directory) / 'response'

        def get(endpoint):
            github_download(args.repository, endpoint, temp)
            return json.loads(temp.read_bytes())

        run = get(f'actions/runs/{args.run}')
        job = get(f'actions/jobs/{args.job}')
        if run['head_sha'] != args.head or run['event'] != 'pull_request' or job['run_id'] != args.run or (
                job['head_sha'] != args.head or job['conclusion'] != 'success' or job['name'] != 'Linux build and unit tests'
                or run['run_attempt'] != job['run_attempt']):
            raise RuntimeError('CI run or Linux build does not match the requested candidate and attempt')
        product = get(f'git/commits/{args.head}')
        github_download(args.repository, f'actions/jobs/{args.job}/logs', temp)
        raw_log = temp.read_bytes()
        checkout_sha = verify_checkout(raw_log)
        checkout = get(f'git/commits/{checkout_sha}')
        if checkout['tree']['sha'] != product['tree']['sha'] or (
                checkout_sha != args.head and args.head not in {parent['sha'] for parent in checkout['parents']}):
            raise RuntimeError('The CI checkout is not the requested candidate tree')
        artifacts = get(f'actions/runs/{args.run}/artifacts')['artifacts']
        matches = [item for item in artifacts if item['name'] == 'cluster-inputs' and not item['expired']]
        if len(matches) != 1:
            raise RuntimeError('Expected one unexpired cluster-inputs artifact')
        item = matches[0]
        if item.get('workflow_run', {}).get('head_sha') != args.head:
            raise RuntimeError('CI artifact candidate mismatch')
        if not args.archive.exists():
            scratch = args.archive.with_suffix('.partial')
            github_download(args.repository, f"actions/artifacts/{item['id']}/zip", scratch)
        else:
            scratch = args.archive
        members = verify_archive(scratch, item['digest'], item['size_in_bytes'], args.unpack)
        if scratch != args.archive:
            scratch.replace(args.archive)
        receipt = {'productHead': args.head, 'productTree': product['tree']['sha'], 'ciCheckout': checkout_sha,
                   'ciRun': args.run, 'ciJob': args.job, 'runAttempt': job['run_attempt'],
                   'ciLogSha256': hashlib.sha256(raw_log).hexdigest(), 'ciLogEscapeBytes': raw_log.count(b'\x1b'),
                   'inputArtifact': item['id'], 'inputZipSha256': item['digest'], 'inputZipBytes': item['size_in_bytes'],
                   'runtimeMembersSha256': members}
        args.receipt.write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')


if __name__ == '__main__':
    main()
