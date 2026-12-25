#!/usr/bin/env python3
"""Find the green CI run that tested exactly one source tree in full.

usage: find-tested-run.py TREE

A full run ends with an artifact named `tested-tree-<tree>` (the last job of ci.yml). Its file says which commit the
run checked out. This prints the address of a run whose record holds against GitHub's own data: the CI workflow of this
repository, not of a fork, completed and successful, and the commit that this run was started for, with exactly this
tree. A run that tested only a part or only documents leaves no record. It exits with 1
when there is none, and then the caller runs everything. Needs `gh` with a token that may read actions and contents.
"""
import io
import json
import os
import re
import subprocess
import sys
import zipfile

WORKFLOW = '.github/workflows/ci.yml'


def api(path):
    return subprocess.run(['gh', 'api', path], check=True, capture_output=True).stdout


def objection(repository, tree, artifact):
    """Why this record does not count, or None."""
    source = artifact['workflow_run']
    if artifact['expired']:
        return 'the record has expired'
    if source['repository_id'] != source['head_repository_id']:
        return 'the run belongs to a fork'
    run = json.loads(api(f'repos/{repository}/actions/runs/{source["id"]}'))
    if run['repository']['full_name'] != repository or run['head_repository']['full_name'] != repository:
        return 'the run belongs to another repository'
    if run['path'].split('@')[0] != WORKFLOW:
        return f'the run is of another workflow: {run["path"]}'
    if (run['status'], run['conclusion']) != ('completed', 'success'):
        return f'the run is {run["status"]}, {run["conclusion"]}'
    with zipfile.ZipFile(io.BytesIO(api(f'repos/{repository}/actions/artifacts/{artifact["id"]}/zip'))) as archive:
        record = json.loads(archive.read('tested-tree.json'))
    if record['tree'] != tree or not re.fullmatch('[0-9a-f]{40}', record['commit']):
        return 'the record names another tree'
    commit = json.loads(api(f'repos/{repository}/git/commits/{record["commit"]}'))
    if commit['tree']['sha'] != tree:
        return f'commit {record["commit"]} has another tree'
    # A pull request is tested as the merge of its head into its base, which GitHub makes and signs, a push as the
    # commit itself.
    heads = {'push': [commit['sha']], 'pull_request': [parent['sha'] for parent in commit['parents'][1:]]}
    if run['head_sha'] not in heads.get(run['event'], []):
        return f'commit {record["commit"]} is not what the run was started for'
    if run['event'] == 'pull_request' and not (
            commit['verification']['verified'] and commit['committer']['email'] == 'noreply@github.com'):
        return f'commit {record["commit"]} is not a merge that GitHub made'
    return None


def main():
    repository, tree = os.environ['GITHUB_REPOSITORY'], sys.argv[1]
    if not re.fullmatch('[0-9a-f]{40}', tree):
        raise SystemExit('expected a tree')
    found = json.loads(api(f'repos/{repository}/actions/artifacts?name=tested-tree-{tree}&per_page=100'))
    for artifact in found['artifacts']:
        if reason := objection(repository, tree, artifact):
            print(f'Run {artifact["workflow_run"]["id"]}: {reason}', file=sys.stderr)
        else:
            print(f'https://github.com/{repository}/actions/runs/{artifact["workflow_run"]["id"]}')
            return
    raise SystemExit(f'No full green run is recorded for tree {tree}')


if __name__ == '__main__':
    main()
