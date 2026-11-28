"""Generate the non-experimental flag allowlist from the pinned workerd schema."""
import argparse
import hashlib
import json
from pathlib import Path
import re

from kernel_artifacts import ROOT, checkout_identity, pins

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("output", nargs="?", type=Path, default=ROOT / "common/generated")
parser.add_argument("--checkout", type=Path, default=ROOT / "workerd")
args = parser.parse_args()
pin = pins()
identity = checkout_identity(args.checkout, pin["workerdCommit"])
if identity["workerdTree"] != pin["workerdTree"]:
    parser.error("the workerd checkout does not match the pinned tree")
io = args.checkout / "src/workerd/io"
source = io / "compatibility-date.capnp"
raw = source.read_bytes()
schema = re.sub(r"#[^\n]*", "", raw.decode())
flags = set()
for field in re.findall(r"\w+\s+@\d+\s*:\s*Bool\b[^;]*;", schema):
    if "$experimental" not in field:
        flags.update(re.findall(r'\$compat(?:Enable|Disable)Flag\("([^"\n]+)"\)', field))
flags = sorted(flags)
assert flags and "nodejs_compat" in flags and "enable_request_signal" in flags
value = {"workerdCommit": identity["workerdCommit"],
    "sourceSha256": hashlib.sha256(raw).hexdigest(), "maximumCompatibilityDate":
    (io / "maximum-compatibility-date.txt").read_text().strip(), "flags": flags}
output = args.output
output.mkdir(parents=True, exist_ok=True)
(output / "compatibility-flags.json").write_text(json.dumps(value, indent=2) + "\n")
(output / "compatibility-flags.h").write_text('#pragma once\n#include <array>\nnamespace coworkerd {\n'
    'inline constexpr const char* MAX_COMPATIBILITY_DATE = "' + value['maximumCompatibilityDate'] + '";\n'
    'inline constexpr std::array<const char*, ' + str(len(flags)) + '> COMPATIBILITY_FLAGS = {\n'
    + ''.join('  "' + flag + '",\n' for flag in flags) + '};\n}\n')
print(json.dumps({"flags": len(flags), "sourceSha256": value['sourceSha256']}))
