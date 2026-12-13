"""Submit Streaming jobs to YARN and print verified results and counters."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import shlex
import subprocess
import uuid

from aggregate import format_amount
from verify_results import COUNTER_NAMES, verify_results

JOBS = Path(__file__).resolve().parent


def hdfs(*arguments):
    return subprocess.run(
        ["hdfs", "dfs", *arguments], check=True, capture_output=True, text=True, timeout=60,
    ).stdout


def run_job(input_path, output_path, manifest, combiner):
    command = [
        "mapred", "streaming",
        "-D", "mapreduce.job.name=events-" + ("with-combiner" if combiner else "without-combiner"),
        "-D", "mapreduce.job.reduces=1",
        "-D", "mapreduce.map.speculative=false",
        "-D", "mapreduce.reduce.speculative=false",
        "-files", f"{JOBS / 'mapper.py'},{JOBS / 'aggregate.py'}",
        "-input", input_path,
        "-output", output_path,
        "-mapper", "python3 mapper.py",
        "-reducer", "python3 aggregate.py --final",
    ]
    if combiner:
        command.extend(["-combiner", "python3 aggregate.py"])
    print("+ " + shlex.join(command), flush=True)
    log_lines = []
    with subprocess.Popen(
        ["timeout", "1200", *command], stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True, bufsize=1,
    ) as process:
        for line in process.stdout:
            print(line, end="", flush=True)
            log_lines.append(line)
        if process.wait() != 0:
            raise RuntimeError(f"Hadoop job failed ({process.returncode}); see console output above")
    result_text = hdfs("-cat", output_path + "/part-*")
    report = verify_results(result_text, "".join(log_lines), manifest, combiner)
    report["output_path"] = output_path
    print(f"VERIFIED {report['job_id']}: results and malformed-row counter match the manifest", flush=True)
    print(result_text, end="", flush=True)
    print(f"HDFS output: {output_path}", flush=True)
    return report


def print_comparison(reports):
    plain = reports["without-combiner"]
    combined = reports["with-combiner"]
    if plain["results"] != combined["results"]:
        raise ValueError("Results differ between combiner modes")
    lines = [
        "# Hadoop Streaming: measured combiner comparison", "",
        f"Without combiner: `{plain['job_id']}`  ",
        f"With combiner: `{combined['job_id']}`", "",
        "| Counter | Without combiner | With combiner |",
        "| --- | ---: | ---: |",
    ]
    for name in COUNTER_NAMES:
        lines.append(f"| {name} | {plain['counters'][name]:,} | {combined['counters'][name]:,} |")
    lines.extend([
        "", "Both outputs match each other and the generator manifest.", "",
        "| Event type | Count | Sum amount |", "| --- | ---: | ---: |",
    ])
    for event_type, values in sorted(combined["results"].items()):
        lines.append(f"| {event_type} | {values['count']:,} | {format_amount(values['amount_cents'])} |")
    print("\n".join(lines), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("compare", "with-combiner", "without-combiner"), default="compare")
    parser.add_argument("--input", default="/part1/input/events.csv")
    parser.add_argument("--manifest", default="/part1/metadata/manifest.json", help="HDFS manifest path")
    args = parser.parse_args()
    manifest = json.loads(hdfs("-cat", args.manifest))
    if int(hdfs("-stat", "%b", args.input).strip()) != manifest["size_bytes"]:
        raise ValueError("Input byte size does not match the manifest")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex[:8]
    base_output = f"/part1/output/{run_id}"
    hdfs("-mkdir", "-p", base_output)
    modes = ("without-combiner", "with-combiner") if args.mode == "compare" else (args.mode,)
    reports = {}
    for mode in modes:
        reports[mode] = run_job(
            args.input, base_output + "/" + mode,
            manifest, combiner=(mode == "with-combiner"),
        )
    if args.mode == "compare":
        print_comparison(reports)
    print(f"HDFS outputs saved under {base_output}", flush=True)


if __name__ == "__main__":
    main()
