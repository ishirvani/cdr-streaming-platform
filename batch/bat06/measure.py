import json
import sys
import time
import subprocess

from pathlib import Path

case,dataset,script,partitions = sys.argv[1:]

cg = Path("/sys/fs/cgroup")

def cpu():
    values = dict(
        line.split()
        for line in (cg/"cpu.stat").read_text().splitlines()
    )
    return int(values["usage_usec"])

def memory_peak():
    return int(
        (cg/"memory.peak").read_text().strip()
    )

quota,period = (
    cg/"cpu.max"
).read_text().split()

assert int(quota)/int(period) == 2

assert int(
    (cg/"memory.max").read_text()
) == 4*1024**3

memory_peak()

out = Path("/work")/case

assert not out.exists()

cpu_before = cpu()
start = time.monotonic()

subprocess.run([
    "/opt/spark/bin/spark-submit",
    "--master", "local[2]",
    "--driver-memory", "2g",
    "--conf", "spark.jars.ivy=/tmp/.ivy2",
    "--conf", "spark.driver.host=127.0.0.1",
    "--conf", "spark.driver.bindAddress=127.0.0.1",
    "/work/"+script,
    "/input",
    str(out)
],check=True)

elapsed = time.monotonic()-start

cpu_seconds = (cpu()-cpu_before)/1_000_000

peak_bytes = memory_peak()

summary = json.loads(
    (out/dataset/"summary.json").read_text()
)

expected = {
    "dev":10000,
    "standard":1000000
}

assert summary["raw"] == expected[dataset]

assert summary["valid_unique"] == expected[dataset]

assert summary["rejected"] == 0
assert summary["duplicates"] == 0

output_files = [
    p for p in out.rglob("*")
    if p.is_file()
]

result = {
    "case":case,
    "dataset":dataset,
    "shuffle_partitions":int(partitions),
    "records":summary["raw"],
    "wall_seconds":round(elapsed,3),
    "cpu_seconds":round(cpu_seconds,3),
    "cpu_percent_of_limit":round(
        100*cpu_seconds/(elapsed*2),2
    ),
    "peak_memory_bytes":peak_bytes,
    "peak_memory_mib":round(
        peak_bytes/1024**2,2
    ),
    "records_per_second":round(
        summary["raw"]/elapsed,2
    ),
    "raw_gzip_bytes":(
        Path("/input/cdr.jsonl.gz").stat().st_size
    ),
    "output_bytes":sum(
        p.stat().st_size for p in output_files
    ),
    "output_allocated_bytes":sum(
        p.stat().st_blocks*512
        for p in output_files
    ),
    "cell_kpi":summary["cell_kpi"],
    "region_kpi":summary["region_kpi"],
    "alerts":summary["alerts"]
}

with (Path("/work")/(case+".json")).open("x") as f:
    json.dump(result,f,indent=2)

print("BENCHMARK_RESULT:",json.dumps(result))
