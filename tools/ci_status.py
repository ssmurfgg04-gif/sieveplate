#!/usr/bin/env python3
import json, subprocess, sys
branch = sys.argv[1]; sha = sys.argv[2] if len(sys.argv) > 2 else None
def api(path):
    r = subprocess.run(["gh","api",path],capture_output=True,text=True)
    try: return json.loads(r.stdout)
    except Exception: return {}
runs = api(f"repos/ssmurfgg04-gif/sieveplate/actions/runs?branch={branch}&per_page=30").get("workflow_runs", [])
if sha: runs = [r for r in runs if r["head_sha"].startswith(sha)]
done = True
for r in runs:
    print(f'{r["name"]:20} {r["head_sha"][:7]} {r["status"]:11} {r["conclusion"] or "-":10} run={r["id"]}')
    if r["status"] != "completed": done = False
    else:
        jobs = api(f'repos/ssmurfgg04-gif/sieveplate/actions/runs/{r["id"]}/jobs').get("jobs", [])
        for j in jobs:
            if j["conclusion"] not in ("success","skipped"):
                print(f'    {j["conclusion"]:9} job: {j["name"]}')
                for s in j["steps"]:
                    if s["conclusion"] == "failure": print(f'        failed step: {s["name"]}')
print("ALL_DONE" if (runs and done) else "PENDING")
