import json
import subprocess
import tempfile
from pathlib import Path
from urllib.request import urlopen


def capture(sc, name):
    base = sc.uiWebUrl
    api = f"{base}/api/v1/applications/{sc.applicationId}"
    jobs = sc.statusTracker().getJobIdsForGroup(name)
    stages = sorted({int(s) for job in jobs for s in sc.statusTracker().getJobInfo(job).stageIds})
    lines = []
    Path("screenshots").mkdir(exist_ok=True)
    for stage in stages:
        try:
            endpoint = f"{api}/stages/{stage}/0"
            with urlopen(endpoint + "/taskSummary?quantiles=0,0.25,0.5,0.75,1", timeout=10) as r:
                stats = json.load(r)
            Path(f"results/{name}-{stage}.json").write_text(json.dumps(stats, indent=2))
            times = stats.get("duration") or stats["executorRunTime"]
            field = "duration" if stats.get("duration") else "executorRunTime"
            link = f"{base}/stages/stage/?id={stage}&attempt=0"
            lines.append(f"| {name} | {stage} | {field} | " +
                         " | ".join(f"{t:.1f}" for t in times) + " |")
            print(link)
            chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
            with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as profile:
                subprocess.run([chrome, "--headless", "--disable-gpu", "--no-first-run",
                                "--user-data-dir=" + profile, "--window-size=1600,1900",
                                "--virtual-time-budget=4000",
                                f"--screenshot={Path.cwd()}/screenshots/{name}-{stage}.png",
                                link], timeout=35, check=True, stderr=subprocess.DEVNULL)
        except Exception as exc:
            print("UI görüntüsünü əl ilə yoxla:", stage, exc)
    return lines
