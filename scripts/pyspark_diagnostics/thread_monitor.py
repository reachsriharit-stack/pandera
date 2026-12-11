"""Sample Spark JVM thread dumps during a controlled test run."""
import argparse
import csv
import datetime
import re
import signal
import subprocess
import time
from pathlib import Path

running = True


def stop(*_args):
    global running
    running = False


def command(*args):
    return subprocess.run(args, capture_output=True, text=True, timeout=20, check=True).stdout


def counts(dump):
    names = re.findall(r'^"([^"\n]+)"[^\n]*\btid=', dump, re.MULTILINE)
    if not names:
        raise ValueError('No Java thread headers found')
    return len(names), sum('Worker Monitor' in name for name in names)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--interval', type=float, default=15)
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error('interval must be positive')
    args.output.mkdir(parents=True, exist_ok=True)
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    start = time.monotonic()
    sample = 0
    with (args.output / 'threads.csv').open('w', newline='') as stream, (args.output / 'monitor.log').open('w') as log:
        writer = csv.writer(stream)
        writer.writerow(['timestamp_utc', 'elapsed_seconds', 'pid', 'java_threads', 'worker_monitor_threads', 'status'])
        while running:
            sample += 1
            stamp = datetime.datetime.now(datetime.timezone.utc).isoformat()
            elapsed = round(time.monotonic() - start, 2)
            try:
                listing = command('jcmd', '-l')
                pids = [line.split()[0] for line in listing.splitlines() if re.match(r'^\d+\s', line) and 'org.apache.spark.deploy.SparkSubmit' in line]
                if not pids:
                    writer.writerow([stamp, elapsed, '', '', '', 'no_spark_jvm'])
                for pid in pids:
                    try:
                        dump = command('jcmd', pid, 'Thread.print')
                        (args.output / f'threads-{sample:06d}-{pid}.txt').write_text(dump)
                        total, workers = counts(dump)
                        writer.writerow([stamp, elapsed, pid, total, workers, 'ok'])
                    except (OSError, subprocess.SubprocessError, ValueError) as exc:
                        writer.writerow([stamp, elapsed, pid, '', '', 'sample_failed'])
                        print(stamp, pid, repr(exc), file=log, flush=True)
            except (OSError, subprocess.SubprocessError) as exc:
                writer.writerow([stamp, elapsed, '', '', '', 'discovery_failed'])
                print(stamp, repr(exc), file=log, flush=True)
            stream.flush()
            deadline = time.monotonic() + args.interval
            while running and time.monotonic() < deadline:
                time.sleep(min(0.25, max(0, deadline - time.monotonic())))


if __name__ == '__main__':
    main()
