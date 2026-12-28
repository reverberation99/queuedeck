"""Local measurements for deployments without a Docker daemon connection."""
import os
import time
from pathlib import Path


def _number(name):
    try:
        return int((Path('/sys/fs/cgroup') / name).read_text().strip())
    except (OSError, ValueError):
        return None


def _size(root):
    total = 0
    for directory, _, files in os.walk(root):
        for name in files:
            try:
                total += os.stat(os.path.join(directory, name), follow_symlinks=False).st_size
            except OSError:
                continue
    return total


def local_usage():
    used = _number('memory.current')
    limit = _number('memory.max')
    cpu = None
    try:
        def sample():
            fields = dict(line.split() for line in Path('/sys/fs/cgroup/cpu.stat').read_text().splitlines())
            return int(fields['usage_usec']), time.monotonic()
        u0, t0 = sample()
        time.sleep(0.1)
        u1, t1 = sample()
        cpu = round(max(0, u1 - u0) / (t1 - t0) / 10000, 2)
    except (KeyError, ValueError, OSError):
        pass
    return dict(ok=True, status='running', running=True, container_name=os.getenv('HOSTNAME'),
                cpu_percent=cpu, mem_used=used, mem_limit=limit,
                mem_percent=100 * used / limit if limit and used is not None else None,
                app_size=_size('/app'), data_size=_size(Path(os.environ.get('DB_PATH', '/data/queuedb.sqlite')).parent))
