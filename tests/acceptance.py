#!/usr/bin/env python3
"""Professor's 13 acceptance rows, run in an isolated temporary directory."""
import concurrent.futures
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PORT = '5000'
LOAD = sys.argv[1:] == ['--load']
if sys.argv[1:] not in ([], ['--load']):
    sys.exit('Usage: test_all.sh [--load]')

class Blocked(Exception):
    pass

class Harness:
    def __init__(self, directory):
        self.dir = Path(directory)
        self.server = self.worker = None
        self.handles = []

    def run(self, *args, timeout=4):
        return subprocess.run(args, cwd=self.dir, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, timeout=timeout)

    def client(self, *args, timeout=4):
        return self.run('./client', '127.0.0.1', PORT, *args, timeout=timeout)

    def submit(self, command, timeout):
        p = self.client('submit', command, str(timeout))
        text = p.stdout.decode().strip()
        assert p.returncode == 0 and re.fullmatch(r'T5-[0-9]+', text), (p.returncode, text, p.stderr)
        return text

    def status(self, job, state):
        p = self.client('status', job)
        assert p.returncode == 0 and p.stdout == (job + ' ' + state + '\n').encode(), (p.stdout, p.stderr)

    def fetch(self, job, expected):
        p = self.client('fetch', job)
        assert p.returncode == 0 and p.stdout == expected, (p.stdout, p.stderr)

    def start(self, name, *args):
        log = open(self.dir / (name + '.log'), 'ab', buffering=0)
        self.handles.append(log)
        return subprocess.Popen(['./' + name, *args], cwd=self.dir, stdout=log,
                                stderr=subprocess.STDOUT, start_new_session=True)

    def stop(self, proc, sig=signal.SIGTERM, limit=2):
        if proc and proc.poll() is None:
            os.killpg(proc.pid, sig)
            try:
                proc.wait(timeout=limit)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait(timeout=3)
                raise AssertionError('process did not stop within 2 seconds')

    def cleanup(self):
        for proc in (self.worker, self.server):
            try:
                self.stop(proc)
            except (ProcessLookupError, AssertionError):
                pass
        for log in self.handles:
            log.close()

    def start_both(self):
        self.server = self.start('server', PORT)
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if self.server.poll() is not None:
                raise AssertionError('server exited during startup')
            try:
                with socket.create_connection(('127.0.0.1', int(PORT)), timeout=.1):
                    break
            except OSError:
                time.sleep(.05)
        else:
            raise AssertionError('server did not listen')
        self.worker = self.start('worker', '127.0.0.1', PORT, '1')
        time.sleep(.3)
        assert self.worker.poll() is None, 'worker exited during startup'

    def finished(self, job, seconds):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            p = self.client('status', job)
            if p.returncode == 0 and p.stdout == (job + ' DONE 0\n').encode():
                return
            time.sleep(.1)
        raise AssertionError('job did not finish: ' + job)

    def no_process(self, command):
        p = self.run('pgrep', '-xf', command)
        assert p.returncode == 1, ('process remains or pgrep failed', p.stdout, p.stderr)

    def rows(self, row):
        if row == 2:
            j = self.submit('echo hello', 10); time.sleep(2)
            self.status(j, 'DONE 0'); self.fetch(j, b'hello\n')
        elif row == 3:
            a = self.submit('exit 3', 10); b = self.submit('ls /nonexistent', 10); time.sleep(2)
            self.status(a, 'DONE 3'); self.status(b, 'DONE 2'); self.fetch(a, b'')
            p = self.client('fetch', b); assert p.returncode == 0 and b'No such file' in p.stdout
        elif row == 4:
            j = self.submit('sleep 100', 2); time.sleep(4)
            self.status(j, 'KILLED TIMEOUT'); self.no_process('sleep 100')
        elif row == 5:
            j = self.submit('sleep 30', 60); time.sleep(1); self.status(j, 'RUNNING')
            p = self.client('cancel', j); assert p.returncode == 0 and p.stdout == (j + ' CANCELLED\n').encode()
            self.status(j, 'CANCELLED'); self.no_process('sleep 30')
        elif row == 6:
            start = time.monotonic(); ids = [self.submit('sleep 3', 10) for _ in range(3)]
            while time.monotonic() - start < 12:
                p = self.run('pgrep', '-xfc', 'sleep 3')
                assert p.returncode in (0, 1) and int(p.stdout.strip() or b'0') <= 1
                if all(self.client('status', j).stdout == (j + ' DONE 0\n').encode() for j in ids): return
                time.sleep(.5)
            raise AssertionError('three jobs did not finish within 12 seconds')
        elif row == 7:
            start = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                ids = list(pool.map(lambda _: self.submit('sleep 2', 10), range(8)))
            assert time.monotonic() - start <= 2 and len(set(ids)) == 8
            for j in ids: self.finished(j, max(.01, 25 - (time.monotonic() - start)))
        elif row == 8:
            with socket.create_connection(('127.0.0.1', int(PORT))) as silent:
                start = time.monotonic(); self.submit('echo x', 10)
                assert time.monotonic() - start <= 2
        elif row == 9:
            p = self.client('status', 'T5-99999')
            assert p.returncode == 2 and p.stdout == b'T5-99999 UNKNOWN\n'
        elif row == 10:
            p = self.run('ps', '-o', 'stat=', '--ppid', str(self.worker.pid))
            assert p.returncode in (0, 1) and not any(x.startswith(b'Z') for x in p.stdout.split())
        elif row == 11:
            # Wait for row 8's job to finish before measuring idle descriptors.
            time.sleep(2)
            counts = [len(list(Path('/proc', str(p.pid), 'fd').iterdir())) for p in (self.server, self.worker)]
            for _ in range(100): self.finished(self.submit('echo hi', 10), 4)
            time.sleep(.5)
            assert counts == [len(list(Path('/proc', str(p.pid), 'fd').iterdir())) for p in (self.server, self.worker)]
        elif row == 12:
            j = self.submit('sleep 30', 60); time.sleep(1)
            self.stop(self.worker); time.sleep(2); self.status(j, 'KILLED SIGNAL 9'); self.no_process('sleep 30')
            self.stop(self.server); self.server = self.start('server', PORT); time.sleep(.5)
            assert self.server.poll() is None
        elif row == 13:
            self.cleanup(); self.server = self.worker = None
            # Dedicated fresh directory: never delete the user's journal.
            with tempfile.TemporaryDirectory(prefix='job-runner-recovery-') as d:
                h = Harness(d)
                for name in ('server', 'worker', 'client'): shutil.copy2(self.dir / name, h.dir / name)
                try:
                    h.start_both(); a = h.submit('echo a', 10); time.sleep(2)
                    b = h.submit('sleep 4', 20); c = h.submit('echo c', 10); time.sleep(1)
                    h.status(a, 'DONE 0'); h.status(b, 'RUNNING'); h.status(c, 'QUEUED')
                    h.stop(h.server, signal.SIGKILL); h.stop(h.worker)
                    h.start_both(); time.sleep(12)
                    for j in (a, b, c): h.status(j, 'DONE 0')
                    h.fetch(a, b'a\n'); h.fetch(c, b'c\n')
                    assert h.submit('echo d', 10) not in (a, b, c)
                finally: h.cleanup()

def main():
    with tempfile.TemporaryDirectory(prefix='job-runner-acceptance-') as d:
        h = Harness(d)
        shutil.copytree(ROOT / 'src', h.dir / 'src')
        shutil.copy2(ROOT / 'Makefile', h.dir / 'Makefile')
        rows = [7, 8] if LOAD else list(range(1, 14))
        failures = 0
        try:
            build = h.run('make', timeout=30)
            if build.returncode:
                print('FAIL 1: clean build failed\n' + build.stderr.decode(errors='replace'))
                for row in rows:
                    if row != 1: print(f'BLOCKED {row}: server/worker build unavailable')
                return 1
            h.start_both()
            assert all((h.dir / name).is_file() for name in ('server', 'worker', 'client'))
            server_log = (h.dir / 'server.log').read_text(errors='replace')
            worker_log = (h.dir / 'worker.log').read_text(errors='replace')
            assert 'server: listening on port 5000' in server_log
            assert 'worker: connected to 127.0.0.1:5000, K=1' in worker_log
            if not LOAD: print('PASS 1: build and startup')
            for row in rows:
                if row == 1: continue
                try:
                    h.rows(row)
                    print(f'PASS {row}')
                except (AssertionError, OSError, subprocess.TimeoutExpired) as exc:
                    failures += 1
                    print(f'FAIL {row}: {exc}')
        except (AssertionError, OSError, subprocess.TimeoutExpired) as exc:
            print(f'FAIL 1: startup: {exc}')
            for row in rows:
                if row != 1: print(f'BLOCKED {row}: startup failed')
            return 1
        finally:
            h.cleanup()
        return int(failures > 0)

if __name__ == '__main__':
    sys.exit(main())
