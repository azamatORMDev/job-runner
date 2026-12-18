#!/usr/bin/env python3
import signal
import select
import socket
import subprocess
import time
import unittest
from pathlib import Path


WORKER = str(Path(__file__).resolve().parent.parent / 'worker')


class WorkerTests(unittest.TestCase):
    def setUp(self):
        self.listener = None
        self.connection = None
        self.process = None
        self.startup_line = None

    def tearDown(self):
        if self.connection is not None:
            self.connection.close()
        if self.listener is not None:
            self.listener.close()
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=3)

    @staticmethod
    def receive_line(connection):
        data = bytearray()
        while True:
            byte = connection.recv(1)
            if not byte:
                raise EOFError('connection closed before newline')
            if byte == b'\n':
                return bytes(data)
            data.extend(byte)

    @staticmethod
    def receive_exact(connection, length):
        data = bytearray()
        while len(data) < length:
            part = connection.recv(length - len(data))
            if not part:
                raise EOFError('connection closed during payload')
            data.extend(part)
        return bytes(data)

    def start_worker(self, capacity=None, acknowledge=True):
        self.listener = socket.socket()
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(('127.0.0.1', 0))
        self.listener.listen(1)
        self.listener.settimeout(5)
        port = self.listener.getsockname()[1]
        command = [WORKER, '127.0.0.1', str(port)]
        if capacity is not None:
            command.append(str(capacity))
        self.process = subprocess.Popen(command, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE)
        self.connection = self.listener.accept()[0]
        self.connection.settimeout(5)
        registration = self.receive_line(self.connection)
        expected = b'WORKER ' + str(capacity if capacity is not None else 1).encode()
        self.assertEqual(registration, expected)
        if acknowledge:
            self.connection.sendall(b'OK\n')
            ready, _, _ = select.select([self.process.stdout], [], [], 5)
            self.assertTrue(ready, 'worker did not print its startup line')
            self.startup_line = self.process.stdout.readline()
            self.assertEqual(
                self.startup_line,
                f'worker: connected to 127.0.0.1:{port}, K={capacity or 1}\n'.encode())
        return port

    def receive_result(self):
        header = self.receive_line(self.connection)
        fields = header.split()
        self.assertGreaterEqual(len(fields), 4, header)
        length = int(fields[-1])
        return header, self.receive_exact(self.connection, length)

    def stop_worker(self, expected_code=0):
        self.process.send_signal(signal.SIGTERM)
        stdout, stderr = self.process.communicate(timeout=3)
        self.assertEqual(self.process.returncode, expected_code, (stdout, stderr))
        return stdout, stderr

    def test_registration_defaults_and_clean_shutdown(self):
        self.start_worker()
        stdout, stderr = self.stop_worker()
        self.assertEqual(stdout, b'')
        self.assertEqual(stderr, b'')

    def test_sigterm_interrupts_registration_handshake(self):
        self.start_worker(acknowledge=False)
        started = time.monotonic()
        stdout, stderr = self.stop_worker()
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual(stdout, b'')
        self.assertEqual(stderr, b'')

    def test_done_status_and_combined_output(self):
        self.start_worker()
        self.connection.sendall(
            b"RUN T5-1 5 printf out; printf err >&2; exit 3\n")
        header, output = self.receive_result()
        self.assertEqual(header, b'RESULT T5-1 DONE 3 6')
        self.assertEqual(output, b'outerr')
        self.stop_worker()

    def test_timeout_kills_job(self):
        self.start_worker()
        started = time.monotonic()
        self.connection.sendall(b'RUN T5-2 1 sleep 30\n')
        header, output = self.receive_result()
        self.assertLess(time.monotonic() - started, 3)
        self.assertEqual(header, b'RESULT T5-2 KILLED TIMEOUT 0')
        self.assertEqual(output, b'')
        self.stop_worker()

    def test_cancel_reports_after_reap(self):
        self.start_worker()
        self.connection.sendall(b'RUN T5-3 30 sleep 30\n')
        time.sleep(0.1)
        self.connection.sendall(b'CANCEL T5-3\n')
        header, output = self.receive_result()
        self.assertEqual(header, b'RESULT T5-3 CANCELLED 0')
        self.assertEqual(output, b'')
        self.stop_worker()

    def test_capacity_runs_two_jobs_concurrently(self):
        self.start_worker(2)
        started = time.monotonic()
        self.connection.sendall(
            b'RUN T5-4 5 sleep 1; printf one\n'
            b'RUN T5-5 5 sleep 1; printf two\n')
        results = [self.receive_result(), self.receive_result()]
        self.assertLess(time.monotonic() - started, 1.8)
        received = {header.split()[1]: (header, output)
                    for header, output in results}
        self.assertEqual(received[b'T5-4'], (b'RESULT T5-4 DONE 0 3', b'one'))
        self.assertEqual(received[b'T5-5'], (b'RESULT T5-5 DONE 0 3', b'two'))
        self.stop_worker()

    def test_output_is_capped_but_excess_is_drained(self):
        self.start_worker()
        self.connection.sendall(b'RUN T5-7 5 head -c 70000 /dev/zero\n')
        header, output = self.receive_result()
        self.assertEqual(header, b'RESULT T5-7 DONE 0 65536')
        self.assertEqual(output, b'\0' * 65536)
        self.stop_worker()

    def test_sigterm_reports_signal_nine(self):
        self.start_worker()
        self.connection.sendall(b'RUN T5-6 30 sleep 30\n')
        time.sleep(0.1)
        self.process.send_signal(signal.SIGTERM)
        header, output = self.receive_result()
        stdout, stderr = self.process.communicate(timeout=3)
        self.assertEqual(header, b'RESULT T5-6 KILLED SIGNAL 9 0')
        self.assertEqual(output, b'')
        self.assertEqual(self.process.returncode, 0, (stdout, stderr))

    def test_malformed_server_message_closes_worker(self):
        self.start_worker()
        self.connection.sendall(b'BOGUS\n')
        self.assertEqual(self.connection.recv(1), b'')
        stdout, stderr = self.process.communicate(timeout=3)
        self.assertEqual(self.process.returncode, 1, (stdout, stderr))

    def test_invalid_capacity(self):
        for value in ('0', '-1', 'abc'):
            with self.subTest(value=value):
                result = subprocess.run(
                    [WORKER, '127.0.0.1', '1', value], capture_output=True)
                self.assertEqual(
                    (result.returncode, result.stdout, result.stderr),
                    (1, b'', b''))


if __name__ == '__main__':
    unittest.main()
