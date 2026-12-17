#!/usr/bin/env python3
import socket
import subprocess
import threading
import unittest
from pathlib import Path

CLIENT = str(Path(__file__).resolve().parent.parent / 'client')


class ClientTests(unittest.TestCase):
    def exchange(self, args, response, request, code=0, out=b'', err=b''):
        server = socket.socket()
        server.bind(('127.0.0.1', 0))
        server.listen(1)
        port = server.getsockname()[1]
        received = []

        def serve():
            with server, server.accept()[0] as conn:
                data = b''
                while not data.endswith(b'\n'):
                    part = conn.recv(1)
                    if not part:
                        break
                    data += part
                received.append(data)
                try:
                    for byte in response:
                        conn.sendall(bytes([byte]))
                except (BrokenPipeError, ConnectionResetError):
                    pass

        thread = threading.Thread(target=serve)
        thread.start()
        result = subprocess.run([CLIENT, '127.0.0.1', str(port), *args], capture_output=True, timeout=5)
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(received, [request])
        self.assertEqual((result.returncode, result.stdout, result.stderr), (code, out, err))

    def test_submit(self):
        self.exchange(['submit', 'echo hi', '10'], b'T5-1\n', b'SUBMIT 10 0 echo hi\n', out=b'T5-1\n')

    def test_status(self):
        self.exchange(['status', 'T5-1'], b'T5-1 DONE 3\n', b'STATUS T5-1\n', out=b'T5-1 DONE 3\n')

    def test_cancel(self):
        self.exchange(['cancel', 'T5-1'], b'T5-1 CANCELLED\n', b'CANCEL T5-1\n', out=b'T5-1 CANCELLED\n')

    def test_fetch_binary(self):
        self.exchange(['fetch', 'T5-1'], b'OUTPUT 4\n\x00\xffx\n', b'FETCH T5-1\n', out=b'\x00\xffx\n')

    def test_empty(self):
        self.exchange(['fetch', 'T5-1'], b'OUTPUT 0\n', b'FETCH T5-1\n')

    def test_unknown(self):
        self.exchange(['status', 'T5-99'], b'T5-99 UNKNOWN\n', b'STATUS T5-99\n', 2, b'T5-99 UNKNOWN\n')

    def test_unfinished(self):
        self.exchange(['fetch', 'T5-1'], b'T5-1 NOT FINISHED\n', b'FETCH T5-1\n', 1, err=b'T5-1 NOT FINISHED\n')

    def test_already_finished(self):
        self.exchange(['cancel', 'T5-1'], b'T5-1 ALREADY FINISHED\n', b'CANCEL T5-1\n', 1, b'T5-1 ALREADY FINISHED\n')

    def test_malformed_and_eof(self):
        for reply in (b'OUTPUT -1\n', b'OUTPUT 4\nab', b'OUTPUT 999999\n', b'wrong\n', b'OUTPUT 4'):
            with self.subTest(reply=reply):
                self.exchange(['fetch', 'T5-1'], reply, b'FETCH T5-1\n', 1)

    def test_invalid(self):
        for args in (['submit', 'x', '0'], ['submit', 'x', '1', '10'], ['status', 'bad'], ['submit', 'a\nb', '1'], ['submit', '', '1'], ['submit', 'x' * 2049, '1'], ['submit', 'x', '999999999999999999999'], ['submit', 'x', '+1'], ['submit', 'x', '1', '-1'], ['fetch', 'T5-1', 'extra'], ['unknown', 'T5-1']):
            result = subprocess.run([CLIENT, '127.0.0.1', '1', *args], capture_output=True)
            self.assertEqual((result.returncode, result.stdout, result.stderr), (1, b'', b''))

    def test_invalid_status_responses(self):
        for response in (b'T5-2 DONE 0\n', b'T5-1 DONE 256\n', b'T5-1 DONE -1\n', b'T5-1 KILLED SIGNAL 0\n', b'T5-1 QUEUED\x00junk\n', b'T5-1 RUNNING', b'x' * 4096 + b'\n'):
            with self.subTest(response=response[:30]):
                self.exchange(['status', 'T5-1'], response, b'STATUS T5-1\n', 1)

    def test_invalid_job_ids(self):
        for verb in ('status', 'cancel', 'fetch'):
            for job_id in ('T12-1', 'T5-0', 'T5-00', 'T5-abc', 'T5-', 'T5-1x', 'T5--1'):
                with self.subTest(verb=verb, job_id=job_id):
                    result = subprocess.run([CLIENT, '127.0.0.1', '1', verb, job_id], capture_output=True)
                    self.assertEqual((result.returncode, result.stdout, result.stderr), (1, b'', b''))

    def test_invalid_submit_ids(self):
        for reply in (b'T12-1\n', b'T5-0\n', b'T5-abc\n'):
            with self.subTest(reply=reply):
                self.exchange(['submit', 'x', '1'], reply, b'SUBMIT 1 0 x\n', 1)

    def test_server_error(self):
        self.exchange(['status', 'T5-1'], b'ERROR INTERNAL_ERROR\n', b'STATUS T5-1\n', 1, err=b'ERROR INTERNAL_ERROR\n')

    def test_priority(self):
        self.exchange(['submit', 'echo hi', '10', '9'], b'T5-12\n', b'SUBMIT 10 9 echo hi\n', out=b'T5-12\n')

    def test_connection_failure(self):
        sock = socket.socket()
        sock.bind(('127.0.0.1', 0))
        port = str(sock.getsockname()[1])
        result = subprocess.run([CLIENT, '127.0.0.1', port, 'status', 'T5-1'], capture_output=True)
        sock.close()
        self.assertEqual(result.returncode, 3)
        self.assertEqual(result.stderr, ('client: cannot connect to 127.0.0.1:' + port + '\n').encode())


if __name__ == '__main__':
    unittest.main()
