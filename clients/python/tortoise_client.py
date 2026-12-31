"""A client for Tortoise. One file without dependencies, for Python 3.9 or newer.

    import tortoise_client

    store = tortoise_client.connect("tortoise://127.0.0.1:8089", text=True)
    store.call("SET", "user:1", "Ada")
    store.call("BRANCH.CREATE", "try-1")
    store.branch("try-1").call("SET", "user:1", "Ada Lovelace")

docs/commands.md has all commands, and docs/protocol.md what goes over the connection.
"""

import socket
import ssl
import struct
import threading
from urllib.parse import urlsplit

__all__ = ["connect", "Store", "TortoiseError"]

GREETING = b"tortoise/1\n"
DEFAULT_PORT = 8089
# How many bytes of requests are sent before their answers are read. Few enough to fit into the
# buffers of the network, or both sides could wait for each other to read. A larger request is
# sent alone.
SENT_AT_ONCE = 32 * 1024


class TortoiseError(Exception):
    """The server refused a command. The connection still works.

    `code` tells errors apart, such as "BUSY". If `unchanged` is true, the command surely had no
    effect, so sending it again can't do anything twice.
    """

    def __init__(self, code, message, unchanged):
        super().__init__(f"{code} {message}")
        self.code = code
        self.message = message
        self.unchanged = unchanged


def connect(url="tortoise://127.0.0.1:8089", token=None, *, ca=None, timeout=None, text=False):
    """Connects to a server, and returns the branch in the URL as a `Store`.

    `tortoise://host:8089/branch` has all that a URL can have. `tortoises://` uses TLS, and `ca`
    is a file with a certificate authority to trust for that. `timeout` is how many seconds to
    wait for the server before giving up the connection. With `text`, values that are UTF-8 are
    returned as str and not as bytes.
    """
    return Store(_Connection(url, token, ca, timeout, text), urlsplit(url).path.strip("/"))


class Store:
    """One branch of the data. All branches of a connection share it.

    Several threads can use a connection, but wait for each other. If one of them waits for
    changes, give it a connection of its own.
    """

    def __init__(self, connection, branch):
        self._connection = connection
        self._branch = branch

    def branch(self, name):
        """The same connection, for another branch. Doesn't make the branch."""
        return Store(self._connection, name)

    def call(self, *command):
        """Sends a command, such as `call("GET", "user:1")`, and returns its answer.

        Answers with named fields are dicts. Numbers in a command are sent as text.
        """
        return self.transact(command)

    def transact(self, *commands):
        """Sends commands that take effect together, or not at all.

        Each is a list like `["SET", "a", 1]`. Returns a list if there is more than one.
        """
        [answer] = self._connection.request([(self._branch, commands)])
        if isinstance(answer, TortoiseError):
            raise answer
        return answer

    def call_many(self, commands):
        """Sends separate commands without waiting in between, which is much faster.

        They can take effect in any order. Returns their answers in the order of the commands.
        For one that was refused, that is a `TortoiseError`, which is not raised.
        """
        return self._connection.request([(self._branch, [command]) for command in commands])

    def close(self):
        self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class _Connection:
    def __init__(self, url, token, ca, timeout, text):
        parts = urlsplit(url)
        if parts.scheme not in ("tortoise", "tortoises"):
            raise ValueError("the URL must start with tortoise:// or tortoises://")
        if not parts.hostname or "@" in parts.netloc or parts.query or parts.fragment:
            raise ValueError("the URL must be like tortoise://host:8089/branch, without a token")
        self._text = text
        self._lock = threading.Lock()
        self._last_id = 0
        self._file = None
        address = (parts.hostname, parts.port or DEFAULT_PORT)
        self._socket = socket.create_connection(address, timeout)
        try:
            self._socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if parts.scheme == "tortoises":
                context = ssl.create_default_context()
                if ca:
                    context.load_verify_locations(ca)
                self._socket = context.wrap_socket(self._socket, server_hostname=parts.hostname)
            self._file = self._socket.makefile("rb")
            self._socket.sendall(GREETING)
            commands = [["AUTH", token]] if token else [["PING"]]
            [answer] = self.request([("", commands)], greet=True)
            # Without a token, a server that needs one refuses the first command for that reason.
            if isinstance(answer, TortoiseError):
                raise answer
        except BaseException:
            self.close()
            raise

    def request(self, requests, greet=False):
        """Sends all requests, and returns their answers in the same order."""
        with self._lock:
            if self._socket is None:
                raise ConnectionError("the connection is closed")
            frames = []
            for branch, commands in requests:
                # Never 0, which stands for the connection.
                self._last_id = self._last_id % 0xFFFFFFFF + 1
                frames.append((self._last_id, _frame(self._last_id, branch, commands)))
            answers = {}
            try:
                sent = 0
                while sent < len(frames):
                    first, size = sent, 0
                    while sent < len(frames) and (
                        sent == first or size + len(frames[sent][1]) <= SENT_AT_ONCE
                    ):
                        size += len(frames[sent][1])
                        sent += 1
                    self._socket.sendall(b"".join(frame for _, frame in frames[first:sent]))
                    if greet and self._file.read(len(GREETING)) != GREETING:
                        raise ConnectionError("the server doesn't speak version 1 of the protocol")
                    while len(answers) < sent:
                        id, answer = self._receive()
                        answers[id] = answer
                return [answers[id] for id, _ in frames]
            except BaseException:
                # What comes next could be the rest of an answer.
                self.close()
                raise

    def _receive(self):
        length, id = struct.unpack("<II", self._read(8))
        body = memoryview(self._read(length - 4))
        answer, end = self._value(body, 0)
        if end != len(body):
            raise ConnectionError("the server sent something that is not an answer")
        if id == 0:
            raise ConnectionError(f"the server ended the connection: {answer}")
        return id, answer

    def _read(self, length):
        data = self._file.read(length)
        if len(data) < length:
            raise ConnectionError("the server closed the connection")
        return data

    def _value(self, body, at):
        """The value at this place, and where it ends."""
        kind, at = body[at], at + 1
        if kind == ord("N"):
            return None, at
        if kind == ord("T"):
            return True, at
        if kind == ord("F"):
            return False, at
        if kind == ord("I"):
            return struct.unpack_from("<Q", body, at)[0], at + 8
        if kind == ord("D"):
            return struct.unpack_from("<d", body, at)[0], at + 8
        if kind == ord("S"):
            return _text(body, at)
        if kind == ord("B"):
            data, at = _bytes(body, at)
            if self._text:
                try:
                    return data.decode(), at
                except UnicodeDecodeError:
                    pass
            return data, at
        if kind == ord("L"):
            count, at = struct.unpack_from("<I", body, at)[0], at + 4
            items = []
            for _ in range(count):
                item, at = self._value(body, at)
                items.append(item)
            return items, at
        if kind == ord("M"):
            count, at = struct.unpack_from("<I", body, at)[0], at + 4
            entries = {}
            for _ in range(count):
                name, at = _text(body, at)
                entries[name], at = self._value(body, at)
            return entries, at
        if kind == ord("E"):
            code, at = _text(body, at)
            message, at = _text(body, at)
            return TortoiseError(code, message, body[at] == 1), at + 1
        raise ConnectionError("the server sent something that is not an answer")

    def close(self):
        connection, self._socket = self._socket, None
        if connection is None:
            return
        try:
            # Ends the wait of another thread for an answer. Closing the file would wait for that.
            connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        if self._file is not None:
            self._file.close()
        connection.close()


def _bytes(body, at):
    end = at + 4 + struct.unpack_from("<I", body, at)[0]
    return bytes(body[at + 4 : end]), end


def _text(body, at):
    data, end = _bytes(body, at)
    return data.decode(), end


def _part(part):
    if isinstance(part, (bytes, bytearray, memoryview)):
        data = bytes(part)
    elif isinstance(part, (str, int, float)) and not isinstance(part, bool):
        data = str(part).encode()
    else:
        raise TypeError(f"commands consist of str, bytes and numbers, not {type(part).__name__}")
    # Fails for more than 32 bits, instead of sending a length that is wrong.
    return struct.pack("<I", len(data)) + data


def _frame(id, branch, commands):
    body = [struct.pack("<I", id), _part(branch), struct.pack("<I", len(commands))]
    for command in commands:
        if isinstance(command, (str, bytes)):
            raise TypeError("a command is a list of its name and arguments")
        body.append(struct.pack("<I", len(command)))
        body += map(_part, command)
    body = b"".join(body)
    return struct.pack("<I", len(body)) + body
