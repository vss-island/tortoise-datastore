# Run by tests/clients.rs, which sets URL and TOKEN.
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import tortoise_client
from tortoise_client import TortoiseError


def fails(error, call, *arguments):
    try:
        call(*arguments)
    except error as e:
        return e
    raise AssertionError(f"{arguments} did not fail")


assert fails(TortoiseError, tortoise_client.connect, URL).code == "NOAUTH"
assert fails(TortoiseError, tortoise_client.connect, URL, "wrong").code == "WRONGPASS"
for wrong in ["redis://a", "tortoise://", "tortoise://token@a", "a:1"]:
    fails(ValueError, tortoise_client.connect, wrong)

with tortoise_client.connect(URL, TOKEN) as store:
    any_bytes = bytes(range(256))
    assert store.call("SET", "a", any_bytes) == "OK"
    assert store.call("GET", "a") == any_bytes
    assert store.call("GET", "none") is None
    assert store.call("VADD", "s", "VALUES", 2, 1, 0.5, "x") is True
    assert store.call("VEMB", "s", "x") == [1.0, 0.5]
    assert store.call("VISMEMBER", "s", "y") is False
    found = store.call("KV.GET", "a")
    assert found["value"] == any_bytes and isinstance(found["version"], str)
    assert store.transact(["SET", "a", 1], ["GET", "a"]) == ["OK", b"1"]

    error = fails(TortoiseError, store.call, "NONSENSE")
    assert error.code == "ERR" and error.unchanged
    fails(TypeError, store.call, "SET", "a", None)
    fails(TypeError, store.transact, "SET")
    assert store.call("PING") == "PONG", "errors don't break the connection"

    store.call("BRANCH.CREATE", "try")
    branch = store.branch("try")
    answers = branch.call_many(["SET", f"k{i}", i] for i in range(1000))
    assert answers == ["OK"] * 1000
    answers = branch.call_many([["GET", "k7"], ["NONSENSE"], ["GET", "k999"]])
    assert answers[0] == b"7" and answers[2] == b"999"
    assert isinstance(answers[1], TortoiseError)
    assert store.call("GET", "k7") is None

    large = b"x" * 3_000_000
    answers = store.call_many([["SET", "large", large], ["GET", "a"]] * 4)
    assert answers == ["OK", b"1"] * 4
    answers = store.call_many([["GET", "large"], ["SET", "large", large]] * 4)
    assert answers == [large, "OK"] * 4, "nobody waits for the other to read"

    # `result` raises what went wrong in a thread.
    with ThreadPoolExecutor(4) as threads:
        counts = [threads.submit(store.call, "EXISTS", "a") for _ in range(400)]
    assert [count.result() for count in counts] == [1] * 400

fails(ConnectionError, store.call, "PING")

# Closing ends the connection, even if the store is still around.
listener = socket.create_server(("127.0.0.1", 0))
answers = []


def answer():
    peer, _ = listener.accept()
    peer.settimeout(10)
    peer.recv(1000)
    peer.sendall(b"tortoise/1\n" + bytes([5, 0, 0, 0, 1, 0, 0, 0]) + b"N")
    while peer.recv(1000):
        pass
    answers.append("closed")


thread = threading.Thread(target=answer)
thread.start()
kept = tortoise_client.connect(f"tortoise://127.0.0.1:{listener.getsockname()[1]}")
kept.close()
thread.join()
assert answers == ["closed"]

# Also while another thread waits for an answer.
store = tortoise_client.connect(URL, TOKEN)
position = store.call("KV.CHANGES")["position"]
with ThreadPoolExecutor(1) as threads:
    waiting = threads.submit(store.call, "KV.CHANGES", "SINCE", position, "WAIT", 60000)
    time.sleep(0.2)
    start = time.monotonic()
    store.close()
    assert isinstance(waiting.exception(), (OSError, ValueError)), waiting
    assert time.monotonic() - start < 10

with tortoise_client.connect(URL + "/try", TOKEN, text=True, timeout=0.2) as store:
    assert store.call("GET", "k7") == "7"
    store.call("SET", "bytes", b"\xff")
    assert store.call("GET", "bytes") == b"\xff"
    position = store.call("KV.CHANGES")["position"]
    fails(OSError, store.call, "KV.CHANGES", "SINCE", position, "WAIT", 60000)
    fails(ConnectionError, store.call, "PING")
