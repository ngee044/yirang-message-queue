#!/usr/bin/env python3
"""Bounded, isolated process tests using the real mailbox protocol and CLI tools."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import copy
import json
import os
from pathlib import Path
import pty
import resource
import select
import shutil
import signal
import sqlite3
import subprocess
import tempfile
import time
import traceback
import uuid

# Reading this file fails with EIO on Linux. macOS does not have it.
UNREADABLE = Path("/proc/self/mem")


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def eventually(probe, description, timeout=8):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(0.05)
    raise AssertionError(f"timeout: {description}")


def gone(root):
    """Options that start a program in a folder that is removed just before the program begins."""
    folder = root / "gone"
    folder.mkdir()
    return {"cwd": folder, "preexec_fn": folder.rmdir}


class Daemon:
    def __init__(self, binary_dir, root, backend, mode, extra_queues=()):
        self.root = root
        self.process = None
        self.log = (root / "daemon.log").open("w")
        # CLI configuration is loaded beside each executable, so isolate those binaries too.
        for name in ("MainMQ", "yirangmq-cli-publisher", "yirangmq-cli-consumer", "sqlite_schema.sql"):
            shutil.copy2(binary_dir / name, root / name)
        config = {
            "backend": backend,
            "paths": {"dataRoot": "./data", "logRoot": "./logs"},
            "sqlite": {"dbPath": "./data/test.db", "schemaPath": "./sqlite_schema.sql"},
            "filesystem": {"root": "./data/fs"},
            "ipc": {"root": "./ipc", "pollIntervalMs": 20, "useFolderWatcher": mode == "event"},
            "lease": {"sweepIntervalMs": 100},
        }
        policy = {
            "visibilityTimeoutSec": 30,
            "ttlSec": 0,
            "retry": {"limit": 3, "backoff": "fixed", "initialDelaySec": 1, "maxDelaySec": 1},
            "dlq": {"enabled": True},
        }
        schema = {
            "name": "OperationalTest",
            "rules": [
                {"field": "deviceId", "type": "required"},
                {"field": "deviceId", "type": "type", "expectedType": "string"},
                {"field": "deviceId", "type": "pattern", "value": "^[^ ]+$"},
            ],
        }
        names = ["cli", "invalid", "owner", "route", "retry", "no-dlq", "expiry", "extension",
                 "delay", "ttl", "ttl-kept", "concurrent", "batch", "damaged", "restart", "background"]
        names.extend(extra_queues)
        config["queues"] = []
        for name in names:
            queue_policy = copy.deepcopy(policy)
            queue_policy["ttlSec"] = 1 if name in ("ttl", "ttl-kept") else 0
            if name == "ttl-kept":
                queue_policy["dlq"]["restartTtlOnReprocess"] = False
            if name == "no-dlq":
                queue_policy["dlq"]["enabled"] = False
                queue_policy["retry"]["limit"] = 1
            config["queues"].append({"name": name, "policy": queue_policy, "messageSchema": schema})
        (root / "main_mq_configuration.json").write_text(json.dumps(config))
        (root / "ipc/requests").mkdir(parents=True)
        # No program may end because of a file it cannot read or delete: the CLIs start with their
        # defaults, and whoever cleans up the logs leaves this expired one alone. In event mode the
        # CLIs have no configuration file at all, and the folder of the logs cannot even be listed.
        for name in ("publisher", "consumer") if mode == "poll" else ():
            (root / f"{name}_configuration.json").symlink_to(f"{name}_configuration.json")
            (root / f"{name}.json").mkdir()
        logs = root / "logs"
        logs.mkdir()
        (logs / "expired.log").touch()
        os.utime(logs / "expired.log", (0, 0))
        logs.chmod(0o555 if mode == "poll" else 0)

    def start(self, output=None):
        check(self.process is None, "daemon already owned")
        self.process = subprocess.Popen(
            [str(self.root / "MainMQ"), "--write-console-log", "3", "--write-file-log", "0"],
            cwd=self.root, stdout=output or self.log, stderr=subprocess.STDOUT,
        )

        def ready():
            check(self.process.poll() is None, "daemon exited before readiness")
            try:
                return self.call("health", {}, timeout=0.3)["ok"]
            except TimeoutError:
                return False

        eventually(ready, "daemon health", timeout=10)

    def stop(self):
        check(self.process is not None, "no owned daemon")
        process = self.process
        check(process.poll() is None, "daemon exited unexpectedly")
        process.terminate()
        try:
            code = process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
            self.process = None
            raise AssertionError("daemon did not stop within 5 seconds") from None
        self.process = None
        check(code == 0, f"daemon shutdown exit code: {code}")

    def kill(self):
        self.process.kill()
        self.process.wait(timeout=5)
        self.process = None

    def cleanup(self):
        if self.process is not None and self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=5)
        self.log.close()
        (self.root / "logs").chmod(0o755)

    def submit(self, content, request_id):
        path = self.root / "ipc/requests" / f"{request_id}.json"
        temporary = path.with_suffix(".tmp")
        if isinstance(content, Path):
            temporary.symlink_to(content)
        else:
            temporary.write_bytes(content if isinstance(content, bytes) else content.encode())
        temporary.replace(path)
        return path

    def call(self, command, payload, timeout=3):
        request_id = uuid.uuid4().hex
        request = {"requestId": request_id, "clientId": request_id, "command": command,
                   "timestampMs": int(time.time() * 1000),
                   "deadlineMs": int((time.time() + timeout) * 1000), "payload": payload}
        path = self.submit(json.dumps(request), request_id)
        response_path = self.root / "ipc/responses" / request_id / f"{request_id}.json"
        deadline = time.monotonic() + timeout
        try:
            while time.monotonic() < deadline:
                if response_path.exists():
                    response = json.loads(response_path.read_text())
                    response_path.unlink()
                    check(response["requestId"] == request_id, "response correlation mismatch")
                    check(type(response["ok"]) is bool, "invalid response status")
                    return response
                time.sleep(0.01)
            raise TimeoutError(f"no response for {command}")
        finally:
            path.unlink(missing_ok=True)

    def ok(self, command, payload):
        response = self.call(command, payload)
        check(response["ok"], f"{command}: {response}")
        return response["data"]

    def reject(self, command, payload, code):
        response = self.call(command, payload)
        check(not response["ok"], f"unexpected success: {command} {payload}"[:500])
        check(response["error"]["code"] == code, f"wrong rejection: {response}")

    def publish(self, queue, marker="sample", **options):
        return self.ok("publish", {"queue": queue, "message": json.dumps({"deviceId": marker}),
                                   **options})["messageKey"]

    def consume(self, queue, owner="worker", visibility=30):
        return self.ok("consume", {"queue": queue, "consumerId": owner,
                                   "visibilityTimeoutSec": visibility})

    def lease(self, queue, key, owner="worker", visibility=30):
        result = self.consume(queue, owner, visibility)
        check(result["message"] is not None, f"no delivery: {key}")
        check(result["message"]["messageKey"] == key, f"wrong delivery: {result}")
        check(result["lease"]["messageKey"] == key, "lease/message mismatch")
        check(result["lease"]["consumerId"] == owner, "lease owner mismatch")
        return result

    def settle(self, command, result, **options):
        return self.ok(command, {**result["lease"], **options})

    def state(self, queue, **expected):
        metrics = self.ok("status", {"queue": queue})["metrics"]
        counts = dict(ready=0, inflight=0, delayed=0, dlq=0)
        counts.update(expected)
        return metrics == counts

    def empty(self, queue):
        check(self.state(queue), f"messages remain in {queue}")
        check(self.consume(queue)["message"] is None, f"unexpected delivery in {queue}")

    def cli(self, binary, *args, success=True, **options):
        result = subprocess.run(
            [str(self.root / binary), *args, "--ipc-root", str(self.root / "ipc"),
             "--timeout", "1000"],
            **{"cwd": self.root, "stdout": subprocess.PIPE, "stderr": subprocess.PIPE, **options}, text=True, timeout=3,
        )
        check(result.returncode == (0 if success else 1),
              f"CLI {args} exit {result.returncode}: {result.stdout} {result.stderr}")
        return result.stdout


def health_cli(mq):
    mq.cli("yirangmq-cli-publisher", "health", **gone(mq.root))
    # A negative delay counts as a publish that much earlier: the message does not wait, and may go ahead of others with its priority.
    # An empty target means any consumer.
    mq.cli("yirangmq-cli-publisher", "publish", "--queue", "cli", "--priority", "-5", "--delay", " -1", "--target", "",
           "--message", '{"deviceId":"cli-marker","note":"a{b}c"}')
    # Whoever asks for help must not consume or publish anything, whatever else is wrong.
    for binary, *args in (("consumer", "consume", "--queue", "cli", "--help"), ("consumer", "consume", "-h", "--queue", "cli"),
                          ("publisher", "publish", "--queue", "cli", "--message", '{"deviceId":"x"}', "--help"),
                          ("publisher", "--queue", "cli", "--message", '{"deviceId":"x"}', "--help"),
                          ("publisher", "publish", "-h", "--queue", "cli", "--message", '{"deviceId":"x"}'),
                          ("consumer", "consume", "--queue", "cli", "extra", "--limit", "x", "--help"), ("consumer", "help", "extra"),
                          ("publisher", "publish", "-h", "--prority", "5"), ("publisher", "help", "--queue"), ("publisher", "--prority", "--help")):
        check("Usage: yirangmq-cli-" in mq.cli(f"yirangmq-cli-{binary}", *args), f"{binary} {args} shows no help")
        check(mq.state("cli", ready=1), f"{binary} {args} changed the queue")
    # Each of these would be a valid request without its wrong argument, which must stop it before it is sent.
    publish = ("publisher", "publish", "--queue", "cli", "--message", '{"deviceId":"x"}')
    consume = ("consumer", "consume", "--queue", "cli")
    before = mq.ok("metrics", {})["requests"]["total"]
    for error, binary, *args in (
            ("Unknown option: --prority", *publish, "--prority", "5"), ("Unknown option: --queue=other", *publish, "--queue=other"),
            ("--target requires a value", *publish, "--target"), ('Unexpected argument: "extra"', *publish, "extra"),
            ('Unexpected argument: ""', "publisher", *publish[2:], ""), ("Unknown command: bogus", "publisher", "bogus", *publish[2:]),
            ('--delay must be an integer from -9223372036854775808 to 9223372036854775807: "5s"', *publish, "--delay", "5s"),
            ('--priority must be an integer from -2147483648 to 2147483647: "2147483648"', *publish, "--priority", "2147483648"),
            ('--timeout must be an integer from 1 to 2147483647: "0"', *publish, "--timeout", "0"),
            ("Unknown option: --prority", *consume, "--prority", "5"), ("--consumer-id requires a value", *consume, "--consumer-id"),
            ('Unexpected argument: "-h"', *consume, "-h"), ("Unknown command: --queue", "consumer", *consume[2:]),
            ('--visibility must be an integer from 1 to 2147483647: "1m"', *consume, "--visibility", "1m"),
            ('--visibility must be an integer from 1 to 2147483647: "0"', *consume, "--visibility", "0"),
            ('--timeout must be an integer from 1 to 2147483647: "2147483648"', *consume, "--timeout", "2147483648"),
            ('--limit must be an integer from -2147483648 to 2147483647: ""', "consumer", "list-dlq", "--queue", "cli", "--limit", "")):
        output = mq.cli(f"yirangmq-cli-{binary}", *args, success=False)
        check(error in output, f"{binary} {args} shows another error: {output}")
        check(("Usage:" in output) == ("Unknown command" in error), f"{binary} {args} shows the wrong help: {output}")
    check(mq.ok("metrics", {})["requests"]["total"] == before + 1, "request sent in spite of a wrong argument")
    check(not list((mq.root / "ipc/requests").iterdir()), "refused request left behind")
    check(mq.state("cli", ready=1), "wrong argument changed the queue")
    # The CLIs must pass on a number of their configuration file as it is, so that the daemon can refuse it.
    folder = mq.root / "configured"
    folder.mkdir()
    for binary in ("publisher", "consumer"):
        shutil.copy2(mq.root / f"yirangmq-cli-{binary}", folder)
    for name, settings, binary, *args in (
            ("priority", {"publisher": {"priority": 2**31}}, *publish), ("priority", {"priority": 2**31}, *publish),
            ("visibilityTimeoutSec", {"consumer": {"visibilityTimeoutSec": 2**32 + 1}}, *consume),
            ("visibilityTimeoutSec", {"visibilityTimeoutSec": 2**32 + 1}, *consume),
            ("visibilityTimeoutSec", {"visibilityTimeoutSec": 2**32 + 1}, "consumer", "extend-lease", "--message-key", "msg:cli:x")):
        (folder / f"{binary}_configuration.json").write_text(json.dumps(settings))
        output = mq.cli(f"configured/yirangmq-cli-{binary}", *args, success=False)
        check(f"{name} must be from" in output, f"{args} with {settings} shows another error: {output}")
        check(mq.state("cli", ready=1), f"{args} with {settings} changed the queue")
    shutil.rmtree(folder)
    # Here -h is the message, which the daemon refuses.
    mq.cli("yirangmq-cli-publisher", "--message", "-h", "--queue", "cli", success=False)
    result = mq.consume("cli")
    check(result["message"]["payload"] == {"deviceId": "cli-marker", "note": "a{b}c"},
          "CLI payload did not round-trip intact")
    lease = result["lease"]
    mq.cli("yirangmq-cli-consumer", "ack", "--message-key", lease["messageKey"],
           "--lease-id", lease["leaseId"], "--consumer-id", "wrong", success=False)
    output = mq.cli("yirangmq-cli-consumer", "nack", "--message-key", lease["messageKey"],
                    "--lease-id", lease["leaseId"], "--consumer-id", "worker", "--requeue", "False", success=False)
    check('--requeue must be true, false, 1, 0, yes or no: "False"' in output, f"unclear error: {output}")
    check(mq.state("cli", inflight=1), "rejected CLI ACK or NACK changed state")
    mq.cli("yirangmq-cli-consumer", "ack", "--message-key", lease["messageKey"],
           "--lease-id", lease["leaseId"], "--consumer-id", "worker")
    mq.cli("yirangmq-cli-consumer", "consume", "--queue", "cli")
    mq.empty("cli")
    # Each name of a command of the consumer, in an order that takes one message through every state.
    key = mq.publish("cli")
    lease = ("--message-key", key)
    for command, args, answer, state in (
            ("consume", ("--queue", "cli"), key, "inflight"), ("extend-lease", lease, "Lease extended", "inflight"),
            ("extend", lease, "Lease extended", "inflight"), ("extendlease", lease, "Lease extended", "inflight"),
            ("nack", lease, "Message nacked", "dlq"), ("list-dlq", ("--queue", "cli"), key, "dlq"),
            ("listdlq", ("--queue", "cli"), key, "dlq"), ("dlq", ("--queue", "cli"), key, "dlq"),
            ("reprocess", lease, "Message reprocessed", "ready"), ("consume", ("--queue", "cli"), key, "inflight"),
            ("nack", lease, "Message nacked", "dlq"), ("reprocess-dlq", lease, "Message reprocessed", "ready"),
            ("consume", ("--queue", "cli"), key, "inflight"), ("ack", lease, "Message acknowledged", None)):
        output = mq.cli("yirangmq-cli-consumer", command, *args, "--consumer-id", "worker")
        check(answer in output and mq.state("cli", **({state: 1} if state else {})), f"{command} did something else: {output}")
    # Whoever reads the output may be gone, as in "publish | grep -q".
    reader, writer = os.pipe()
    os.close(reader)
    mq.cli("yirangmq-cli-publisher", "publish", "--queue", "cli", "--message", '{"deviceId":"x"}', stdout=writer)
    check(mq.state("cli", ready=1), "message of a publisher without a reader lost")
    lease = mq.consume("cli")["lease"]
    mq.cli("yirangmq-cli-consumer", "ack", "--message-key", lease["messageKey"],
           "--lease-id", lease["leaseId"], "--consumer-id", "worker", stdout=writer)
    os.close(writer)
    mq.empty("cli")
    for value, target in (((), "ready"), (("true",), "ready"), (("1",), "ready"), (("yes",), "ready"),
                          (("false",), "dlq"), (("0",), "dlq"), (("no",), "dlq")):
        key = mq.publish("cli")
        lease = mq.lease("cli", key)["lease"]
        mq.cli("yirangmq-cli-consumer", "nack", "--message-key", key,
               "--lease-id", lease["leaseId"], "--consumer-id", "worker", "--requeue", *value)
        check(mq.state("cli", **{target: 1}), f"--requeue {value} did not move the message to {target}")
        if target == "dlq":
            check(key in mq.cli("yirangmq-cli-consumer", "list-dlq", "--queue", "cli", "--limit", "-1"), "--limit -1 shows no message")
            mq.ok("reprocess", {"messageKey": key})
        mq.settle("ack", mq.lease("cli", key))
    mq.empty("cli")
    # 30 days in milliseconds need more than 32 bits. No command deletes this message, so it stays in a queue of its own.
    queue = f"later-{uuid.uuid4().hex}"
    mq.cli("yirangmq-cli-publisher", "--queue", queue, "--message", '{"deviceId":"x"}', "--delay", "2592000000")
    check(mq.state(queue, delayed=1), "message with a delay of 30 days not delayed")
    metrics = mq.ok("metrics", {})
    check(metrics["requests"]["total"] > 0, "request metrics not recorded")


def invalid_requests(mq):
    mq.reject("publish", {"queue": "invalid", "message": "{}"}, "ERR_VALIDATION_FAILED")
    mq.reject("publish", {"queue": "invalid", "message": "{"}, "ERR_VALIDATION_FAILED")
    mq.reject("publish", {"queue": "invalid", "message": "한글"}, "ERR_VALIDATION_FAILED")
    mq.reject("publish", {"queue": "../escape", "message": "{}"}, "ERR_INVALID_REQUEST")
    mq.reject("ack", {"messageKey": "msg_invalid:id"}, "ERR_INVALID_REQUEST")
    mq.reject("unsupported", {}, "ERR_UNKNOWN_COMMAND")
    mq.cli("yirangmq-cli-publisher", "--queue", "invalid", "--message", "{}", success=False)
    # The clients report an argument in another encoding themselves and send nothing.
    euc_kr = "한글".encode("euc-kr")
    for command in (("yirangmq-cli-publisher", "--queue", "invalid", "--message", euc_kr),
                    ("yirangmq-cli-consumer", "consume", "--queue", euc_kr)):
        output = mq.cli(*command, success=False)
        check("Request failed" in output and "invalid UTF-8" in output, f"unclear client error: {output}")
    check(not list((mq.root / "ipc/requests").iterdir()), "refused request left behind")
    # This many levels or characters overflowed the stack of the daemon.
    nested = "[" * 60000 + "]" * 60000
    for options in ({"message": nested}, {"message": '{"deviceId":"x"}', "attributes": nested}):
        mq.reject("publish", {"queue": "invalid", **options}, "ERR_INVALID_REQUEST")
    long_id = "a" * 60000
    mq.reject("publish", {"queue": "invalid", "message": json.dumps({"deviceId": long_id + " "})},
              "ERR_VALIDATION_FAILED")
    # A number that does not fit would have become another one.
    message = {"message": {"deviceId": "x"}}
    for options in ({"priority": 2**31}, {"delayMs": 2**63 - 1}, {"delayMs": 2**64 - 1}):
        mq.reject("publish", {"queue": "invalid", "message": '{"deviceId":"x"}', **options}, "ERR_INVALID_REQUEST")
        mq.reject("batch_publish", {"queue": "invalid", "messages": [message, {**message, **options}]}, "ERR_INVALID_REQUEST")
    for visibility in (0, 2**31):
        mq.reject("consume", {"queue": "invalid", "visibilityTimeoutSec": visibility}, "ERR_INVALID_REQUEST")
    mq.empty("invalid")
    key = mq.publish("invalid", long_id)
    result = mq.lease("invalid", key)
    check(result["message"]["payload"] == {"deviceId": long_id}, "long value changed")
    mq.settle("ack", result)
    mq.empty("invalid")


def ownership(mq):
    key = mq.publish("owner")
    result = mq.lease("owner", key)
    for command in ("ack", "nack", "extend_lease"):
        for bad in ({"consumerId": "wrong"}, {"leaseId": "wrong"}):
            mq.reject(command, {**result["lease"], "requeue": True, **bad}, "ERR_LEASE_MISMATCH")
            check(mq.state("owner", inflight=1), f"{command} rejection changed lease")
    mq.settle("ack", result)
    mq.reject("ack", result["lease"], "ERR_LEASE_MISMATCH")
    mq.empty("owner")


def direct_routing(mq):
    target = mq.publish("route", "target", targetConsumerId="target", priority=10)
    general = mq.publish("route", "general")
    mq.settle("ack", mq.lease("route", general, "other"))
    check(mq.consume("route", "other")["message"] is None, "wrong consumer received targeted message")
    check(mq.state("route", ready=1), "targeted message disappeared")
    mq.settle("ack", mq.lease("route", target, "target"))
    mq.empty("route")


def nack_dlq(mq):
    marker = "retry-센서-01"
    attributes = {"source": "line-2", "sequence": 42}
    key = mq.publish("retry", marker, attributes=json.dumps(attributes))
    for attempt in range(1, 4):
        result = mq.lease("retry", key)
        check(result["message"]["attempt"] == attempt, "attempt did not increase")
        check(result["message"]["payload"] == {"deviceId": marker}, "payload changed on retry")
        check(result["message"]["attributes"] == attributes, "attributes changed on retry")
        mq.settle("nack", result, requeue=True, reason="retry-exhausted")
    check(mq.state("retry", dlq=1), "retry limit did not move message to DLQ")
    dead = mq.ok("list_dlq", {"queue": "retry"})
    check(dead["count"] == 1 and dead["messages"][0]["messageKey"] == key, "wrong DLQ entry")
    check(dead["messages"][0]["attempt"] == 3, "wrong DLQ attempt")
    check("retry-exhausted" in dead["messages"][0]["reason"], "NACK reason lost")
    mq.ok("reprocess", {"messageKey": key})
    result = mq.lease("retry", key)
    check(result["message"]["attempt"] == 1, "redrive did not reset attempt")
    check(result["message"]["payload"] == {"deviceId": marker}, "payload changed on redrive")
    check(result["message"]["attributes"] == attributes, "attributes changed on redrive")
    mq.settle("ack", result)
    mq.reject("reprocess", {"messageKey": key}, "ERR_DLQ_NOT_FOUND")
    mq.empty("retry")
    # Without a DLQ, the message is saved as a file. An explicit rejection is still kept in the store.
    key = mq.publish("no-dlq", marker, attributes=json.dumps(attributes))
    mq.settle("nack", mq.lease("no-dlq", key), requeue=True, reason="재시도 한도")
    saved = take_failed_message(mq, "no-dlq", key)
    check(saved["reason"] == "재시도 한도" and json.loads(saved["attributes"]) == attributes, f"wrong saved message: {saved}")
    check(json.loads(saved["payload"]) == {"deviceId": marker}, f"payload changed in the file: {saved}")
    mq.empty("no-dlq")
    key = mq.publish("no-dlq")
    mq.settle("nack", mq.lease("no-dlq", key), requeue=False)
    check(mq.state("no-dlq", dlq=1), "rejected message not in the DLQ")
    mq.ok("reprocess", {"messageKey": key})
    mq.settle("ack", mq.lease("no-dlq", key))
    mq.empty("no-dlq")
    # A queue that is not in the configuration has a built-in limit.
    key = mq.publish("unregistered")
    for attempt in range(1, 6):
        result = mq.lease("unregistered", key)
        check(result["message"]["attempt"] == attempt, "wrong attempt in an unregistered queue")
        mq.settle("nack", result, requeue=True)
    check(mq.state("unregistered", dlq=1), "message of an unregistered queue not in the DLQ after 5 attempts")
    mq.ok("reprocess", {"messageKey": key})
    mq.settle("ack", mq.lease("unregistered", key))
    mq.empty("unregistered")


def take_failed_message(mq, queue, key):
    path = mq.root / "data/failed" / queue / f"{key.rsplit(':', 1)[1]}.json"
    check(list(path.parent.iterdir()) == [path], "message not saved alone")
    saved = json.loads(path.read_text(encoding="utf-8"))
    check(saved["messageKey"] == key and saved["queue"] == queue and saved["attempt"] == 1, f"wrong saved message: {saved}")
    path.unlink()
    return saved


def expired_lease(mq):
    key = mq.publish("expiry")
    old = mq.lease("expiry", key, visibility=1)
    eventually(lambda: mq.state("expiry", ready=1), "expired lease retry")
    current = mq.lease("expiry", key)
    check(current["lease"]["leaseId"] != old["lease"]["leaseId"], "lease token reused")
    check(current["message"]["attempt"] == 2, "recovery attempt incorrect")
    for command in ("ack", "nack", "extend_lease"):
        mq.reject(command, {**old["lease"], "requeue": True}, "ERR_LEASE_MISMATCH")
    check(mq.state("expiry", inflight=1), "stale token changed current lease")
    mq.settle("ack", current)
    mq.empty("expiry")
    key = mq.publish("no-dlq")
    old = mq.lease("no-dlq", key, visibility=1)
    eventually(lambda: mq.state("no-dlq"), "message at its retry limit leaves the store")
    check("retry limit exceeded" in take_failed_message(mq, "no-dlq", key)["reason"], "wrong reason in the file")
    mq.reject("ack", old["lease"], "ERR_LEASE_MISMATCH")
    mq.empty("no-dlq")


def extended_lease(mq):
    key = mq.publish("extension")
    result = mq.lease("extension", key, visibility=1)
    mq.settle("extend_lease", result, visibilityTimeoutSec=5)
    time.sleep(1.2)
    check(mq.consume("extension", "other")["message"] is None, "extended lease redelivered early")
    mq.settle("ack", result)
    mq.empty("extension")


def delay_ttl(mq):
    # FileSystem keeps the delay records of all queues under meta/delayed.
    check(mq.state("meta"), "other queues counted as messages of meta")
    shared = mq.publish("meta", "shared", delayMs=1000)
    check(mq.state("meta", delayed=1), "wrong count in the shared folder")
    delayed = mq.publish("delay", "later", delayMs=1000, priority=10)
    ready = mq.publish("delay", "now")
    mq.settle("ack", mq.lease("delay", ready))
    check(mq.consume("delay")["message"] is None, "delayed message visible early")
    eventually(lambda: mq.state("delay", ready=1), "delayed message becomes ready")
    mq.settle("ack", mq.lease("delay", delayed))
    mq.empty("delay")
    eventually(lambda: mq.state("meta", ready=1), "unregistered meta queue becomes ready")
    mq.settle("ack", mq.lease("meta", shared))
    mq.empty("meta")
    mq.publish("ttl", "expires-ready")
    mq.publish("ttl", "expires-delayed", delayMs=60000)
    eventually(lambda: mq.state("ttl"), "TTL purge of ready and delayed", timeout=8)
    mq.empty("ttl")
    # The TTL of a message in the DLQ runs out as well. Reprocessing starts it again, unless the policy says otherwise.
    dead = {queue: mq.publish(queue, "dead") for queue in ("ttl", "ttl-kept")}
    for queue, key in dead.items():
        mq.settle("nack", mq.lease(queue, key), requeue=False)
    time.sleep(1.1)
    mq.ok("reprocess_dlq", {"messageKey": dead["ttl"]})
    mq.settle("ack", mq.lease("ttl", dead["ttl"]))
    mq.empty("ttl")
    key = dead["ttl-kept"]
    mq.reject("reprocess_dlq", {"messageKey": key}, "ERR_DLQ_NOT_FOUND")
    check(mq.state("ttl-kept", dlq=1), "refused message left the DLQ")
    # No command deletes a message from the DLQ, so its expiry is removed to empty the queue.
    stored = next((mq.root / "data/fs").rglob(key.rsplit(":", 1)[1] + ".json"), None)
    if stored:
        stored.write_text(json.dumps({**json.loads(stored.read_text()), "expiredAt": 0}))
    else:
        with closing(sqlite3.connect(mq.root / "data/test.db")) as database, database:
            database.execute("UPDATE msg_index SET expired_at = 0 WHERE message_key = ?", (key,))
    mq.ok("reprocess_dlq", {"messageKey": key})
    mq.settle("ack", mq.lease("ttl-kept", key))
    mq.empty("ttl-kept")


def concurrent_consumers(mq):
    key = mq.publish("concurrent")
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda owner: mq.consume("concurrent", owner), ["a", "b"]))
    deliveries = [result for result in results if result["message"] is not None]
    check(len(deliveries) == 1, f"two consumers leased one message: {results}")
    check(deliveries[0]["message"]["messageKey"] == key, "wrong concurrent delivery")
    mq.settle("ack", deliveries[0])
    mq.empty("concurrent")


def batch(mq):
    published = mq.ok("batch_publish", {"queue": "batch", "messages": [
        {"message": {"deviceId": "one"}}, {"message": {}}, {"message": {"deviceId": "two"}}]})
    check(published == {"published": 2, "skipped": 1, "total": 3}, f"batch validation: {published}")
    mq.reject("batch_publish", {"queue": "batch", "messages": [{"message": {}}, {"message": {"deviceId": 7}}]},
              "ERR_VALIDATION_FAILED")
    check(mq.state("batch", ready=2), "refused batch changed the queue")
    consumed = mq.ok("batch_consume", {"queue": "batch", "consumerId": "batch-owner", "maxMessages": 10})
    check(consumed["count"] == 2, f"batch count: {consumed}")
    check({item["message"]["payload"]["deviceId"] for item in consumed["messages"]} == {"one", "two"},
          "batch delivered invalid or duplicate payload")
    for result in consumed["messages"]:
        mq.settle("ack", result)
    mq.empty("batch")
    path = mq.root / "main_mq_configuration.json"
    content = path.read_text()
    config = json.loads(content)
    if config["backend"] == "filesystem":
        config["filesystem"]["maxMessagesPerQueue"] = 3
        path.write_text(json.dumps(config))
        mq.stop()
        mq.start()
        full_queue(mq)
        path.write_text(content)
        mq.stop()
        mq.start()


def full_queue(mq):
    """The daemon keeps up to 3 messages in a queue. The queue "background" has had 4 since before that limit."""
    message = {"message": {"deviceId": "x"}}
    mq.ok("batch_publish", {"queue": "batch", "messages": [message] * 2})
    mq.reject("batch_publish", {"queue": "batch", "messages": [message] * 2}, "ERR_QUEUE_FULL")
    check(mq.state("batch", ready=2), "part of a refused batch stored")
    mq.publish("batch")
    consumed = mq.ok("batch_consume", {"queue": "batch", "consumerId": "worker"})["messages"]
    mq.settle("nack", consumed[0], requeue=False)
    refused = {"queue": "batch", "message": '{"deviceId":"x"}'}
    mq.reject("publish", refused, "ERR_QUEUE_FULL")
    check(mq.state("batch", inflight=2, dlq=1), "refused publish changed the queue")
    mq.settle("ack", consumed[1])
    mq.publish("batch")
    mq.reject("publish", refused, "ERR_QUEUE_FULL")
    mq.ok("reprocess", {"messageKey": consumed[0]["lease"]["messageKey"]})
    mq.settle("ack", consumed[2])
    for _ in range(2):
        mq.settle("ack", mq.consume("batch"))
    mq.empty("batch")


def malformed_stale(mq):
    # A link that cannot be followed is left alone and must not hold up the requests beside it.
    link = mq.root / "ipc/requests/loop.json"
    link.symlink_to(link.name)
    deep = '{"requestId":"deep","clientId":"deep","command":"health","payload":{"extra":%s}}' % ("[" * 60000 + "]" * 60000)
    # The parser's error for each of the last two texts quotes a byte that is not valid UTF-8 on its own.
    for content in ("{", json.dumps({"requestId": "expired", "clientId": "expired", "command": "health",
                                    "deadlineMs": 1, "payload": {}}), deep, b'{"requestId": "\xff"}', "한글",
                    *([UNREADABLE] if UNREADABLE.exists() else [])):
        request_id = uuid.uuid4().hex
        mq.submit(content, request_id)
        dead = mq.root / "ipc/dead" / f"{request_id}.json"
        reason = dead.with_suffix(".json.reason")
        eventually(lambda: reason.exists() and reason.stat().st_size, "bad request quarantine")
        check(dead.exists() and json.loads(reason.read_bytes())["reason"], "quarantine lost the request or its reason")
    # The error quotes the marker. It must not wait in a buffer until the daemon stops.
    marker = uuid.uuid4().hex
    mq.submit('{"' + marker, marker)
    eventually(lambda: marker in (mq.root / "daemon.log").read_text(errors="replace"), "error in the log of the running daemon")
    check(mq.ok("health", {})["status"] == "ok", "bad request stopped daemon")
    link.unlink()
    # Links like this in the folders of a queue, or a stored message that cannot be read, must not stop it either.
    key = mq.publish("damaged", "kept")
    stored = next((mq.root / "data").rglob(key.rsplit(":", 1)[1] + ".json"), None)
    links = [stored.with_name("loop.json"), stored.parent.with_name("dlq") / "loop.json"] if stored else []
    for link in links:
        link.symlink_to(link.name)
    if stored and UNREADABLE.exists():
        kept = stored.rename(stored.with_suffix(".kept"))
        stored.symlink_to(UNREADABLE)
        if stored.parent.name == "active":
            check(mq.consume("damaged")["message"] is None, "unreadable message delivered")
            kept.replace(stored.parent.with_name("dlq") / stored.name)
            mq.ok("reprocess_dlq", {"messageKey": key})
        else:
            mq.reject("consume", {"queue": "damaged", "consumerId": "worker"}, "ERR_INTERNAL_ERROR")
            kept.replace(stored)
    check(mq.state("damaged", ready=1), "message lost beside links")
    mq.settle("ack", mq.lease("damaged", key))
    mq.empty("damaged")
    for link in links:
        link.unlink()
    damaged_message(mq)


def damaged_message(mq):
    """A damaged message must not hold up the one behind it, and is delivered once it has been repaired."""
    key = mq.publish("damaged", "first", priority=1)
    after = mq.publish("damaged", "second")
    name = key.rsplit(":", 1)[1] + ".json"
    stored = next((mq.root / "data").rglob(name), None)
    if stored:
        content = stored.read_bytes()
        stored.write_text("{")
    else:
        with closing(sqlite3.connect(mq.root / "data/test.db")) as database, database:
            content = database.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()[0]
            database.execute("UPDATE kv SET value = '{' WHERE key = ?", (key,))
    mq.settle("ack", mq.lease("damaged", after))
    if stored and stored.exists():
        # The FileSystem store passes over the file, which stays where it is.
        check(mq.state("damaged", ready=1), "damaged message lost")
        stored.write_bytes(content)
    else:
        check(mq.state("damaged", dlq=1), "damaged message not in the DLQ")
        entry = mq.ok("list_dlq", {"queue": "damaged"})["messages"][0]
        check(entry["messageKey"] == key and entry["reason"].startswith("damaged message: "), f"wrong DLQ entry: {entry}")
        mq.reject("reprocess_dlq", {"messageKey": key}, "ERR_DLQ_NOT_FOUND")
        if stored:
            (stored.parent.with_name("dlq") / name).write_bytes(content)
        else:
            with closing(sqlite3.connect(mq.root / "data/test.db")) as database, database:
                database.execute("UPDATE kv SET value = ? WHERE key = ?", (content, key))
        mq.ok("reprocess_dlq", {"messageKey": key})
    result = mq.lease("damaged", key)
    check(result["message"]["attempt"] == 1, "damaged message counted as delivered")
    check(result["message"]["payload"] == {"deviceId": "first"}, "payload lost with the repair")
    mq.settle("ack", result)
    mq.empty("damaged")


def restart(mq):
    key = mq.publish("restart", "persisted")
    old = mq.lease("restart", key, visibility=1)
    mq.stop()
    mq.start()
    eventually(lambda: mq.state("restart", ready=1), "inflight recovery after graceful restart")
    current = mq.lease("restart", key)
    check(current["message"]["payload"]["deviceId"] == "persisted", "payload lost after restart")
    mq.reject("ack", old["lease"], "ERR_LEASE_MISMATCH")
    mq.settle("ack", current)
    mq.empty("restart")
    # Whoever reads the log may be gone, as in "MainMQ | head".
    mq.stop()
    reader, writer = os.pipe()
    os.close(reader)
    mq.start(writer)
    os.close(writer)
    mq.stop()
    mq.start()


def stop_during_start(mq):
    """Stop on the first console log and again as the last mailbox folder is created."""
    dead = mq.root / "ipc/dead"
    for stage in ("log", "mailbox"):
        if stage == "mailbox":
            shutil.rmtree(dead)
        with subprocess.Popen([str(mq.root / "MainMQ")], cwd=mq.root, stdout=subprocess.PIPE, text=True) as process:
            try:
                if stage == "log":
                    check(select.select([process.stdout], [], [], 5)[0], "daemon did not log its startup")
                else:
                    deadline = time.monotonic() + 5
                    # Do not sleep here, or the daemon has finished starting before the signal is sent.
                    while not dead.exists():
                        check(process.poll() is None and time.monotonic() < deadline, "missing mailbox folders")
                process.terminate()
                if stage == "mailbox":
                    process.send_signal(signal.SIGINT)
                output = process.communicate(timeout=10)[0]
            finally:
                process.kill()
        check(process.returncode == 0 and "Yi-Rang MQ stopped." in output,
              f"daemon stopped during startup ({stage}) ended with {process.returncode}: {output}")


def refused_settings(mq):
    """The daemon must say why and end before it makes or locks a file if its settings do not say which store to use or how
    durable it is, or if it would ignore or misread an argument."""
    folder = mq.root / "refused"
    folder.mkdir()
    binary = folder / "MainMQ"
    shutil.copy2(mq.root / binary.name, binary)
    path = folder / "main_mq_configuration.json"
    config = json.loads((mq.root / path.name).read_text())
    weaker = {**config["sqlite"], "journalMode": "WALL", "synchronous": "FULLL"}
    for changes, arguments, reasons in (
            ({"backend": "mysql"}, [], ["invalid backend (mysql), must be"]),
            ({"backend": "mysql"}, ["--backend", "sqlite"], ["invalid backend (mysql), must be"]),
            # The reason must be seen even if the console log is off, or only shows exceptions.
            ({"backend": "mysql"}, ["--write-console-log", "0"], ["invalid backend (mysql), must be"]),
            ({"backend": "mysql"}, ["--write-console-log", "1"], ["invalid backend (mysql), must be"]),
            ({}, ["--backend", "hybrid", "--write-console-log", "0"], ["invalid --backend (hybrid), must be"]),
            ({"backend": "hybrid", "sqlite": weaker}, [],
             ["invalid sqlite.journalMode (WALL), must be", "invalid sqlite.synchronous (FULLL), must be"]),
            ({"backend": 7}, ["--backend", "redis"], ["invalid backend (7), must be", "invalid --backend (redis), must be"]),
            ({}, ["--backend=filesystem"], ["Unknown option: --backend=filesystem"]),
            ({}, ["--write-console-log"], ["--write-console-log requires a value"])):
        path.write_text(json.dumps({**config, **changes}))
        done = subprocess.run([str(binary), *arguments], cwd=folder, capture_output=True, text=True, timeout=5)
        check(done.returncode == 1 and all(f"Failed to start: {reason}" in done.stdout for reason in reasons),
              f"daemon with {changes} {arguments} ended with {done.returncode}: {done.stdout}{done.stderr}")
        check("Backend: " not in done.stdout and set(folder.iterdir()) == {binary, path},
              f"daemon with {changes} {arguments} went on: {done.stdout}{list(folder.iterdir())}")
    shutil.rmtree(folder)


def client_timeout(mq):
    mq.stop()
    mq.cli("yirangmq-cli-publisher", "health", success=False)
    check(not list((mq.root / "ipc/requests").glob("*.json")), "timed-out client left request behind")
    # A folder in place of the response: reading it fails on Linux and yields nothing on macOS.
    def answer():
        request = eventually(lambda: next((mq.root / "ipc/requests").glob("*.json"), None), "client request", timeout=3)
        response = mq.root / "ipc/responses" / json.loads(request.read_text())["clientId"] / request.name
        request.unlink()
        response.mkdir()
        return response

    with ThreadPoolExecutor(1) as pool:
        answered = pool.submit(answer)
        output = mq.cli("yirangmq-cli-publisher", "health", success=False)
    response = answered.result()
    check("timeout" not in output, f"client did not notice the unreadable response: {output}")
    check(not response.exists(), "client left the unreadable response behind")
    # The paths of this daemon are relative, so it needs its working folder.
    done = subprocess.run([str(mq.root / "MainMQ")], **gone(mq.root), capture_output=True, text=True, timeout=5)
    check(done.returncode == 1 and "Failed to initialize backend" in done.stdout,
          f"daemon without a working folder ended with {done.returncode}: {done.stdout}{done.stderr}")
    # A file in place of the mailbox folder: the daemon must still say why it ends.
    mailbox = mq.root / "ipc"
    kept = mailbox.rename(mq.root / "ipc.kept")
    mailbox.touch()
    done = subprocess.run([str(mq.root / "MainMQ")], cwd=mq.root, capture_output=True, text=True, timeout=5)
    check(done.returncode == 1 and "Failed to start MailboxHandler: failed to create directory" in done.stdout,
          f"daemon without a mailbox folder ended with {done.returncode}: {done.stdout}{done.stderr}")
    mailbox.unlink()
    kept.rename(mailbox)
    refused_settings(mq)
    stop_during_start(mq)
    # A configuration that cannot be read leaves the daemon with its defaults.
    config = mq.root / "main_mq_configuration.json"
    kept = config.rename(config.with_suffix(".kept"))
    for target in (config.name, UNREADABLE):
        config.symlink_to(target)
        mq.start()
        mq.stop()
        config.unlink()
    kept.replace(config)
    mq.start()
    mq.cli("yirangmq-cli-publisher", "health")


CASES = [health_cli, invalid_requests, ownership, direct_routing, nack_dlq, expired_lease,
         extended_lease, delay_ttl, concurrent_consumers, batch, malformed_stale, restart, client_timeout]


def seed_background(mq):
    key = mq.publish("background", "held", targetConsumerId="held")
    mq.lease("background", key, "held", 3600)
    mq.publish("background", "ready", targetConsumerId="reserved")
    mq.publish("background", "delayed", targetConsumerId="reserved", delayMs=3600000)
    key = mq.publish("background", "dead", targetConsumerId="dead")
    mq.settle("nack", mq.lease("background", key, "dead"), requeue=False, reason="background")
    check(mq.state("background", ready=1, inflight=1, delayed=1, dlq=1), "background setup failed")


def check_demo_failures(binary_dir):
    # These protocol doubles test the test tools themselves, separately from real-daemon cases.
    delivery = {"message": {"messageKey": "msg:telemetry:probe", "attempt": 1, "payload": {}},
                "lease": {"leaseId": "probe", "messageKey": "msg:telemetry:probe",
                          "consumerId": "demo-worker-01", "leaseUntil": 1}}
    probes = [
        ("sensor-timeout", "sensor", ["--count", "1", "--bad-frame", "0"],
         {"health": {"status": "ok"}}),
        ("ack-timeout", "worker", ["--stall-ms", "10", "--max-messages", "1"],
         {"consume_next": delivery}),
        ("backend-error", "worker", ["--stall-ms", "10", "--max-messages", "1"],
         {"consume_next": delivery, "ack": "database unavailable"}),
        ("consumer-timeout", "worker", ["--idle-exit-ms", "100"], {}),
        ("missing-delivery", "worker", ["--idle-exit-ms", "100", "--expect-messages", "1"],
         {"consume_next": {"message": None}}),
        ("conflicting-state-bounds", "monitor",
         ["wait", "--state", "ready", "--count", "1", "--max", "0", "--timeout-ms", "100"],
         {"status": {"metrics": {"ready": 0, "inflight": 0, "delayed": 0, "dlq": 0}}}),
        ("missing-state-counter", "monitor", ["check-empty"],
         {"status": {"metrics": {"ready": 0, "delayed": 0, "dlq": 0}, "policy": {}}}),
    ]
    for name, binary, arguments, replies in probes:
        with tempfile.TemporaryDirectory(prefix="yirangmq-probe-") as directory:
            root = Path(directory)
            requests = root / "ipc/requests"
            requests.mkdir(parents=True)
            with (root / "probe.log").open("w") as log:
                process = subprocess.Popen(
                    [str(binary_dir / f"yirangmq-demo-{binary}"), *arguments,
                     "--ipc-root", str(root / "ipc"), "--timeout", "100"],
                    cwd=root, stdout=log, stderr=subprocess.STDOUT,
                )
                try:
                    deadline = time.monotonic() + 4
                    while process.poll() is None and time.monotonic() < deadline:
                        for path in requests.glob("*.json"):
                            request = json.loads(path.read_text())
                            path.unlink()
                            reply = replies.get(request["command"])
                            if reply is None:
                                continue
                            response = {"requestId": request["requestId"], "ok": not isinstance(reply, str)}
                            if isinstance(reply, str):
                                response["error"] = {"code": "ERR_INTERNAL_ERROR", "message": reply}
                            else:
                                response["data"] = reply
                            target = root / "ipc/responses" / request["clientId"] / f"{request['requestId']}.json"
                            target.parent.mkdir(parents=True, exist_ok=True)
                            temporary = target.with_suffix(".tmp")
                            temporary.write_text(json.dumps(response))
                            temporary.replace(target)
                        time.sleep(0.005)
                    check(process.poll() == 1, f"{name}: expected exit 1, got {process.poll()}")
                    print(f"PASS harness-guard/{name}", flush=True)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=3)


def prepare_agent(binary_dir, root, script=None, allow_mutation=False):
    """Copy only the binary: the resources beside it may hold a user's own settings."""
    agent = root / "yirangmq-agent"
    shutil.copy2(binary_dir / agent.name, agent)
    (root / "agent_system_prompt.md").write_text("Diagnose the queue.")
    provider = {"type": "none"} if script is None else {"type": "scripted", "scriptPath": str(script)}
    write_agent_config(root, {
        "ipc": {"root": "./ipc", "requestsDir": "requests", "responsesDir": "responses", "timeoutMs": 500},
        "clientId": "yirang-agent",
        "queues": [{"name": "agent"}],
        "watch": {"pollIntervalMs": 1000, "unreachableCount": 2},
        "agent": {"allowMutation": allow_mutation},
        "provider": provider,
        "output": {"transcriptDir": str(root), "reportDir": str(root)},
        "logging": {"logRoot": "./logs"},
    })
    return agent


def write_agent_config(root, changes):
    path = root / "agent_configuration.json"
    config = json.loads(path.read_text()) if path.exists() else {}
    path.write_text(json.dumps({**config, **changes}))


def read_rows(root, prefix):
    rows = []
    for report in root.glob(f"{prefix}-*.jsonl"):
        for line in report.read_text().splitlines(keepends=True):
            if line.endswith("\n"):
                rows.append(json.loads(line))
    return rows


def run_agent(root, agent, scenario, *args, command="watch"):
    with (root / "agent.log").open("w") as log:
        process = subprocess.Popen([agent, command, *args], cwd=root, stdout=log, stderr=subprocess.STDOUT)

        def find_row(prefix, **expected):
            check(process.poll() is None, "agent exited unexpectedly")
            for row in read_rows(root, prefix):
                if all(row.get(key) == value for key, value in expected.items()):
                    return row
            return None

        try:
            scenario(find_row)
            process.terminate()
            check(process.wait(timeout=5) == 0, "agent did not exit cleanly")
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)


def trigger_dlq(mq, find_row):
    baseline = eventually(lambda: find_row("report", type="baseline"), "baseline", timeout=8)
    check(baseline["daemonReachable"] and baseline["queues"][0]["registered"], "bad baseline")
    key = mq.publish("agent", "agent-test")
    lease = mq.lease("agent", key)
    mq.settle("nack", lease, requeue=False, reason="agent-test")
    event = eventually(lambda: find_row("events", kind="dlq.increased", queue="agent"), "DLQ increase", timeout=8)
    check(event["payload"]["newKeys"] == [key], "wrong DLQ key")
    return key, event


def break_store(mq):
    """Let every status of the queue "agent" fail while the daemon keeps running."""
    inbox = mq.root / "data/fs/agent/inbox"
    if inbox.is_dir():
        inbox.rename(inbox.with_name("inbox.backup"))
        inbox.touch()
        return
    with closing(sqlite3.connect(mq.root / "data/test.db")) as database, database:
        database.execute("ALTER TABLE msg_index RENAME TO msg_index_backup")


def limit_file_size():
    """Room for the baseline and event rows but not for the batch row."""
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (500, 500))


def watch_no_llm(binary_dir, mq):
    root = mq.root
    agent = prepare_agent(binary_dir, root)
    mq.start()

    def scenario(find_row):
        _, event = trigger_dlq(mq, find_row)
        batch = eventually(lambda: find_row("report", type="batch", mode="rules"), "rules report", timeout=8)
        check(event in batch["events"] and "dlq.increased agent" in batch["summary"], "missing diagnosis")
        break_store(mq)
        event = eventually(lambda: find_row("events", kind="queue.unreachable"), "failing status", timeout=8)
        check((event["scope"], event["queue"], event["severity"]) == ("queue", "agent", "alert")
              and event["payload"] == {"failures": 2, "error": "ERR_INTERNAL_ERROR"}, f"wrong event: {event}")
        mq.stop()
        eventually(lambda: find_row("events", kind="daemon.unreachable"), "daemon timeout", timeout=8)

    run_agent(root, agent, scenario, "--no-llm")
    down = [row for row in read_rows(root, "events") if row["kind"] == "daemon.unreachable"]
    check(any(down[0] in row.get("events", []) for row in read_rows(root, "report")),
          "shutdown lost the final batch")

    # Ctrl-C on "watch | tee" closes the console first.
    with subprocess.Popen([agent, "watch", "--no-llm", "--report-dir", str(root / "piped")], cwd=root,
                          stdout=subprocess.PIPE) as process:
        try:
            eventually(lambda: read_rows(root / "piped", "report"), "piped baseline", timeout=8)
            process.stdout.close()
            process.terminate()
            check(process.wait(timeout=5) == 0, f"closed console ended watch with {process.returncode}")
        finally:
            process.kill()

    # Like the daemon, the agent leaves out only the broken entries of the daemon configuration.
    daemon_config = root / "main_mq_configuration.json"
    config = json.loads(daemon_config.read_text())
    config["queues"][:0] = [{"name": "line 1"}, {"name": "a.b"}, {"name": 7}, {}, "text"]
    daemon_config.write_text(json.dumps(config))
    write_agent_config(root, {"daemonConfigPath": str(daemon_config)})
    bounded = root / "bounded"
    done = subprocess.run([agent, "watch", "--no-llm", "--max-cycles", "1", "--report-dir", str(bounded),
                           "--ipc-root", str(root / "ipc")], **gone(root), capture_output=True, text=True, timeout=10)
    check(done.returncode == 0, f"bounded watch failed: {done.stdout}{done.stderr}")
    rows = read_rows(bounded, "report")
    check(len(rows) == 1 and not rows[0]["daemonReachable"], "bad bounded baseline")
    names = [queue["name"] for queue in rows[0]["queues"]]
    check("background" in names and "line 1" not in names and "a.b" not in names, f"wrong daemon queues: {names}")

    # A bounded run waits for its last batch, but not for one that cannot be written.
    write_agent_config(root, {"daemonConfigPath": "", "watch": {"pollIntervalMs": 1000, "unreachableCount": 1}})
    done = subprocess.run([agent, "watch", "--no-llm", "--max-cycles", "1", "--report-dir", str(root / "full")],
                          cwd=root, capture_output=True, text=True, timeout=10, preexec_fn=limit_file_size)
    check(done.returncode == 1 and "could not be written" in done.stdout,
          f"unwritable batch ended with {done.returncode}: {done.stdout}{done.stderr}")


def scripted_reply(stop_reason, *content):
    return {"type": "message", "role": "assistant", "model": "scripted", "stop_reason": stop_reason,
            "content": list(content)}


def watch_scripted(binary_dir, mq):
    root = mq.root
    script = root / "provider_script.json"
    diagnosis = "IT-15 diagnosis: a message moved to the DLQ."
    script.write_text(json.dumps([
        scripted_reply("tool_use", {"type": "text", "text": "Inspecting the agent queue."},
                       {"type": "tool_use", "id": "toolu_status", "name": "mq_queue_status",
                        "input": {"queue": "agent"}},
                       {"type": "tool_use", "id": "toolu_dlq", "name": "mq_list_dlq",
                        "input": {"queue": "agent", "limit": 10}}),
        scripted_reply("end_turn", {"type": "text", "text": diagnosis}),
    ]))
    agent = prepare_agent(binary_dir, root, script)
    mq.start()
    asked = subprocess.run([agent, "ask", "why?"], cwd=root, capture_output=True, text=True, timeout=10)
    check(asked.returncode == 0 and asked.stdout.splitlines().count(diagnosis) == 1,
          f"ask failed: {asked.stdout}{asked.stderr}")
    rows = [row for row in read_rows(root, "report") if row["type"] == "ask"]
    check(rows, "ask row missing")
    check(rows[0]["status"] == "completed" and rows[0]["turns"] == 2, "bad ask row")

    def scenario(find_row):
        key, event = trigger_dlq(mq, find_row)
        batch = eventually(lambda: find_row("report", type="batch", mode="llm"), "LLM diagnosis", timeout=8)
        check(event in batch["events"] and batch["stopReason"] == "end_turn", "bad LLM batch row")
        check(batch["assistantText"].startswith("IT-15 diagnosis"), "missing assistant text")
        entries = [row for row in read_rows(root, "transcript") if row["request_id"] == batch["requestId"]]
        uses = [block["id"] for row in entries if row.get("role") == "assistant"
                for block in row["content"] if block["type"] == "tool_use"]
        results = [block for row in entries if row.get("role") == "user"
                   for block in row["content"] if block.get("type") == "tool_result"]
        check(uses == ["toolu_status", "toolu_dlq"], f"unexpected tool calls: {uses}")
        check([block["tool_use_id"] for block in results] == uses, "unpaired tool_use and tool_result")
        check(not any(block["is_error"] for block in results), "tool call failed")
        status = json.loads(results[0]["content"])
        check(status["registered"] is True and status["metrics"]["dlq"] == 1, "bad mq_queue_status result")
        dlq = json.loads(results[1]["content"])
        check(any(message["messageKey"] == key for message in dlq["messages"]), "DLQ key missing from mq_list_dlq")
        check(entries[-1]["type"] == "outcome" and entries[-1]["status"] == "completed", "loop did not complete")
        mq.stop()
        down = eventually(lambda: find_row("events", kind="daemon.unreachable"), "daemon timeout", timeout=8)
        fallback = eventually(lambda: find_row("report", type="batch", llmError="script_exhausted"),
                              "rules fallback", timeout=8)
        check(down in fallback["events"] and fallback["mode"] == "rules", "fallback row lost the event")

    run_agent(root, agent, scenario)

    # A bounded run finishes the diagnosis of its last cycle instead of cancelling it.
    write_agent_config(root, {"queues": [{"name": "agent", "backlogThreshold": 1}]})
    script.write_text(json.dumps([scripted_reply("end_turn", {"type": "text", "text": "bounded diagnosis"})]))
    mq.start()
    mq.publish("agent", "agent-test")
    bounded = root / "bounded"
    done = subprocess.run([agent, "watch", "--max-cycles", "1", "--report-dir", str(bounded)],
                          cwd=root, capture_output=True, text=True, timeout=10)
    check(done.returncode == 0, f"bounded watch failed: {done.stdout}{done.stderr}")
    batches = [row for row in read_rows(bounded, "report") if row["type"] == "batch"]
    check([row.get("assistantText") for row in batches] == ["bounded diagnosis"], f"diagnosis lost: {batches}")

    # A signal still cancels that diagnosis.
    script.write_text(json.dumps([
        scripted_reply("tool_use", *({"type": "tool_use", "id": f"toolu_{number}", "name": "mq_health", "input": {}}
                                     for number in range(200))),
        scripted_reply("end_turn", {"type": "text", "text": "too late"}),
    ]))
    stopped = root / "stopped"
    run_agent(root, agent, lambda _: eventually(lambda: read_rows(stopped, "report"), "bounded baseline", timeout=8),
              "--max-cycles", "1", "--report-dir", str(stopped))
    batches = [row for row in read_rows(stopped, "report") if row["type"] == "batch"]
    check([row.get("llmError") for row in batches] == ["cancelled"], f"signal ignored: {batches}")

    # So does a signal during the tool calls of an ask, which start once the question and the reply are on record.
    known = len(read_rows(root, "transcript"))
    run_agent(root, agent, lambda _: eventually(lambda: len(read_rows(root, "transcript")) >= known + 2, "tool calls"),
              "why?", command="ask")
    check("without a diagnosis: cancelled" in (root / "agent.log").read_text(), "ask ignored the signal")

    script.write_text("[]")
    asked = subprocess.run([agent, "ask", "why?"], cwd=root, capture_output=True, text=True, timeout=10)
    check(asked.returncode == 1 and "script_exhausted" in asked.stderr, "ask without a diagnosis must fail")

    # The way out of a missing HTTP transport has to be one that the command accepts.
    write_agent_config(root, {"provider": {"type": "anthropic"}})
    for args, rules_offered in ((["ask", "q"], False), (["watch"], True)):
        done = subprocess.run([agent, *args], cwd=root, capture_output=True, text=True, timeout=10)
        output = done.stdout + done.stderr
        check(done.returncode == 1 and "provider.type=scripted" in output
              and ("--no-llm" in output) == rules_offered, f"wrong advice from {args[0]}: {output}")


def answer_prompt(root, agent, answer, *, use_stderr=False):
    """Run ask on a real terminal and let answer(pid, terminal) act once the approval prompt is shown.

    The prompt has to reach the input terminal, and an approval typed before it is void.
    """
    terminal, inner = pty.openpty()
    os.write(terminal, b"y\n")
    with (root / "agent.log").open("a") as log:
        process = subprocess.Popen([agent, "ask", "reprocess the dead letter"], cwd=root, stdin=inner,
                                   stdout=log if use_stderr else inner, stderr=inner if use_stderr else log)
    os.close(inner)
    output = b""
    deadline = time.monotonic() + 8
    try:
        while process.poll() is None and time.monotonic() < deadline:
            if select.select([terminal], [], [], 0.02)[0]:
                try:
                    output += os.read(terminal, 4096)
                except OSError:  # Linux reports a closed terminal as EIO.
                    pass
            if answer and b"[y/N]: " in output:
                answer(process.pid, terminal)
                answer = None
    finally:
        process.kill()
        code = process.wait()
        os.close(terminal)
    check(code == 0, f"ask on a terminal ended with {code}: {output.decode(errors='replace')}")


def terminal_session(play, failure):
    """Let play() lead a new terminal session in a child, which has to end with exit code 0."""
    leader, terminal = pty.fork()
    if leader == 0:
        signal.signal(signal.SIGHUP, signal.SIG_DFL)  # Under nohup the hang-up below would end nothing.
        code = 1
        try:
            code = play()
        except Exception:
            traceback.print_exc()
        finally:
            os._exit(code)  # Never return into the runner from here.
    output = b""
    try:
        while select.select([terminal], [], [], 20)[0] and (chunk := os.read(terminal, 4096)):
            output += chunk
    except OSError:  # Linux reports a closed terminal as EIO.
        pass
    os.close(terminal)  # Hangs up on a process that still waits for input.
    code = os.waitstatus_to_exitcode(os.waitpid(leader, 0)[1])
    check(code == 0, f"{failure}, exit code {code}: {output.decode(errors='replace')}")


def signal_background_ask(root, agent):
    """Signal an ask that the kernel stopped because it needed the terminal from the background."""
    def shell():  # The kernel only stops the agent while a parent in its session could bring it forward.
        if hasattr(os, "sched_setaffinity"):  # A signal taken by the wrong thread only shows reliably on one CPU.
            os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
        process = subprocess.Popen([agent, "ask", "reprocess"], cwd=root, preexec_fn=os.setpgrp)
        try:
            eventually(lambda: os.WIFSTOPPED(os.waitpid(process.pid, os.WNOHANG | os.WUNTRACED)[1]), "stopped")
            process.send_signal(signal.SIGTERM)
            process.send_signal(signal.SIGCONT)
            return process.wait(timeout=5)
        finally:
            process.kill()

    terminal_session(shell, "background ask did not stop or ignored SIGTERM")


def orphan_background_ask(root, agent):
    """Run ask in the background with no shell to bring it forward: it is refused instead of left waiting."""
    def orphan():
        foreground = subprocess.Popen(["sleep", "30"], preexec_fn=os.setpgrp)
        os.tcsetpgrp(0, foreground.pid)
        os.chdir(root)
        os.execv(agent, [agent, "ask", "reprocess"])

    terminal_session(orphan, "background ask without a shell was not refused")


def ask_approval(binary_dir, mq):
    root = mq.root
    script = root / "provider_script.json"
    agent = prepare_agent(binary_dir, root, script, allow_mutation=True)
    mq.start()
    key = mq.publish("agent", "agent-test")
    mq.settle("nack", mq.lease("agent", key), requeue=False, reason="agent-test")
    script.write_text(json.dumps([
        scripted_reply("tool_use", {"type": "tool_use", "id": "toolu_reprocess", "name": "mq_reprocess_dlq",
                                    "input": {"message_key": key}}),
        scripted_reply("end_turn", {"type": "text", "text": "IT-16 done"}),
    ]))

    # Nobody is asked without a terminal, and the transcript must not blame an operator for it.
    asked = subprocess.run([agent, "ask", "reprocess"], cwd=root, stdin=subprocess.DEVNULL, capture_output=True,
                           text=True, timeout=10)
    results = [block["content"] for row in read_rows(root, "transcript") if row.get("role") == "user"
               for block in row["content"] if block["type"] == "tool_result"]
    check(asked.returncode == 0 and len(results) == 1 and "unattended" in results[0], f"wrong denial: {results}")

    signal_background_ask(root, agent)
    orphan_background_ask(root, agent)
    check(sorted(row["status"] for row in read_rows(root, "report")) == ["cancelled", "completed", "completed"],
          "background ask was not cancelled, or not refused without a shell")
    check(mq.state("agent", dlq=1), "background ask reprocessed the dead letter")

    # Terminal input alone cannot authorize a change when the prompt cannot be displayed.
    terminal, inner = pty.openpty()
    other, different_terminal = pty.openpty()
    reader, writer = os.pipe()
    os.close(reader)
    try:
        with os.fdopen(os.open(os.ttyname(inner), os.O_RDONLY | os.O_NOCTTY), "rb") as read_only:
            for output in (writer, subprocess.DEVNULL, read_only, different_terminal):
                asked = subprocess.run([agent, "ask", "reprocess"], cwd=root, stdin=inner, stdout=output,
                                       stderr=subprocess.PIPE, text=True, timeout=5, check=False)
                check(asked.returncode == 0 and "without a diagnosis: cancelled" in asked.stderr,
                      f"lost prompt did not cancel ask: {asked.stderr}")
                check(mq.state("agent", dlq=1), "lost prompt reprocessed the dead letter")
    finally:
        os.close(writer)
        os.close(different_terminal)
        os.close(other)
        os.close(inner)
        os.close(terminal)

    def interrupt(number, reply=b""):
        def act(pid, terminal):
            os.kill(pid, number)
            os.write(terminal, reply)
        return act

    # A signal ends the prompt by itself, and an approval typed right after it is void.
    for answer, status, kept in (
            (interrupt(signal.SIGINT), "cancelled", True),
            (interrupt(signal.SIGTERM), "cancelled", True),
            (interrupt(signal.SIGINT, b"y\n"), "cancelled", True),
            (interrupt(signal.SIGTERM, b"y\n"), "cancelled", True),
            (lambda _, terminal: os.write(terminal, b"n\n"), "completed", True),
            (lambda _, terminal: os.write(terminal, b"\x04"), "completed", True),
            (lambda _, terminal: os.write(terminal, b"y\n"), "completed", False)):
        before = {row["sessionId"] for row in read_rows(root, "report")}
        answer_prompt(root, agent, answer)
        rows = [row for row in read_rows(root, "report") if row["sessionId"] not in before]
        check([row["status"] for row in rows] == [status], f"expected {status}: {rows}")
        check(mq.state("agent", dlq=1) if kept else mq.state("agent", ready=1), f"wrong queue state after {status}")

    mq.settle("nack", mq.lease("agent", key), requeue=False, reason="agent-test")
    answer_prompt(root, agent, lambda _, terminal: os.write(terminal, b"y\n"), use_stderr=True)
    check(mq.state("agent", ready=1), "approval on stderr did not reprocess the dead letter")


AGENT_CASES = [("IT-14", watch_no_llm), ("IT-15", watch_scripted), ("IT-16", ask_approval)]


def agent_scenarios(binary_dir, backends):
    passed = failed = skipped = 0
    enabled = (binary_dir / "yirangmq-agent.enabled").read_text().strip() == "1"
    for backend in backends:
        if not enabled:
            print("SKIP agent scenarios: YIRANG_BUILD_AGENT is off", flush=True)
            skipped += 1
            continue
        for number, scenario in AGENT_CASES:
            label = f"agent/{backend}/{number}/{scenario.__name__}"
            with tempfile.TemporaryDirectory(prefix="yirangmq-agent-") as directory:
                root = Path(directory)
                mq = Daemon(binary_dir, root, backend, "poll", extra_queues=("agent",))
                try:
                    scenario(binary_dir, mq)
                    passed += 1
                    print(f"PASS {label}", flush=True)
                except (AssertionError, OSError, ValueError, KeyError, TypeError, IndexError,
                        subprocess.SubprocessError) as error:
                    failed += 1
                    print(f"FAIL {label}: {error}", flush=True)
                    mq.log.flush()
                    for path in (root / "daemon.log", root / "agent.log"):
                        if path.exists():
                            print(path.read_text(errors="replace")[-8000:], flush=True)
                finally:
                    mq.cleanup()
    print(f"Agent scenarios: {passed} passed, {failed} failed, {skipped} skipped", flush=True)
    return failed


def take(mq, queue, key):
    """Consume the message, which was published with the name of its queue as the marker, and acknowledge it."""
    result = mq.lease(queue, key)
    check(result["message"]["payload"] == {"deviceId": queue}, f"payload changed: {result}")
    mq.settle("ack", result)


def lost_commits(mq):
    """A power cut can take back the last commits of the database but not the file moves that belong to them."""
    keys = {queue: mq.publish(queue, queue) for queue in ("acked", "nacked", "reprocessed")}
    mq.settle("nack", mq.lease("reprocessed", keys["reprocessed"]), requeue=False)
    leases = {queue: mq.lease(queue, keys[queue], visibility=2) for queue in ("acked", "nacked")}
    database = {path: path.read_bytes() for path in (mq.root / "data").glob("test.db*")}
    mq.settle("ack", leases["acked"])
    mq.settle("nack", leases["nacked"], requeue=False)
    mq.ok("reprocess", {"messageKey": keys["reprocessed"]})
    mq.kill()
    for path, content in database.items():
        path.write_bytes(content)

    def reprocessed():
        check(mq.state("reprocessed", dlq=1), "the commit of the reprocess was not lost")
        mq.ok("reprocess", {"messageKey": keys["reprocessed"]})
        take(mq, "reprocessed", keys["reprocessed"])
        mq.empty("reprocessed")

    def acked():
        eventually(lambda: mq.state("acked", ready=1), "end of the lease whose ACK was lost")
        take(mq, "acked", mq.publish("acked", "acked"))
        mq.empty("acked")

    def nacked():
        eventually(lambda: mq.state("nacked", ready=1), "end of the lease whose NACK was lost")
        take(mq, "nacked", mq.publish("nacked", "nacked"))
        check(mq.state("nacked", dlq=1), "message not in the DLQ")
        mq.ok("reprocess", {"messageKey": keys["nacked"]})
        take(mq, "nacked", keys["nacked"])
        mq.empty("nacked")

    return [reprocessed, acked, nacked, mq.stop]


def misplaced_leases(mq):
    """A message is moved before its lease file is written, and again before that file is deleted."""
    keys = {queue: mq.publish(queue, queue) for queue in ("unleased", "acked")}
    leases = {queue: mq.lease(queue, key, visibility=2) for queue, key in keys.items()}
    unwritten, undeleted = (mq.root / "data/fs/meta/leases" / f"{key.replace(':', '_')}.json" for key in keys.values())
    content = undeleted.read_bytes()
    mq.settle("ack", leases["acked"])
    mq.kill()
    unwritten.unlink()
    undeleted.write_bytes(content)

    def unleased():
        eventually(lambda: mq.state("unleased", ready=1), "return of the message without a lease")
        take(mq, "unleased", keys["unleased"])
        mq.empty("unleased")

    def acked():
        eventually(lambda: not undeleted.exists(), "removal of the lease without a message")
        mq.empty("acked")

    def log():  # The daemon writes the last part of its log when it ends.
        check("move failed" not in (mq.root / "daemon.log").read_text(errors="replace"), "a move was tried in vain")

    return [unleased, acked, mq.stop, log]


def interrupted_moves(mq, interrupt):
    """Kill the daemon between two writes that belong together and check each message after one restart."""
    mq.start()
    steps = interrupt(mq)
    mq.start()
    failures = []
    for step in steps:
        try:
            step()
        except (AssertionError, OSError) as error:  # The other messages are checked all the same.
            failures.append(f"{step.__name__}: {error}")
    check(not failures, "; ".join(failures))


def second_daemon(mq):
    """A daemon must not start on the store or the mailbox of another one, but at once when that one is gone."""
    mq.start()
    path = mq.root / "main_mq_configuration.json"
    config = json.loads(path.read_text())
    store_lock = "./data/fs/.lock" if config["backend"] == "filesystem" else "./data/test.db.daemon.lock"
    held = mq.lease("restart", mq.publish("restart"))

    def refused(folder, lock):
        for arguments in ([], ["--write-console-log", "0"]):
            done = subprocess.run([str(folder / "MainMQ"), *arguments], cwd=folder, capture_output=True, text=True, timeout=5)
            check(done.returncode == 1 and done.stdout.count(f"another daemon has locked {lock}\n") == 1,
                  f"second daemon in {folder.name} {arguments} ended with {done.returncode}: {done.stdout}{done.stderr}")
        check(mq.state("restart", inflight=1), "second daemon changed the leased message")

    def shared(name, *settings):
        """The folder of a daemon that has only these settings in common with the first one. Its other paths are relative."""
        folder = mq.root / name
        folder.mkdir()
        for file in ("MainMQ", "sqlite_schema.sql"):
            shutil.copy2(mq.root / file, folder / file)
        changed = copy.deepcopy(config)
        for section, key in settings:
            changed[section][key] = str(mq.root / config[section][key])
        (folder / path.name).write_text(json.dumps(changed))
        return folder

    refused(mq.root, store_lock)
    refused(shared("same-mailbox", ("ipc", "root")), mq.root / "ipc/.lock")
    refused(shared("same-store", ("sqlite", "dbPath"), ("filesystem", "root")), mq.root / store_lock)
    mq.settle("ack", held)
    mq.empty("restart")
    mq.kill()
    mq.start()
    mq.stop()
    mq.start()
    mq.stop()
    # The FileSystem store may be in the folder of the mailbox. The daemon must not take its own lock for another one.
    config["filesystem"]["root"] = config["ipc"]["root"]
    path.write_text(json.dumps(config))
    mq.start()
    mq.stop()


def recovery_scenarios(binary_dir, backends):
    passed = failed = 0
    for backend, number, scenario, *arguments in (
            ("hybrid", "IT-17", interrupted_moves, lost_commits),
            ("filesystem", "IT-17", interrupted_moves, misplaced_leases),
            *((backend, "IT-18", second_daemon) for backend in backends)):
        if backend not in backends:
            continue
        label = f"{backend}/{number}/{scenario.__name__}"
        with tempfile.TemporaryDirectory(prefix="yirangmq-recovery-") as directory:
            mq = Daemon(binary_dir, Path(directory), backend, "poll",
                        extra_queues=("acked", "nacked", "reprocessed", "unleased"))
            try:
                scenario(mq, *arguments)
                passed += 1
                print(f"PASS {label}", flush=True)
            except (AssertionError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
                failed += 1
                print(f"FAIL {label}: {error}", flush=True)
                print((mq.root / "daemon.log").read_text(errors="replace")[-8000:], flush=True)
            finally:
                mq.cleanup()
    print(f"Recovery and second daemon scenarios: {passed} passed, {failed} failed", flush=True)
    return failed


def main():
    check(len(CASES) == 13, "IT-14 and later are run separately")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=Path("/app"))
    parser.add_argument("--backend", choices=["all", "sqlite", "filesystem", "hybrid"], default="all")
    parser.add_argument("--mode", choices=["all", "poll", "event"], default="all")
    args = parser.parse_args()
    binary_dir = args.bin_dir.resolve()
    backends = ["sqlite", "filesystem", "hybrid"] if args.backend == "all" else [args.backend]
    modes = ["poll", "event"] if args.mode == "all" else [args.mode]
    # The programs must not depend on the locale that their environment names.
    os.environ["LC_ALL"] = "not-installed"
    check_demo_failures(binary_dir)
    passed = 0
    failed = 0
    for backend in backends:
        for mode in modes:
            with tempfile.TemporaryDirectory(prefix="yirangmq-integration-") as directory:
                mq = Daemon(binary_dir, Path(directory), backend, mode)
                label = f"{backend}/{mode}"
                try:
                    mq.start()
                    seed_background(mq)
                    for round_number in (1, 2):
                        # Reuse the same daemon/storage with mixed residual states; reverse order on repeat.
                        ordered = CASES if round_number == 1 else list(reversed(CASES))
                        for case in ordered:
                            label = f"{backend}/{mode}/round-{round_number}/IT-{CASES.index(case) + 1:02}/{case.__name__}"
                            case(mq)
                            check(mq.state("background", ready=1, inflight=1, delayed=1, dlq=1),
                                  "scenario changed unrelated residual messages")
                            passed += 1
                            print(f"PASS {label}", flush=True)
                    label = f"{backend}/{mode}/graceful-shutdown"
                    mq.stop()
                    print(f"PASS {label}", flush=True)
                except (AssertionError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as error:
                    failed += 1
                    print(f"FAIL {label}: {error}", flush=True)
                    mq.log.flush()
                    print((mq.root / "daemon.log").read_text(errors="replace")[-8000:], flush=True)
                finally:
                    mq.cleanup()
    print(f"Operational scenarios: {passed} passed, {failed} failed", flush=True)
    failed += recovery_scenarios(binary_dir, backends)
    failed += agent_scenarios(binary_dir, backends)
    return 1 if failed else 0


def handle_termination(signum, _frame):
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, handle_termination)
    raise SystemExit(main())
