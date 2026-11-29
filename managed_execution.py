"""Managed execution bound to the generation one management command opened.

This module pairs a restarting-safe ``Gateway`` with its ``Source`` upstream
over the existing pipeline transport:

* The gateway persists every management intent (``command_id`` + execution
  ``key``) in a local state file *before* the activation command is
  submitted. One intent causes at most one activation write, ever: a lost
  confirmation leaves a pending intent that is later settled only through
  the upstream's authoritative per-command record (a replayable query),
  never by re-issuing the activation. A genuinely new intention is expressed
  with a new command id.
* The upstream keeps each command's result as a stable historical fact
  (revoking a generation never rewrites ``applied``), keeps at most one
  generation per key in the open or revoke-waiting state, and binds a
  generation's validity to job admission. After the injectable
  ``before_admission`` stop point, admission is a check-and-register section
  that never yields the event loop, so it linearizes with ``revoke``
  flipping the generation closed: a job either registers while the
  generation is still open (revocation then waits for it) or observes the
  closed flag and is rejected as ``retired``. Admitted jobs run in their own
  tasks and release their admission only when the ``run`` callback truly
  exits, however the response path fares -- a discarded channel cancels at
  most the task waiting to deliver that response.

Wire bodies are JSON objects (``"v": 1``); binary job payloads and results
travel base64-encoded. Frames, deadlines and the error contract are those of
``pipeline_client`` and ``deadline``: a non-replayable command that was
written and then lost surfaces as ``OutcomeUnknown`` and is never resent,
and the caller's entering ``deadline_scope`` bounds every wait without
renewal.
"""
import asyncio
import base64
import binascii
import json
import os

from pipeline_client import PipelineError

__all__ = [
    "Gateway",
    "Source",
    "CommandConflict",
    "DependencyUnavailable",
    "JobFailed",
    "ProtocolError",
]

_STATE_VERSION = 1
_PROTOCOL_VERSION = 1
_MAX_IDENT = 64
_MAX_JOB_BYTES = 4096  # 4 KiB, for both job payloads and job results

_STATUS_PENDING = "pending"
_STATUS_APPLIED = "applied"
_STATUS_NOT_APPLIED = "not_applied"


class CommandConflict(Exception):
    """The same command id was reused with a different execution key."""


class DependencyUnavailable(Exception):
    """The command's generation cannot take the job (checked before or at
    admission).

    ``reason`` is ``"pending"`` (no trustworthy conclusion yet),
    ``"not_applied"`` (the activation definitively never took effect) or
    ``"retired"`` (the upstream confirmed the generation is gone).
    """

    def __init__(self, reason):
        if reason not in (_STATUS_PENDING, _STATUS_NOT_APPLIED, "retired"):
            raise ValueError(f"unknown reason {reason!r}")
        self.reason = reason
        super().__init__(f"dependency unavailable ({reason})")


class JobFailed(Exception):
    """The upstream ``run`` callback failed the job; the message explains."""


class ProtocolError(Exception):
    """The peer produced a frame this implementation cannot accept."""


# --------------------------------------------------------------------------
# Validation and wire encoding
# --------------------------------------------------------------------------


def _check_ident(value, name):
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a str")
    if not 1 <= len(value) <= _MAX_IDENT \
            or not value.isascii() or not value.isprintable():
        raise ValueError(
            f"{name} must be 1-{_MAX_IDENT} printable ASCII characters")
    return value


def _check_generation(value, name="generation"):
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _check_job_bytes(value, name):
    if not isinstance(value, (bytes, bytearray, memoryview)):
        raise TypeError(f"{name} must be bytes")
    value = bytes(value)
    if len(value) > _MAX_JOB_BYTES:
        raise ValueError(f"{name} exceeds {_MAX_JOB_BYTES} bytes")
    return value


def _encode(message):
    return json.dumps(message, separators=(",", ":"), sort_keys=True).encode("utf-8")


def _b64(data):
    return base64.b64encode(data).decode("ascii")


def _unb64(text, name):
    if not isinstance(text, str):
        raise ProtocolError(f"{name} must be a base64 string")
    try:
        return base64.b64decode(text.encode("ascii"), validate=True)
    except (binascii.Error, UnicodeEncodeError) as exc:
        raise ProtocolError(f"{name} is not valid base64: {exc}")


def _request_ident(msg, name):
    value = msg.get(name)
    if not isinstance(value, str) or not 1 <= len(value) <= _MAX_IDENT \
            or not value.isascii() or not value.isprintable():
        raise ProtocolError(f"request field {name!r} is not a valid identifier")
    return value


def _decode_request(body):
    if not isinstance(body, (bytes, bytearray, memoryview)):
        raise ProtocolError("request body must be bytes")
    try:
        msg = json.loads(bytes(body).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"request is not valid JSON: {exc}")
    if not isinstance(msg, dict) or msg.get("v") != _PROTOCOL_VERSION:
        raise ProtocolError("unsupported request envelope")
    if not isinstance(msg.get("op"), str):
        raise ProtocolError("request is missing 'op'")
    return msg


def _decode_response(body):
    try:
        msg = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"response is not valid JSON: {exc}")
    if not isinstance(msg, dict) or msg.get("v") != _PROTOCOL_VERSION \
            or not isinstance(msg.get("status"), str):
        raise ProtocolError("unsupported response envelope")
    return msg


# --------------------------------------------------------------------------
# Gateway
# --------------------------------------------------------------------------


class Gateway:
    """Restarting-safe managed-execution gateway over a ``PipelineClient``.

    Arguments:
        path: local state file persisting every management intent. The
            directory must exist; writes are atomic (temp file + replace).
            Reopening the same path after a restart re-associates queries
            and executions with the original commands.
        client: a caller-owned ``PipelineClient`` (its lifecycle, including
            ``aclose``, stays with the caller).

    One gateway instance serves one event loop; one active gateway per
    ``path`` at a time.
    """

    def __init__(self, path, client):
        if not isinstance(path, (str, os.PathLike)):
            raise TypeError("path must be a filesystem path")
        self._path = os.fspath(path)
        if not callable(getattr(client, "call", None)):
            raise TypeError("client must offer call(payload, *, replayable)")
        self._client = client
        self._intents = self._load()
        self._locks = {}

    # ------------------------------------------------------------- public

    async def activate(self, command_id, key):
        """Open a generation of ``key`` for ``command_id``.

        The intent is persisted before the (single) activation write is
        submitted. Concurrent or post-restart calls with the same id and key
        share the original intent; reusing the id with a different key
        raises ``CommandConflict`` without any upstream write. Returns
        ``(status, generation)``; a lost confirmation leaves ``("pending",
        None)`` and the intent is settled later by ``reconcile``.
        """
        _check_ident(command_id, "command_id")
        _check_ident(key, "key")
        intent = self._begin_intent(command_id, key)
        async with self._lock_for(command_id):
            await self._settle(command_id, intent, allow_submit=True)
        return intent["status"], intent["generation"]

    async def reconcile(self, command_id):
        """Settle the original intent against the upstream's record.

        Only the authoritative per-command result determines the terminal
        state; an upstream with no record yet, a transport failure, or the
        absence of any local conclusion keeps ``("pending", None)`` and is
        never reported as ``not_applied``. Raises ``KeyError`` for a command
        id this gateway never registered.
        """
        _check_ident(command_id, "command_id")
        intent = self._intents.get(command_id)
        if intent is None:
            raise KeyError(command_id)
        async with self._lock_for(command_id):
            await self._settle(command_id, intent, allow_submit=False)
        return intent["status"], intent["generation"]

    async def execute(self, command_id, job_id, payload):
        """Run ``job_id`` in the generation ``command_id`` opened.

        Raises ``KeyError`` for an unregistered id and
        ``DependencyUnavailable`` (``reason`` ``"pending"``/``"not_applied"``)
        before any job submission when no activation is in effect. An
        upstream confirmation that the generation is gone surfaces as
        ``DependencyUnavailable("retired")``. A result lost after submission
        keeps the existing ``OutcomeUnknown`` semantics: the job is never
        resent and never moved to a newer generation of the same key. The
        entering ``deadline_scope`` bounds the whole call; an already-due
        deadline raises ``DeadlineExceeded`` before any frame is written.
        """
        _check_ident(command_id, "command_id")
        _check_ident(job_id, "job_id")
        payload = _check_job_bytes(payload, "payload")
        intent = self._intents.get(command_id)
        if intent is None:
            raise KeyError(command_id)
        status = intent["status"]
        if status == _STATUS_PENDING:
            raise DependencyUnavailable(_STATUS_PENDING)
        if status == _STATUS_NOT_APPLIED:
            raise DependencyUnavailable(_STATUS_NOT_APPLIED)
        response = await self._roundtrip({
            "v": _PROTOCOL_VERSION,
            "op": "execute",
            "key": intent["key"],
            "generation": intent["generation"],
            "job_id": job_id,
            "payload": _b64(payload),
        }, replayable=False)
        rstatus = response["status"]
        if rstatus == "ok":
            return _check_job_bytes(_unb64(response.get("result"), "result"),
                                    "result")
        if rstatus == "retired":
            raise DependencyUnavailable("retired")
        if rstatus == "error":
            raise JobFailed(response.get("detail", "upstream job failure"))
        raise ProtocolError(f"unexpected execute status {rstatus!r}")

    # ------------------------------------------------- persistence helpers

    def _load(self):
        try:
            with open(self._path, "r", encoding="utf-8") as handle:
                data = json.load(handle)
        except FileNotFoundError:
            return {}
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"corrupt gateway state at {self._path}: {exc}")
        if not isinstance(data, dict) or data.get("version") != _STATE_VERSION \
                or not isinstance(data.get("intents"), dict):
            raise ValueError(f"corrupt gateway state at {self._path}")
        intents = {}
        for command_id, record in data["intents"].items():
            intents[command_id] = self._validate_intent(command_id, record)
        return intents

    def _validate_intent(self, command_id, record):
        try:
            _check_ident(command_id, "command_id")
            key = record["key"]
            status = record["status"]
            generation = record["generation"]
            submitted = record["submitted"]
            _check_ident(key, "key")
            if status not in (_STATUS_PENDING, _STATUS_APPLIED, _STATUS_NOT_APPLIED):
                raise ValueError("bad status")
            if status == _STATUS_APPLIED:
                _check_generation(generation)
            elif generation is not None:
                raise ValueError("generation set without applied status")
            if not isinstance(submitted, bool):
                raise ValueError("bad submitted flag")
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(
                f"corrupt gateway state at {self._path} for {command_id!r}: {exc}")
        return {"key": key, "status": status,
                "generation": generation, "submitted": submitted}

    def _save(self):
        tmp = self._path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump({"version": _STATE_VERSION, "intents": self._intents},
                      handle, separators=(",", ":"), sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self._path)

    # ---------------------------------------------------- intent lifecycle

    def _begin_intent(self, command_id, key):
        """Register the intent (persisted before any submission), or return
        the existing one after checking the key still matches."""
        intent = self._intents.get(command_id)
        if intent is None:
            intent = {"key": key, "status": _STATUS_PENDING,
                      "generation": None, "submitted": False}
            self._intents[command_id] = intent
            self._save()
        elif intent["key"] != key:
            raise CommandConflict(
                f"command {command_id!r} is bound to key {intent['key']!r}, "
                f"not {key!r}")
        return intent

    def _lock_for(self, command_id):
        lock = self._locks.get(command_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[command_id] = lock
        return lock

    async def _settle(self, command_id, intent, *, allow_submit):
        """Drive the intent towards its terminal state (caller holds the
        per-command lock). Terminal states are historical facts and are
        returned from the local record without any upstream traffic."""
        if intent["status"] != _STATUS_PENDING:
            return
        if allow_submit and not intent["submitted"]:
            # The one and only activation write for this intent. Persisting
            # the flag first means a crash anywhere later can never issue a
            # second activation; the query below is the only way forward.
            intent["submitted"] = True
            self._save()
            try:
                response = await self._roundtrip({
                    "v": _PROTOCOL_VERSION,
                    "op": "activate",
                    "command_id": command_id,
                    "key": intent["key"],
                }, replayable=False)
            except PipelineError:
                response = None  # lost confirmation: keep the pending intent
            if response is not None:
                self._record(command_id, intent, response)
        if intent["status"] != _STATUS_PENDING or not intent["submitted"]:
            return
        try:
            response = await self._roundtrip({
                "v": _PROTOCOL_VERSION,
                "op": "query",
                "command_id": command_id,
            }, replayable=True)
        except PipelineError:
            return  # transport failure is not evidence: stay pending
        self._record(command_id, intent, response)

    def _record(self, command_id, intent, response):
        """Apply the upstream's authoritative per-command result."""
        status = response["status"]
        if status == "unknown":
            return  # no record upstream yet: not a terminal conclusion
        if status == _STATUS_APPLIED:
            generation = response.get("generation")
            try:
                _check_generation(generation)
            except ValueError as exc:
                raise ProtocolError(f"bad generation in response: {exc}")
            intent["status"] = _STATUS_APPLIED
            intent["generation"] = generation
        elif status == _STATUS_NOT_APPLIED:
            intent["status"] = _STATUS_NOT_APPLIED
            intent["generation"] = None
        elif status == "error":
            raise ProtocolError(
                f"upstream rejected command {command_id!r}: "
                f"{response.get('detail')}")
        else:
            raise ProtocolError(f"unexpected command status {status!r}")
        self._save()

    async def _roundtrip(self, message, *, replayable):
        body = await self._client.call(_encode(message), replayable=replayable)
        return _decode_response(body)


# --------------------------------------------------------------------------
# Source (upstream)
# --------------------------------------------------------------------------


class _Generation:
    """The one generation of a key that is open or waiting out revocation."""

    __slots__ = ("number", "open", "running", "idle")

    def __init__(self, number):
        self.number = number
        self.open = True
        self.running = 0      # admitted jobs whose run callback has not exited
        self.idle = asyncio.Event()
        self.idle.set()


class Source:
    """Upstream entry point binding generation validity to job admission.

    Arguments:
        run: async ``run(key, generation, job_id, payload) -> bytes``, the
            actual job callback. Once entered it owns its admission until it
            exits; a vanished response path never counts as an exit.
        before_admission: optional async
            ``before_admission(key, generation, job_id)`` stop point, called
            once per job after the upstream has identified it but before it
            holds any execution eligibility. Work still inside the stop
            point is not waited on by ``revoke`` and is rejected if the
            generation closed meanwhile.

    ``handle`` is safe to call concurrently (e.g. from many connections);
    state changes happen in sections that never yield the event loop.
    """

    def __init__(self, run, *, before_admission=None):
        if not callable(run):
            raise TypeError("run must be callable")
        if before_admission is not None and not callable(before_admission):
            raise TypeError("before_admission must be callable")
        self._run = run
        self._before_admission = before_admission
        self._commands = {}   # command_id -> stable historical record
        self._current = {}    # key -> _Generation (open or revoke-waiting)
        self._issued = {}     # key -> last generation number issued

    # ------------------------------------------------------------- public

    async def handle(self, body):
        """Process one request body and return the response body."""
        try:
            msg = _decode_request(body)
            op = msg["op"]
            if op == "activate":
                return _encode(self._activate(msg))
            if op == "query":
                return _encode(self._query(msg))
            if op == "execute":
                return _encode(await self._execute(msg))
            raise ProtocolError(f"unknown op {op!r}")
        except Exception as exc:
            # Ordinary failures become error responses; cancellation of the
            # caller (a BaseException) propagates without touching state.
            return _encode({"v": _PROTOCOL_VERSION, "status": "error",
                            "detail": f"{type(exc).__name__}: {exc}"})

    async def revoke(self, key, generation):
        """Retire ``generation`` of ``key`` and wait out its admitted jobs.

        The generation stops accepting unadmitted work immediately
        (``is_open`` returns ``False`` from the first synchronous step);
        jobs admitted before revocation run to completion, and this returns
        only once they have truly exited -- even if the gateway disconnected
        or stopped waiting. Generations other than the named one (older or
        newer) are unaffected.
        """
        _check_ident(key, "key")
        _check_generation(generation)
        current = self._current.get(key)
        if current is None or current.number != generation:
            return
        current.open = False
        await current.idle.wait()
        if self._current.get(key) is current:
            # Fully exited: the key may open a fresh generation now.
            del self._current[key]

    def is_open(self, key, generation):
        """Whether ``generation`` of ``key`` is the open current one."""
        current = self._current.get(key)
        return current is not None and current.number == generation \
            and current.open

    # ----------------------------------------------------------- management

    def _activate(self, msg):
        command_id = _request_ident(msg, "command_id")
        key = _request_ident(msg, "key")
        record = self._commands.get(command_id)
        if record is not None:
            if record["key"] != key:
                raise ProtocolError(
                    f"command {command_id!r} was recorded for key "
                    f"{record['key']!r}, not {key!r}")
            return self._command_response(record)
        if self._current.get(key) is not None:
            # A generation is open or still waiting out its revocation.
            record = {"key": key, "status": _STATUS_NOT_APPLIED,
                      "generation": None}
        else:
            number = self._issued.get(key, 0) + 1
            self._issued[key] = number
            self._current[key] = _Generation(number)
            record = {"key": key, "status": _STATUS_APPLIED,
                      "generation": number}
        self._commands[command_id] = record
        return self._command_response(record)

    def _query(self, msg):
        command_id = _request_ident(msg, "command_id")
        record = self._commands.get(command_id)
        if record is None:
            return {"v": _PROTOCOL_VERSION, "status": "unknown"}
        return self._command_response(record)

    @staticmethod
    def _command_response(record):
        response = {"v": _PROTOCOL_VERSION, "status": record["status"]}
        if record["generation"] is not None:
            response["generation"] = record["generation"]
        return response

    # ----------------------------------------------------------------- jobs

    async def _execute(self, msg):
        key = _request_ident(msg, "key")
        job_id = _request_ident(msg, "job_id")
        generation = msg.get("generation")
        if isinstance(generation, bool) or not isinstance(generation, int) \
                or generation < 1:
            raise ProtocolError("request field 'generation' is invalid")
        payload = _check_job_bytes(_unb64(msg.get("payload"), "payload"),
                                   "payload")
        if self._before_admission is not None:
            # Identified, but holding no execution eligibility yet; revoke
            # does not wait for jobs parked here.
            await self._before_admission(key, generation, job_id)
        current = self._current.get(key)
        if current is None or current.number != generation or not current.open:
            return {"v": _PROTOCOL_VERSION, "status": "retired"}
        # Admission: a check-and-register section that never yields the loop,
        # so it linearizes with revoke() flipping ``open`` above.
        current.running += 1
        current.idle.clear()
        settled = asyncio.get_running_loop().create_future()
        asyncio.ensure_future(
            self._run_admitted(current, key, generation, job_id, payload,
                               settled))
        # Awaiting the future (not the task) means a cancelled response path
        # abandons only this wait; the run callback keeps its admission
        # until it truly exits.
        status, value = await settled
        if status == "ok":
            return {"v": _PROTOCOL_VERSION, "status": "ok",
                    "result": _b64(value)}
        return {"v": _PROTOCOL_VERSION, "status": "error", "detail": value}

    async def _run_admitted(self, current, key, generation, job_id, payload,
                            settled):
        try:
            try:
                result = await self._run(key, generation, job_id, payload)
                result = _check_job_bytes(result, "run result")
            except asyncio.CancelledError:
                if not settled.done():
                    settled.set_result(("error", "job cancelled upstream"))
                raise
            except BaseException as exc:  # noqa: BLE001 - reported to caller
                outcome = ("error", f"{type(exc).__name__}: {exc}")
            else:
                outcome = ("ok", result)
            if not settled.done():
                settled.set_result(outcome)
        finally:
            # The admission is released only when the run callback itself
            # has exited, never when the response path went away.
            current.running -= 1
            if current.running == 0:
                current.idle.set()
