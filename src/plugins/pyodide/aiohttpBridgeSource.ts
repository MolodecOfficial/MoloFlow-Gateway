// src/plugins/pyodide/aiohttpBridgeSource.ts
// Полноценный низкоуровневый aiohttp-транспорт для Pyodide (aiogram 3 + discord.py 2)
export const AIOHTTP_WASM_TRANSPORT_PY = String.raw`# aiohttp WASM transport bridge
import asyncio
import base64
import inspect
import json
import logging as _aio_logging
import re as _aio_re
import sys
from enum import IntEnum
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

__version__ = "3.11.11"
USER_AGENT = "User-Agent"
SERVER_SOFTWARE = f"Python/{sys.version_info.major}.{sys.version_info.minor} aiohttp/{__version__}"


class HttpVersion:
    def __init__(self, major=1, minor=1):
        self.major = major
        self.minor = minor


HttpVersion10 = HttpVersion(1, 0)
HttpVersion11 = HttpVersion(1, 1)


class WSMsgType(IntEnum):
    CONTINUATION = 0x0
    TEXT = 0x1
    BINARY = 0x2
    PING = 0x9
    PONG = 0xA
    CLOSE = 0x8
    CLOSING = 0x100
    CLOSED = 0x101
    ERROR = 0x102


class WSCloseCode(IntEnum):
    OK = 1000
    GOING_AWAY = 1001
    PROTOCOL_ERROR = 1002
    UNSUPPORTED_DATA = 1003
    ABNORMAL_CLOSURE = 1006
    INVALID_TEXT = 1007
    POLICY_VIOLATION = 1008
    MESSAGE_TOO_BIG = 1009
    MANDATORY_EXTENSION = 1010
    INTERNAL_ERROR = 1011
    SERVICE_RESTART = 1012
    TRY_AGAIN_LATER = 1013
    BAD_GATEWAY = 1014


class WSMessage:
    def __init__(self, type, data, extra=None):
        self.type = type
        self.data = data
        self.extra = extra

    def json(self, *, loads=json.loads):
        return loads(self.data)


class ClientError(Exception):
    pass


class ClientConnectionError(ClientError):
    pass


class ClientOSError(ClientConnectionError, OSError):
    pass


class ClientConnectorError(ClientOSError):
    def __init__(self, connection_key=None, os_error=None):
        self.connection_key = connection_key
        self.os_error = os_error
        super().__init__(str(os_error or connection_key or "Connection error"))


class ClientConnectorCertificateError(ClientConnectorError):
    pass


class ClientConnectorSSLError(ClientConnectorError):
    pass


class ClientProxyConnectionError(ClientConnectorError):
    pass


class ClientPayloadError(ClientError):
    pass


class ServerConnectionError(ClientConnectionError):
    pass


class ServerDisconnectedError(ServerConnectionError):
    def __init__(self, message="Server disconnected"):
        self.message = message
        super().__init__(str(message))


class ServerTimeoutError(ServerConnectionError, asyncio.TimeoutError):
    pass


class ConnectionTimeoutError(ServerTimeoutError):
    pass


class SocketTimeoutError(ServerTimeoutError):
    pass


class ServerFingerprintMismatch(ServerConnectionError):
    pass


class InvalidURL(ClientError, ValueError):
    pass


class InvalidUrlClientError(InvalidURL):
    pass


class NonHttpUrlClientError(ClientError):
    pass


class RedirectClientError(ClientError):
    pass


class TooManyRedirects(RedirectClientError):
    pass


class RequestInfo:
    __slots__ = ("url", "method", "headers", "real_url")
    _fields = ("url", "method", "headers", "real_url")

    def __init__(self, url="", method="GET", headers=None, real_url=None):
        self.url = url
        self.method = method
        self.headers = headers if headers is not None else {}
        self.real_url = real_url if real_url is not None else url

    def _replace(self, **kwargs):
        return RequestInfo(
            url=kwargs.get("url", self.url),
            method=kwargs.get("method", self.method),
            headers=kwargs.get("headers", self.headers),
            real_url=kwargs.get("real_url", self.real_url),
        )

    def __repr__(self):
        return f"RequestInfo(url={self.url!r}, method={self.method!r})"


class Fingerprint:
    def __init__(self, fingerprint):
        self._fingerprint = fingerprint


class TraceConfig:
    def __init__(self, *args, **kwargs):
        pass


StrOrURL = str
LooseHeaders = dict
LooseCookies = dict


class ClientResponseError(ClientError):
    def __init__(self, request_info=None, history=(), *, code=None, status=None, message="", headers=None):
        self.request_info = request_info or RequestInfo()
        self.history = history
        self.status = status if status is not None else (code or 0)
        self.code = self.status
        self.message = message
        self.headers = headers
        super().__init__(f"{self.status}, message={message!r}")


class ClientHttpProxyError(ClientResponseError):
    pass


class ContentTypeError(ClientResponseError):
    pass


class WSServerHandshakeError(ClientResponseError):
    pass


class BasicAuth:
    def __init__(self, login, password="", encoding="latin1"):
        self.login = str(login)
        self.password = str(password)
        self.encoding = encoding

    def encode(self):
        creds = f"{self.login}:{self.password}".encode(self.encoding)
        return "Basic " + base64.b64encode(creds).decode("ascii")


class ClientTimeout:
    def __init__(self, total=300, connect=None, sock_connect=None, sock_read=None, ceil_threshold=5):
        self.total = total
        self.connect = connect
        self.sock_connect = sock_connect
        self.sock_read = sock_read
        self.ceil_threshold = ceil_threshold


class ClientWSTimeout:
    def __init__(self, ws_receive=None, ws_close=10.0):
        self.ws_receive = ws_receive
        self.ws_close = ws_close


class BaseConnector:
    def __init__(self, *args, **kwargs):
        self._closed = False

    @property
    def closed(self):
        return self._closed

    async def close(self):
        self._closed = True


class TCPConnector(BaseConnector):
    pass


class UnixConnector(BaseConnector):
    pass


class NamedPipeConnector(BaseConnector):
    pass


class AbstractCookieJar:
    pass


class CookieJar(AbstractCookieJar):
    def __init__(self, *args, **kwargs):
        pass


class DummyCookieJar(AbstractCookieJar):
    def __init__(self, *args, **kwargs):
        pass


class AbstractResolver:
    pass


class DefaultResolver(AbstractResolver):
    def __init__(self, *args, **kwargs):
        pass


class AsyncResolver(DefaultResolver):
    pass


class ThreadedResolver(DefaultResolver):
    pass


class Payload:
    def __init__(self, value, content_type=None, filename=None, encoding="utf-8", **kwargs):
        self._value = value
        self.content_type = content_type
        self.filename = filename
        self.encoding = encoding


class BytesPayload(Payload):
    pass


class BytesIOPayload(Payload):
    pass


class StringPayload(Payload):
    pass


class JsonPayload(Payload):
    pass


class AsyncIterablePayload(Payload):
    pass


class FormData:
    def __init__(self, fields=(), quote_fields=True, charset=None, default_to_multipart=False):
        self._fields = []
        self._quote_fields = quote_fields
        self._charset = charset or "utf-8"
        self._is_multipart = default_to_multipart
        if fields:
            self.add_fields(fields)

    @property
    def is_multipart(self):
        return self._is_multipart

    def add_field(self, name, value, *, content_type=None, filename=None, content_transfer_encoding=None):
        is_binary = (
            filename is not None
            or isinstance(value, (bytes, bytearray))
            or hasattr(value, "__aiter__")
            or hasattr(value, "read")
        )
        if is_binary:
            self._is_multipart = True

        self._fields.append({
            "name": str(name),
            "value": value,
            "filename": filename,
            "content_type": content_type,
        })

    def add_fields(self, *fields):
        for field in fields:
            if isinstance(field, dict):
                for key, val in field.items():
                    self.add_field(key, val)
            elif isinstance(field, (list, tuple)):
                if len(field) == 2 and not isinstance(field[0], (list, tuple, dict)):
                    self.add_field(field[0], field[1])
                else:
                    for item in field:
                        if isinstance(item, (list, tuple)) and len(item) >= 2:
                            self.add_field(item[0], item[1])


class _CaseInsensitiveDict(dict):
    def __init__(self, data=None):
        super().__init__()
        self._lower = {}
        if data:
            for key, val in dict(data).items():
                self[key] = val

    def __setitem__(self, key, val):
        super().__setitem__(key, val)
        self._lower[str(key).lower()] = val

    def __delitem__(self, key):
        lower_key = str(key).lower()
        self._lower.pop(lower_key, None)
        for existing in list(self.keys()):
            if str(existing).lower() == lower_key:
                super().__delitem__(existing)
                return
        raise KeyError(key)

    def __getitem__(self, key):
        lower_key = str(key).lower()
        if lower_key in self._lower:
            return self._lower[lower_key]
        raise KeyError(key)

    def get(self, key, default=None):
        return self._lower.get(str(key).lower(), default)

    def getall(self, key, default=None):
        lower_key = str(key).lower()
        if lower_key in self._lower:
            return [self._lower[lower_key]]
        if default is not None:
            return default
        raise KeyError(key)

    def copy(self):
        return _CaseInsensitiveDict(self)

    def __contains__(self, key):
        return str(key).lower() in self._lower


class _StreamReader:
    def __init__(self, data: bytes):
        self._data = data
        self._pos = 0

    async def read(self, n=-1):
        if n is None or n < 0:
            chunk = self._data[self._pos:]
            self._pos = len(self._data)
            return chunk
        chunk = self._data[self._pos:self._pos + n]
        self._pos += len(chunk)
        return chunk

    async def iter_chunked(self, n=1024):
        step = max(1, int(n))
        for offset in range(0, len(self._data), step):
            yield self._data[offset:offset + step]

    async def iter_any(self):
        if self._data:
            yield self._data

    async def iter_chunks(self):
        if self._data:
            yield (self._data, True)

    async def readline(self):
        idx = self._data.find(b"\n", self._pos)
        if idx == -1:
            return await self.read(-1)
        line = self._data[self._pos:idx + 1]
        self._pos = idx + 1
        return line


def _to_url_obj(raw_url: str):
    try:
        from yarl import URL
        return URL(raw_url)
    except Exception:
        return raw_url


def _resolve_active_context():
    """Возвращает (bot_key, run_id) текущей задачи и кидает CancelledError, если задача устарела."""
    curr_bot_key = ""
    curr_run_id = ""
    main_mod = sys.modules.get("__main__")
    if main_mod is not None:
        ctx_var = getattr(main_mod, "_CURRENT_BOT_KEY", None)
        run_var = getattr(main_mod, "_CURRENT_RUN_ID", None)
        active_runs = getattr(main_mod, "_ACTIVE_RUN_IDS", None)
        if ctx_var is not None:
            try:
                curr_bot_key = str(ctx_var.get("") or "")
            except Exception:
                curr_bot_key = ""
        if run_var is not None:
            try:
                curr_run_id = str(run_var.get("") or "")
            except Exception:
                curr_run_id = ""
        if curr_bot_key and curr_run_id and isinstance(active_runs, dict):
            if active_runs.get(curr_bot_key) != curr_run_id:
                raise asyncio.CancelledError("Stale bot instance")
    return curr_bot_key, curr_run_id


class ClientResponse:
    def __init__(self, method, url, status, reason, headers, body_bytes):
        self.method = method
        self.url = _to_url_obj(str(url))
        self.real_url = self.url
        self.status = int(status)
        self.reason = reason or ""
        self.version = HttpVersion11
        self.headers = _CaseInsensitiveDict(headers or {})
        self.raw_headers = tuple(
            (key.encode("latin1"), str(val).encode("latin1"))
            for key, val in self.headers.items()
        )
        self._body = body_bytes
        self.content = _StreamReader(body_bytes)
        content_type_header = self.headers.get("content-type", "") or ""
        self.content_type = content_type_header.split(";")[0].strip().lower()
        self.cookies = {}
        self.history = ()
        self.request_info = RequestInfo(url=self.url, method=method, headers=self.headers, real_url=self.url)
        self._closed = False

    @property
    def ok(self):
        return self.status < 400

    @property
    def charset(self):
        return "utf-8"

    async def read(self):
        return self._body

    async def text(self, encoding=None, errors="strict"):
        return self._body.decode(encoding or "utf-8", errors=errors)

    async def json(self, *, encoding=None, loads=json.loads, content_type="application/json"):
        raw_text = await self.text(encoding=encoding)
        if not raw_text.strip():
            return None
        return loads(raw_text)

    def raise_for_status(self):
        if self.status >= 400:
            raise ClientResponseError(
                self.request_info,
                self.history,
                status=self.status,
                message=self.reason,
                headers=self.headers,
            )

    def release(self):
        self._closed = True

    def close(self):
        self._closed = True

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.release()


class ClientWebSocketResponse:
    def __init__(self, ws_id=None, *args, **kwargs):
        self._ws_id = ws_id
        self._closed = False
        self._close_code = None
        self._exception = None
        self._protocol = None

    @property
    def closed(self):
        return self._closed

    @property
    def close_code(self):
        return self._close_code

    @property
    def protocol(self):
        return self._protocol

    def exception(self):
        return self._exception

    async def send_str(self, data, compress=None):
        _resolve_active_context()
        send_fn = getattr(sys.modules["__main__"], "gateway_ws_send")
        await send_fn(self._ws_id, "text", str(data))

    async def send_bytes(self, data, compress=None):
        _resolve_active_context()
        send_fn = getattr(sys.modules["__main__"], "gateway_ws_send")
        encoded = base64.b64encode(bytes(data)).decode("ascii")
        await send_fn(self._ws_id, "binary", encoded)

    async def send_json(self, data, compress=None, *, dumps=json.dumps):
        await self.send_str(dumps(data), compress=compress)

    async def ping(self, message=b""):
        pass

    async def pong(self, message=b""):
        pass

    async def receive(self, timeout=None):
        _resolve_active_context()
        recv_fn = getattr(sys.modules["__main__"], "gateway_ws_recv")
        timeout_ms = 0
        if timeout is not None:
            try:
                t_val = float(timeout)
                if t_val > 0:
                    timeout_ms = int(t_val * 1000)
            except Exception:
                timeout_ms = 0

        raw = await recv_fn(self._ws_id, timeout_ms)
        _resolve_active_context()
        event = json.loads(str(raw) or "{}")
        event_type = event.get("type")

        if event_type == "timeout":
            raise asyncio.TimeoutError()
        if event_type == "text":
            return WSMessage(WSMsgType.TEXT, event.get("data", ""))
        if event_type == "binary":
            return WSMessage(WSMsgType.BINARY, base64.b64decode(event.get("data", "")))

        self._closed = True
        if event_type == "close":
            self._close_code = event.get("closeCode", 1000)
            return WSMessage(WSMsgType.CLOSE, self._close_code, event.get("reason", ""))
        err = ClientError(event.get("error", "WebSocket error"))
        self._exception = err
        return WSMessage(WSMsgType.ERROR, err)

    async def receive_str(self, *, timeout=None):
        msg = await self.receive(timeout=timeout)
        return msg.data

    async def receive_bytes(self, *, timeout=None):
        msg = await self.receive(timeout=timeout)
        return msg.data

    async def receive_json(self, *, loads=json.loads, timeout=None):
        return loads(await self.receive_str(timeout=timeout))

    async def close(self, *, code=1000, message=b""):
        if self._closed:
            return True
        self._closed = True
        self._close_code = code
        close_fn = getattr(sys.modules.get("__main__"), "gateway_ws_close", None)
        if close_fn and self._ws_id:
            await close_fn(self._ws_id, int(code))
        return True

    def __aiter__(self):
        return self

    async def __anext__(self):
        msg = await self.receive()
        if msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED):
            raise StopAsyncIteration
        return msg

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()


class _RequestContext:
    def __init__(self, coro):
        self._coro = coro
        self._obj = None

    def __await__(self):
        return self._coro.__await__()

    async def __aenter__(self):
        self._obj = await self._coro
        return self._obj

    async def __aexit__(self, exc_type, exc, tb):
        if self._obj is None:
            return
        close_fn = getattr(self._obj, "close", None)
        if inspect.iscoroutinefunction(close_fn):
            await close_fn()
        elif hasattr(self._obj, "release"):
            self._obj.release()


_RequestContextManager = _RequestContext


def _append_params(url: str, params):
    if not params:
        return url
    parts = urlsplit(url)
    existing = parse_qsl(parts.query, keep_blank_values=True)
    pairs = params.items() if isinstance(params, dict) else params
    extra = []
    for key, val in pairs:
        if val is None:
            continue
        if isinstance(val, bool):
            extra.append((str(key), "true" if val else "false"))
        else:
            extra.append((str(key), str(val)))
    query = urlencode(existing + extra)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))


async def _serialize_form(form: FormData):
    parts = []
    for field in form._fields:
        val = field["value"]
        filename = field["filename"]
        content_type = field["content_type"]

        if hasattr(val, "__aiter__"):
            chunks = []
            async for chunk in val:
                if isinstance(chunk, (bytes, bytearray)):
                    chunks.append(chunk)
                else:
                    chunks.append(str(chunk).encode("utf-8"))
            raw = b"".join(chunks)
            parts.append({
                "name": field["name"],
                "isFile": True,
                "filename": filename or field["name"],
                "contentType": content_type or "application/octet-stream",
                "base64": base64.b64encode(raw).decode("ascii"),
            })
        elif hasattr(val, "read"):
            raw = val.read()
            if inspect.isawaitable(raw):
                raw = await raw
            if isinstance(raw, str):
                raw = raw.encode("utf-8")
            parts.append({
                "name": field["name"],
                "isFile": True,
                "filename": filename or getattr(val, "name", None) or field["name"],
                "contentType": content_type or "application/octet-stream",
                "base64": base64.b64encode(raw).decode("ascii"),
            })
        elif isinstance(val, (bytes, bytearray)) or filename is not None:
            raw = bytes(val) if isinstance(val, (bytes, bytearray)) else str(val).encode("utf-8")
            parts.append({
                "name": field["name"],
                "isFile": True,
                "filename": filename or field["name"],
                "contentType": content_type or "application/octet-stream",
                "base64": base64.b64encode(raw).decode("ascii"),
            })
        else:
            parts.append({
                "name": field["name"],
                "isFile": False,
                "value": str(val),
                "contentType": content_type,
            })

    return parts


class ClientSession:
    def __init__(
        self,
        base_url=None,
        *,
        connector=None,
        headers=None,
        timeout=None,
        json_serialize=json.dumps,
        cookies=None,
        auth=None,
        raise_for_status=False,
        trust_env=False,
        ws_response_class=ClientWebSocketResponse,
        **kwargs,
    ):
        self._base_url = str(base_url) if base_url else None
        self.connector = connector or TCPConnector()
        self._default_headers = _CaseInsensitiveDict(headers or {})
        if isinstance(timeout, ClientTimeout):
            self._timeout = timeout
        else:
            self._timeout = ClientTimeout(total=timeout if timeout is not None else 60)
        self._json_serialize = json_serialize
        self._default_auth = auth
        self._raise_for_status = raise_for_status
        self._ws_response_class = ws_response_class or ClientWebSocketResponse
        self._closed = False

    @property
    def closed(self):
        return self._closed

    @property
    def headers(self):
        return self._default_headers

    async def close(self):
        self._closed = True
        if self.connector:
            await self.connector.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()

    def _timeout_ms(self, timeout):
        if timeout is None:
            value = self._timeout.total or self._timeout.sock_read or self._timeout.connect
        elif isinstance(timeout, ClientTimeout):
            value = timeout.total or timeout.sock_read or timeout.connect
        else:
            value = timeout

        try:
            seconds = float(value) if value is not None else 60.0
        except Exception:
            seconds = 60.0
        return int(max(5.0, min(seconds, 120.0)) * 1000)

    async def _do_request(
        self,
        method,
        url,
        *,
        params=None,
        data=None,
        json=None,
        headers=None,
        auth=None,
        allow_redirects=True,
        timeout=None,
        raise_for_status=None,
        **kwargs,
    ):
        curr_bot_key, curr_run_id = _resolve_active_context()

        base_joined = urljoin(self._base_url, str(url)) if self._base_url else str(url)
        full_url = _append_params(base_joined, params)

        merged_headers = {str(k): str(v) for k, v in self._default_headers.items()}
        if headers:
            for key, val in dict(headers).items():
                if val is not None:
                    merged_headers[str(key)] = str(val)

        effective_auth = auth or self._default_auth
        lower_keys = {k.lower() for k in merged_headers}
        if isinstance(effective_auth, BasicAuth) and "authorization" not in lower_keys:
            merged_headers["Authorization"] = effective_auth.encode()

        payload = {
            "botKey": curr_bot_key,
            "runId": curr_run_id,
            "method": str(method).upper(),
            "url": full_url,
            "headers": merged_headers,
            "allowRedirects": bool(allow_redirects),
            "timeoutMs": self._timeout_ms(timeout),
        }

        if json is not None:
            payload["bodyText"] = self._json_serialize(json)
            if "content-type" not in lower_keys:
                merged_headers["Content-Type"] = "application/json"
        elif isinstance(data, FormData):
            if not data._fields:
                pass
            elif not data.is_multipart:
                payload["bodyText"] = urlencode(
                    [(f["name"], str(f["value"])) for f in data._fields if f["value"] is not None]
                )
                if "content-type" not in lower_keys:
                    merged_headers["Content-Type"] = "application/x-www-form-urlencoded"
            else:
                payload["multipartFields"] = await _serialize_form(data)
        elif isinstance(data, dict):
            payload["bodyText"] = urlencode(
                [(str(k), str(v)) for k, v in data.items() if v is not None]
            )
            if "content-type" not in lower_keys:
                merged_headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif isinstance(data, (list, tuple)):
            payload["bodyText"] = urlencode(
                [(str(k), str(v)) for k, v in data if v is not None]
            )
            if "content-type" not in lower_keys:
                merged_headers["Content-Type"] = "application/x-www-form-urlencoded"
        elif isinstance(data, (bytes, bytearray)):
            payload["bodyBase64"] = base64.b64encode(bytes(data)).decode("ascii")
        elif isinstance(data, str):
            payload["bodyText"] = data
        elif hasattr(data, "read"):
            raw = data.read()
            if inspect.isawaitable(raw):
                raw = await raw
            if isinstance(raw, str):
                payload["bodyText"] = raw
            else:
                payload["bodyBase64"] = base64.b64encode(bytes(raw)).decode("ascii")

        http_fn = getattr(sys.modules["__main__"], "gateway_http_request")
        raw_res = await http_fn(json_dumps_safe(payload))
        res_data = json_loads_safe(str(raw_res) or "{}")

        _resolve_active_context()

        if not res_data.get("ok"):
            if res_data.get("stale"):
                raise asyncio.CancelledError("Bot instance stopped")
            if res_data.get("timeout"):
                raise ServerTimeoutError(res_data.get("error") or "Timeout")
            raise ClientConnectorError(full_url, OSError(res_data.get("error") or "Network error"))

        body_bytes = base64.b64decode(res_data.get("bodyBase64") or "")
        status_code = int(res_data.get("status", 200))
        if status_code >= 400 or (len(body_bytes) == 0 and status_code not in (204, 304)):
            safe_url = _aio_re.sub(r"/bot[^/]+/", "/bot***/", str(res_data.get("url") or full_url))
            _aio_logging.getLogger("aiohttp.bridge").warning(
                "HTTP %s %s -> status=%s bytes=%s",
                str(method).upper(),
                safe_url,
                status_code,
                len(body_bytes),
            )

        resp = ClientResponse(
            method=str(method).upper(),
            url=res_data.get("url") or full_url,
            status=status_code,
            reason=res_data.get("statusText", ""),
            headers=res_data.get("headers") or {},
            body_bytes=body_bytes,
        )

        should_raise = self._raise_for_status if raise_for_status is None else raise_for_status
        if should_raise:
            resp.raise_for_status()
        return resp

    def request(self, method, url, **kwargs):
        return _RequestContext(self._do_request(method, url, **kwargs))

    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)

    def post(self, url, **kwargs):
        return self.request("POST", url, **kwargs)

    def put(self, url, **kwargs):
        return self.request("PUT", url, **kwargs)

    def patch(self, url, **kwargs):
        return self.request("PATCH", url, **kwargs)

    def delete(self, url, **kwargs):
        return self.request("DELETE", url, **kwargs)

    def head(self, url, **kwargs):
        return self.request("HEAD", url, **kwargs)

    def options(self, url, **kwargs):
        return self.request("OPTIONS", url, **kwargs)

    async def _do_ws(self, url, *, headers=None, protocols=(), params=None, **kwargs):
        curr_bot_key, curr_run_id = _resolve_active_context()

        base_joined = urljoin(self._base_url, str(url)) if self._base_url else str(url)
        full_url = _append_params(base_joined, params)
        ws_fn = getattr(sys.modules["__main__"], "gateway_ws_connect")

        merged_headers = {str(k): str(v) for k, v in self._default_headers.items()}
        if headers:
            for key, val in dict(headers).items():
                if val is not None:
                    merged_headers[str(key)] = str(val)

        cfg = {
            "botKey": curr_bot_key,
            "runId": curr_run_id,
            "url": full_url,
            "headers": merged_headers,
            "protocols": list(protocols or []),
        }
        raw = await ws_fn(json_dumps_safe(cfg))
        res = json_loads_safe(str(raw) or "{}")

        _resolve_active_context()

        if not res.get("ok"):
            if res.get("stale"):
                raise asyncio.CancelledError("Bot instance stopped")
            raise ClientConnectorError(full_url, OSError(res.get("error") or "WS connect failed"))

        ws_cls = self._ws_response_class or ClientWebSocketResponse
        ws = ws_cls.__new__(ws_cls)
        ClientWebSocketResponse.__init__(ws, res["wsId"])
        return ws

    def ws_connect(self, url, **kwargs):
        return _RequestContext(self._do_ws(url, **kwargs))


def request(method, url, **kwargs):
    async def _one_shot():
        async with ClientSession() as session:
            return await session._do_request(method, url, **kwargs)

    return _RequestContext(_one_shot())


json_dumps_safe = json.dumps
json_loads_safe = json.loads
`