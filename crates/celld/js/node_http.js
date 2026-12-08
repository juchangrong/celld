// Modified by ryuzcorp (ryuzcorp/celld): new file. Apache-2.0.
// node:http server side for celld, and cloudflare:node.
//
// Follows workerd's `src/node/internal/internal_http_server.ts` and
// `internal_http_incoming.ts`/`internal_http_outgoing.ts` (Apache-2.0),
// which serve Node's `http.createServer` without sockets: `listen()` binds a
// port in a per-isolate port table, and `cloudflare:node`'s
// `httpServerHandler` / `handleAsNodeRequest` hand a Fetch `Request` to the
// server on that port as an `IncomingMessage`/`ServerResponse` pair, and the
// pair's writes back as the `Response`. Nothing listens on the network.
//
// A server that never listens works too: `createServer()` returns a real
// `Server` whose `'request'` listeners code can drive through
// `handleAsNodeRequest` once it listens. The HTTP client (`request`, `get`)
// and WebSocket upgrades (`'upgrade'`) are not implemented.
//
// Injected lazily, so an isolate that never imports node:http pays nothing.
(() => {
  "use strict";

  const EventEmitter = process.getBuiltinModule("node:events");
  const { Readable, Writable } = process.getBuiltinModule("node:stream");
  const { Buffer } = process.getBuiltinModule("node:buffer");

  const nodeError = (Type, code, message) => {
    const error = new Type(message);
    error.code = code;
    return error;
  };
  const notImplemented = (name) =>
    nodeError(Error, "ERR_METHOD_NOT_IMPLEMENTED",
      `The ${name} method is not implemented`);
  const unsupported = (name) => function () {
    throw new Error("node:http." + name + " is not implemented in celld");
  };

  const STATUS_CODES = {
    100: "Continue", 101: "Switching Protocols", 102: "Processing",
    103: "Early Hints", 200: "OK", 201: "Created", 202: "Accepted",
    203: "Non-Authoritative Information", 204: "No Content",
    205: "Reset Content", 206: "Partial Content", 207: "Multi-Status",
    208: "Already Reported", 226: "IM Used", 300: "Multiple Choices",
    301: "Moved Permanently", 302: "Found", 303: "See Other",
    304: "Not Modified", 305: "Use Proxy", 307: "Temporary Redirect",
    308: "Permanent Redirect", 400: "Bad Request", 401: "Unauthorized",
    402: "Payment Required", 403: "Forbidden", 404: "Not Found",
    405: "Method Not Allowed", 406: "Not Acceptable",
    407: "Proxy Authentication Required", 408: "Request Timeout",
    409: "Conflict", 410: "Gone", 411: "Length Required",
    412: "Precondition Failed", 413: "Payload Too Large",
    414: "URI Too Long", 415: "Unsupported Media Type",
    416: "Range Not Satisfiable", 417: "Expectation Failed",
    418: "I'm a Teapot", 421: "Misdirected Request",
    422: "Unprocessable Entity", 423: "Locked", 424: "Failed Dependency",
    425: "Too Early", 426: "Upgrade Required", 428: "Precondition Required",
    429: "Too Many Requests", 431: "Request Header Fields Too Large",
    451: "Unavailable For Legal Reasons", 500: "Internal Server Error",
    501: "Not Implemented", 502: "Bad Gateway", 503: "Service Unavailable",
    504: "Gateway Timeout", 505: "HTTP Version Not Supported",
    506: "Variant Also Negotiates", 507: "Insufficient Storage",
    508: "Loop Detected", 509: "Bandwidth Limit Exceeded",
    510: "Not Extended", 511: "Network Authentication Required",
  };
  const METHODS = [
    "ACL", "BIND", "CHECKOUT", "CONNECT", "COPY", "DELETE", "GET", "HEAD",
    "LINK", "LOCK", "M-SEARCH", "MERGE", "MKACTIVITY", "MKCALENDAR",
    "MKCOL", "MOVE", "NOTIFY", "OPTIONS", "PATCH", "POST", "PROPFIND",
    "PROPPATCH", "PURGE", "PUT", "QUERY", "REBIND", "REPORT", "SEARCH",
    "SOURCE", "SUBSCRIBE", "TRACE", "UNBIND", "UNLINK", "UNLOCK",
    "UNSUBSCRIBE",
  ];

  // RFC 9110 token and field-value rules, as Node checks them.
  const isToken = (name) => {
    if (typeof name !== "string" || name.length === 0) return false;
    for (let i = 0; i < name.length; i++) {
      const c = name.charCodeAt(i);
      const ok = (c >= 0x30 && c <= 0x39) || (c >= 0x41 && c <= 0x5a) ||
        (c >= 0x61 && c <= 0x7a) || "!#$%&'*+-.^_`|~".includes(name[i]);
      if (!ok) return false;
    }
    return true;
  };
  const hasInvalidChar = (value) => {
    for (let i = 0; i < value.length; i++) {
      const c = value.charCodeAt(i);
      if ((c < 0x20 && c !== 0x09) || c === 0x7f || c > 0xff) return true;
    }
    return false;
  };
  function validateHeaderName(name, label = "Header name") {
    if (!isToken(name))
      throw nodeError(TypeError, "ERR_INVALID_HTTP_TOKEN",
        `${label} must be a valid HTTP token ["${name}"]`);
  }
  function validateHeaderValue(name, value) {
    if (value === undefined)
      throw nodeError(TypeError, "ERR_HTTP_INVALID_HEADER_VALUE",
        `Invalid value "${value}" for header "${name}"`);
    const values = Array.isArray(value) ? value : [value];
    for (const one of values) {
      if (hasInvalidChar(String(one)))
        throw nodeError(TypeError, "ERR_INVALID_CHAR",
          `Invalid character in header content ["${name}"]`);
    }
  }

  // ---- the request ----------------------------------------------------------

  // What a handler reads off `req.socket`: the addresses and TLS flag, and
  // inert socket methods. There is no connection behind it.
  class FakeSocket extends EventEmitter {
    constructor({ remoteAddress, encrypted, localPort }) {
      super();
      this.remoteAddress = remoteAddress;
      this.remoteFamily = remoteAddress === undefined
        ? undefined : (remoteAddress.includes(":") ? "IPv6" : "IPv4");
      this.remotePort = undefined;
      this.localAddress = "127.0.0.1";
      this.localPort = localPort;
      this.encrypted = encrypted;
      this.readable = true;
      this.writable = true;
      this.destroyed = false;
    }
    address() {
      return { address: this.localAddress, family: "IPv4", port: this.localPort };
    }
    setTimeout(_ms, callback) {
      if (typeof callback === "function") this.once("timeout", callback);
      return this;
    }
    setNoDelay() { return this; }
    setKeepAlive() { return this; }
    ref() { return this; }
    unref() { return this; }
    pause() { return this; }
    resume() { return this; }
    end() { return this; }
    destroy() {
      this.destroyed = true;
      return this;
    }
  }

  // Header names whose duplicates Node drops (keeping the first), per
  // `matchKnownFields` in Node's _http_incoming.js.
  const SINGLE_VALUED = new Set([
    "age", "authorization", "content-length", "content-type", "etag",
    "expires", "from", "host", "if-modified-since", "if-unmodified-since",
    "last-modified", "location", "max-forwards", "proxy-authorization",
    "referer", "retry-after", "server", "user-agent",
  ]);

  class IncomingMessage extends Readable {
    constructor(socket) {
      super();
      this.socket = socket ?? null;
      this.httpVersionMajor = 1;
      this.httpVersionMinor = 1;
      this.httpVersion = "1.1";
      this.complete = false;
      this.rawHeaders = [];
      this.rawTrailers = [];
      this.trailers = {};
      this.joinDuplicateHeaders = false;
      this.aborted = false;
      this.upgrade = false;
      this.url = "";
      this.method = null;
      this.statusCode = null;
      this.statusMessage = null;
      this._headers = Object.create(null);
      this._reader = null;
    }
    get connection() { return this.socket; }
    get headers() { return this._headers; }
    set headers(value) { this._headers = value; }
    get headersDistinct() {
      const distinct = Object.create(null);
      for (let i = 0; i < this.rawHeaders.length; i += 2) {
        const name = this.rawHeaders[i].toLowerCase();
        (distinct[name] ??= []).push(this.rawHeaders[i + 1]);
      }
      return distinct;
    }
    get trailersDistinct() { return Object.create(null); }
    setTimeout(ms, callback) {
      this.socket?.setTimeout(ms, callback);
      return this;
    }
    _addHeaderLine(field, value) {
      const name = field.toLowerCase();
      const headers = this._headers;
      if (name === "set-cookie") {
        (headers[name] ??= []).push(value);
      } else if (!(name in headers)) {
        headers[name] = value;
      } else if (!SINGLE_VALUED.has(name)) {
        headers[name] += (name === "cookie" ? "; " : ", ") + value;
      }
    }
    _read() {
      const reader = this._reader;
      if (reader === null) {
        this.complete = true;
        this.push(null);
        return;
      }
      reader.read().then(({ done, value }) => {
        if (done) {
          this._reader = null;
          this.complete = true;
          this.push(null);
        } else {
          this.push(Buffer.from(value.buffer, value.byteOffset, value.byteLength));
        }
      }, (error) => this.destroy(error));
    }
    _destroy(error, callback) {
      const reader = this._reader;
      this._reader = null;
      if (reader !== null && !this.complete) reader.cancel(error).catch(() => {});
      callback(error);
    }
  }

  // ---- the response ---------------------------------------------------------

  class OutgoingMessage extends Writable {
    constructor(options) {
      super({ highWaterMark: options?.highWaterMark ?? 16 * 1024 });
      this._headerMap = new Map();
      this._headerStored = false;
      this.sendDate = false;
      this.chunkedEncoding = false;
      this.shouldKeepAlive = false;
      this.useChunkedEncodingByDefault = true;
      this.strictContentLength = false;
      this.socket = null;
    }
    get connection() { return this.socket; }
    get headersSent() { return this._headerStored; }
    get finished() { return this.writableEnded; }
    setHeader(name, value) {
      if (this._headerStored)
        throw nodeError(Error, "ERR_HTTP_HEADERS_SENT",
          "Cannot set headers after they are sent to the client");
      validateHeaderName(name);
      validateHeaderValue(name, value);
      this._headerMap.set(name.toLowerCase(), [name, value]);
      return this;
    }
    setHeaders(headers) {
      for (const [name, value] of headers) this.setHeader(name, value);
      return this;
    }
    appendHeader(name, value) {
      if (this._headerStored)
        throw nodeError(Error, "ERR_HTTP_HEADERS_SENT",
          "Cannot append headers after they are sent to the client");
      validateHeaderName(name);
      validateHeaderValue(name, value);
      const key = name.toLowerCase();
      const existing = this._headerMap.get(key);
      if (existing === undefined) {
        this._headerMap.set(key, [name, value]);
      } else {
        const prior = Array.isArray(existing[1]) ? existing[1] : [existing[1]];
        existing[1] = prior.concat(value);
      }
      return this;
    }
    getHeader(name) {
      if (typeof name !== "string")
        throw nodeError(TypeError, "ERR_INVALID_ARG_TYPE",
          'The "name" argument must be of type string');
      return this._headerMap.get(name.toLowerCase())?.[1];
    }
    getHeaders() {
      const headers = Object.create(null);
      for (const [key, [, value]] of this._headerMap) headers[key] = value;
      return headers;
    }
    getHeaderNames() { return [...this._headerMap.keys()]; }
    getRawHeaderNames() {
      return [...this._headerMap.values()].map(([name]) => name);
    }
    hasHeader(name) { return this._headerMap.has(String(name).toLowerCase()); }
    removeHeader(name) {
      if (this._headerStored)
        throw nodeError(Error, "ERR_HTTP_HEADERS_SENT",
          "Cannot remove headers after they are sent to the client");
      this._headerMap.delete(String(name).toLowerCase());
    }
    addTrailers() {}
    setTimeout(ms, callback) {
      if (typeof callback === "function") this.once("timeout", callback);
      return this;
    }
  }

  class ServerResponse extends OutgoingMessage {
    constructor(req, options) {
      super(options);
      this.req = req;
      this.statusCode = 200;
      this.statusMessage = undefined;
      this.socket = req?.socket ?? null;
      this._hasBody = req?.method !== "HEAD";
      this._oneShot = null;
      this._controller = null;
      this._pendingWrite = null;
      this._respond = null;
      this._fail = null;
      this._responded = false;
      this.response = new Promise((resolve, reject) => {
        this._respond = resolve;
        this._fail = reject;
      });
      // A handler that never awaits the promise must not surface an
      // unhandled rejection when the client leaves first.
      this.response.catch(() => {});
    }
    writeHead(statusCode, reason, headers) {
      if (this._headerStored)
        throw nodeError(Error, "ERR_HTTP_HEADERS_SENT",
          "Cannot write headers after they are sent to the client");
      if (typeof reason !== "string") {
        headers = reason;
        reason = undefined;
      }
      statusCode |= 0;
      if (statusCode < 100 || statusCode > 999)
        throw nodeError(RangeError, "ERR_HTTP_INVALID_STATUS_CODE",
          `Invalid status code: ${statusCode}`);
      this.statusCode = statusCode;
      if (reason !== undefined) this.statusMessage = reason;
      if (this.statusMessage !== undefined && hasInvalidChar(this.statusMessage))
        throw nodeError(TypeError, "ERR_INVALID_CHAR",
          "Invalid character in statusMessage");
      if (Array.isArray(headers)) {
        if (headers.length && Array.isArray(headers[0])) {
          for (const [name, value] of headers) this.appendHeader(name, value);
        } else {
          for (let i = 0; i + 1 < headers.length; i += 2)
            this.appendHeader(headers[i], headers[i + 1]);
        }
      } else if (headers) {
        for (const name of Object.keys(headers))
          if (headers[name] !== undefined) this.setHeader(name, headers[name]);
      }
      if (statusCode === 204 || statusCode === 304 ||
          (statusCode >= 100 && statusCode < 200)) this._hasBody = false;
      this._headerStored = true;
      return this;
    }
    flushHeaders() {
      this._startStreaming();
    }
    writeContinue() { throw notImplemented("writeContinue"); }
    writeProcessing() { throw notImplemented("writeProcessing"); }
    writeEarlyHints() { throw notImplemented("writeEarlyHints"); }
    assignSocket() { throw notImplemented("assignSocket"); }
    detachSocket() { throw notImplemented("detachSocket"); }
    end(chunk, encoding, callback) {
      if (typeof chunk === "function") {
        callback = chunk;
        chunk = undefined;
      } else if (typeof encoding === "function") {
        callback = encoding;
        encoding = undefined;
      }
      // A response ended before any write is answered with its bytes, as
      // Node answers it with a Content-Length.
      if (!this._responded && !this.writableEnded && this.writableLength === 0 &&
          this._controller === null) {
        if (chunk !== undefined && chunk !== null) {
          this._oneShot = typeof chunk === "string"
            ? Buffer.from(chunk, encoding ?? "utf8") : Buffer.from(chunk);
        } else {
          this._oneShot = Buffer.alloc(0);
        }
        return super.end(callback);
      }
      return super.end(chunk, encoding, callback);
    }
    _head() {
      if (!this._headerStored) this.writeHead(this.statusCode);
      const headers = new Headers();
      for (const [, [name, value]] of this._headerMap) {
        if (Array.isArray(value)) for (const one of value) headers.append(name, String(one));
        else headers.append(name, String(value));
      }
      return {
        status: this.statusCode,
        statusText: this.statusMessage ?? STATUS_CODES[this.statusCode] ?? "",
        headers,
      };
    }
    _resolveWith(body) {
      if (this._responded) return;
      this._responded = true;
      try {
        const head = this._head();
        this._respond(new Response(this._hasBody ? body : null, head));
      } catch (error) {
        this._fail(error);
        this.destroy(error);
      }
    }
    _startStreaming() {
      if (this._responded) return;
      const response = this;
      const body = this._hasBody ? new ReadableStream({
        start(controller) { response._controller = controller; },
        pull() {
          const pending = response._pendingWrite;
          response._pendingWrite = null;
          pending?.();
        },
        cancel() { response._clientLeft(); },
      }) : null;
      this._resolveWith(body);
    }
    _write(chunk, encoding, callback) {
      this._startStreaming();
      if (!this._hasBody || this._controller === null) return callback();
      try {
        this._controller.enqueue(new Uint8Array(
          chunk.buffer.slice(chunk.byteOffset, chunk.byteOffset + chunk.byteLength)));
      } catch (error) {
        return callback(error);
      }
      if (this._controller.desiredSize > 0) callback();
      else this._pendingWrite = () => callback();
    }
    _final(callback) {
      if (!this._responded) {
        const bytes = this._oneShot ?? Buffer.alloc(0);
        this._oneShot = null;
        this._resolveWith(bytes.byteLength ? new Uint8Array(bytes) : null);
      } else if (this._controller !== null) {
        try { this._controller.close(); } catch {}
      }
      callback();
    }
    _destroy(error, callback) {
      if (!this._responded) {
        this._responded = true;
        this._fail(error ?? nodeError(Error, "ERR_STREAM_PREMATURE_CLOSE",
          "Premature close"));
      } else if (this._controller !== null && !this.writableFinished) {
        try {
          this._controller.error(error ?? nodeError(Error,
            "ERR_STREAM_PREMATURE_CLOSE", "Premature close"));
        } catch {}
      }
      const pending = this._pendingWrite;
      this._pendingWrite = null;
      pending?.();
      callback(error);
    }
    // The client went away: Node reports it as `close` on the response and
    // `aborted`/`close` on the request, with no `error`.
    _clientLeft() {
      const req = this.req;
      if (req && !req.complete && !req.aborted) {
        req.aborted = true;
        req.emit("aborted");
      }
      if (!this.destroyed) this.destroy();
      if (req && !req.destroyed) req.destroy();
    }
  }

  // ---- the server and the port table ---------------------------------------

  const ports = new Map();
  let nextEphemeral = 49152;
  const ephemeralPort = () => {
    for (let tries = 0; tries < 16384; tries++) {
      const port = nextEphemeral;
      nextEphemeral = nextEphemeral === 65535 ? 49152 : nextEphemeral + 1;
      if (!ports.has(port)) return port;
    }
    return 0;
  };
  const validatePort = (port) => {
    const number = typeof port === "string" && port.trim() !== "" ? Number(port) : port;
    if (typeof number !== "number" || !Number.isInteger(number) ||
        number < 0 || number > 65535)
      throw nodeError(RangeError, "ERR_SOCKET_BAD_PORT",
        `options.port should be >= 0 and < 65536. Received ${typeof port === "string" ? `type string ('${port}')` : `type ${typeof port} (${String(port)})`}.`);
    return number;
  };

  const kRejection = EventEmitter.captureRejectionSymbol;

  class Server extends EventEmitter {
    constructor(options, requestListener) {
      if (typeof options === "function") {
        requestListener = options;
        options = {};
      } else if (options == null) {
        options = {};
      } else if (typeof options !== "object") {
        throw nodeError(TypeError, "ERR_INVALID_ARG_TYPE",
          'The "options" argument must be of type object');
      }
      super({ captureRejections: true });
      this._port = null;
      this._IncomingMessage = options.IncomingMessage ?? IncomingMessage;
      this._ServerResponse = options.ServerResponse ?? ServerResponse;
      this.timeout = 0;
      this.keepAliveTimeout = 5000;
      this.maxHeadersCount = null;
      this.maxRequestsPerSocket = 0;
      this.headersTimeout = 60000;
      this.requestTimeout = 300000;
      this.maxConnections = Infinity;
      if (requestListener) this.on("request", requestListener);
    }
    get listening() { return this._port !== null; }
    get connections() { return 0; }
    listen(...args) {
      let callback = typeof args[args.length - 1] === "function" ? args.pop() : undefined;
      let port = 0;
      let host = "127.0.0.1";
      const [first, second] = args;
      if (first !== null && typeof first === "object") {
        if (first.path !== undefined)
          throw new Error("node:http Server.listen on a path is not implemented in celld");
        if (first.port !== undefined) port = validatePort(first.port);
        if (typeof first.host === "string") host = first.host;
      } else if (typeof first === "string" && !/^\d+$/.test(first.trim())) {
        throw new Error("node:http Server.listen on a path is not implemented in celld");
      } else if (first !== undefined && first !== null) {
        port = validatePort(first);
        if (typeof second === "string") host = second;
      }
      if (this._port !== null)
        throw nodeError(Error, "ERR_SERVER_ALREADY_LISTEN",
          "Listen method has been called more than once without closing.");
      if (callback) this.once("listening", callback);
      if (port === 0) port = ephemeralPort();
      if (port === 0 || ports.has(port)) {
        const error = nodeError(Error, "EADDRINUSE",
          `listen EADDRINUSE: address already in use ${host}:${port}`);
        error.errno = -98;
        error.syscall = "listen";
        error.address = host;
        error.port = port;
        queueMicrotask(() => this.emit("error", error));
        return this;
      }
      this._port = port;
      ports.set(port, this);
      queueMicrotask(() => this.emit("listening"));
      return this;
    }
    address() {
      if (this._port === null) return null;
      return { port: this._port, family: "IPv4", address: "127.0.0.1" };
    }
    close(callback) {
      if (typeof callback === "function") {
        if (this._port === null) {
          this.once("close", () => callback(nodeError(Error,
            "ERR_SERVER_NOT_RUNNING", "Server is not running.")));
        } else {
          this.once("close", callback);
        }
      }
      if (this._port !== null) {
        if (ports.get(this._port) === this) ports.delete(this._port);
        this._port = null;
      }
      queueMicrotask(() => this.emit("close"));
      return this;
    }
    closeAllConnections() {}
    closeIdleConnections() {}
    getConnections(callback) {
      if (typeof callback === "function") queueMicrotask(() => callback(null, 0));
      return this;
    }
    setTimeout(ms, callback) {
      this.timeout = ms;
      if (typeof callback === "function") this.on("timeout", callback);
      return this;
    }
    ref() { return this; }
    unref() { return this; }
    [Symbol.asyncDispose]() {
      return new Promise((resolve, reject) =>
        this.close((error) => error ? reject(error) : resolve()));
    }
    [kRejection](error, event, ...args) {
      if (event === "request") {
        const res = args[1];
        if (res && !res.destroyed) res.destroy(error);
      } else {
        queueMicrotask(() => { throw error; });
      }
    }
    // One Fetch exchange: build the pair, emit `connection` and `request`,
    // and answer with the response the handler writes.
    _handle(request, env, ctx) {
      const url = new URL(request.url);
      const socket = new FakeSocket({
        remoteAddress: request.headers.get("cf-connecting-ip") ?? undefined,
        encrypted: url.protocol === "https:",
        localPort: this._port,
      });
      const req = new this._IncomingMessage(socket);
      req.method = request.method;
      req.url = url.pathname + url.search;
      const setCookies = typeof request.headers.getSetCookie === "function"
        ? request.headers.getSetCookie() : [];
      for (const [name, value] of request.headers) {
        if (name === "set-cookie") continue;
        req.rawHeaders.push(name, value);
        req._addHeaderLine(name, value);
      }
      for (const value of setCookies) {
        req.rawHeaders.push("set-cookie", value);
        req._addHeaderLine("set-cookie", value);
      }
      req._reader = request.body ? request.body.getReader() : null;
      req.cloudflare = { env, ctx };
      if ("cf" in request) req.cf = request.cf;
      const res = new this._ServerResponse(req);
      // The exchange ends for the request when the response does.
      res.once("close", () => {
        if (!req.destroyed) {
          if (!req.complete) req.destroy();
          else queueMicrotask(() => req.destroy());
        }
      });
      const signal = request.signal;
      if (signal) {
        if (signal.aborted) queueMicrotask(() => res._clientLeft());
        else signal.addEventListener("abort", () => res._clientLeft(), { once: true });
      }
      try {
        this.emit("connection", socket);
        this.emit("request", req, res);
      } catch (error) {
        res.destroy(error);
      }
      return res.response;
    }
  }

  function createServer(options, requestListener) {
    return new Server(options, requestListener);
  }

  // `new http.Agent()` at module scope is common in libraries that never
  // make a request here; the client calls themselves are not implemented.
  class Agent extends EventEmitter {
    constructor(options) {
      super();
      this.options = { __proto__: null, ...options };
      this.keepAlive = !!this.options.keepAlive;
      this.maxSockets = this.options.maxSockets ?? Infinity;
      this.maxFreeSockets = this.options.maxFreeSockets ?? 256;
      this.requests = Object.create(null);
      this.sockets = Object.create(null);
      this.freeSockets = Object.create(null);
    }
    destroy() {}
  }

  const http = {
    STATUS_CODES,
    METHODS,
    maxHeaderSize: 16384,
    Agent,
    globalAgent: new Agent(),
    ClientRequest: unsupported("ClientRequest"),
    IncomingMessage,
    OutgoingMessage,
    Server,
    ServerResponse,
    createServer,
    get: unsupported("get"),
    request: unsupported("request"),
    setMaxIdleHTTPParsers() {},
    validateHeaderName,
    validateHeaderValue,
    WebSocket: globalThis.WebSocket,
    CloseEvent: globalThis.CloseEvent,
    MessageEvent: globalThis.MessageEvent,
  };

  // cloudflare:node: route a Fetch Request to the server listening on a
  // port in this isolate.
  function handleAsNodeRequest(port, request, env, ctx) {
    const server = ports.get(port);
    if (server === undefined)
      throw new Error(
        `Http server with port ${port} not found. This is likely a bug ` +
        `with your code. You should check if server.listen() was called ` +
        `with the same port (${port})`);
    return server._handle(request, env, ctx);
  }
  function httpServerHandler(options) {
    let port;
    if (options instanceof Server) {
      // A server may listen after the handler is made; read its port at
      // request time.
      port = () => {
        const address = options.address();
        if (address === null)
          throw new Error("Server is not listening; call server.listen() first");
        return address.port;
      };
    } else if (options !== null && typeof options === "object" &&
               Number.isInteger(options.port)) {
      const fixed = options.port;
      port = () => fixed;
    } else {
      throw nodeError(TypeError, "ERR_INVALID_ARG_TYPE",
        'The "options" argument must be a Server or an object with a numeric "port"');
    }
    return {
      fetch(request, env, ctx) {
        return handleAsNodeRequest(port(), request, env, ctx);
      },
    };
  }

  __celld.__httpModule = http;
  __celld.__cfNodeModule = { httpServerHandler, handleAsNodeRequest };
})();
