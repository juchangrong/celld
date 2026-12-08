// Modified by ryuzcorp (ryuzcorp/celld): node:http server, node:url and node:zlib callback fixture. Apache-2.0.
// Each /check/* route runs its assertions in the isolate and answers
// {ok, failures}; /node/* is served by a node:http server through
// cloudflare:node's httpServerHandler, so the test reads the bridged
// responses on the wire.
import { Buffer } from "node:buffer";
import { createServer, STATUS_CODES } from "node:http";
import { httpServerHandler, handleAsNodeRequest } from "cloudflare:node";
import { fileURLToPath, pathToFileURL, format, domainToUnicode } from "node:url";
import { promisify } from "node:util";
import * as zlib from "node:zlib";

// A server created at module scope and never listened on, as Open
// Artifacts' type server does, must not fail the Worker's load.
const idle = createServer(() => {});
idle.on("upgrade", () => {});

const events = [];

const server = createServer(async (req, res) => {
  const url = new URL(req.url, "http://x");
  switch (url.pathname) {
    case "/node/json": {
      res.setHeader("Set-Cookie", ["a=1", "b=2"]);
      res.setHeader("X-Multi", "v");
      res.statusCode = 201;
      res.end(JSON.stringify({
        method: req.method,
        url: req.url,
        host: req.headers.host,
        cookie: req.headers.cookie,
        custom: req.headers["x-custom"],
        httpVersion: req.httpVersion,
        rawHeadersEven: req.rawHeaders.length % 2 === 0,
        headersSentBefore: res.headersSent,
        encrypted: req.socket.encrypted,
        localPort: req.socket.localPort,
        hasCloudflare: typeof req.cloudflare === "object",
      }));
      return;
    }
    case "/node/echo": {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = Buffer.concat(chunks).toString("utf8");
      res.writeHead(200, "Echoed", [["content-type", "text/plain"], ["x-len", String(body.length)]]);
      res.end(body.toUpperCase());
      return;
    }
    case "/node/stream": {
      res.writeHead(200, { "content-type": "text/plain" });
      for (let i = 0; i < 5; i++) {
        if (!res.write(`part${i};`)) await new Promise((r) => res.once("drain", r));
        await new Promise((r) => setTimeout(r, 1));
      }
      res.end("done");
      return;
    }
    case "/node/empty": {
      res.writeHead(204);
      res.end();
      return;
    }
    case "/node/head": {
      res.setHeader("content-type", "text/plain");
      res.end("body for GET only");
      return;
    }
    case "/node/throws":
      throw new Error("handler rejected");
    case "/node/sse": {
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.flushHeaders();
      res.write("data: hello\n\n");
      res.on("close", () => events.push("res close"));
      req.on("close", () => events.push("req close"));
      req.on("aborted", () => events.push("req aborted"));
      return;
    }
    default:
      res.statusCode = 404;
      res.end();
  }
});
server.listen(8080);
const handler = httpServerHandler({ port: 8080 });

async function zlibChecks() {
  const failures = [];
  const expect = (cond, what) => { if (!cond) failures.push(what); };
  const input = Buffer.from("hello hello hello hello world".repeat(20));
  const deflateRaw = promisify(zlib.deflateRaw);
  const inflateRaw = promisify(zlib.inflateRaw);
  const packed = await deflateRaw(input);
  expect(packed.length < input.length, "deflateRaw compresses");
  expect((await inflateRaw(packed)).equals(input), "inflateRaw round trip");
  expect(zlib.inflateRawSync(packed).equals(input), "sync inflates async output");
  const gz = await promisify(zlib.gzip)(input, {});
  expect((await promisify(zlib.gunzip)(gz)).equals(input), "gzip round trip");
  expect((await promisify(zlib.unzip)(gz)).equals(input), "unzip reads gzip");
  const z = await promisify(zlib.deflate)(input);
  expect((await promisify(zlib.inflate)(z)).equals(input), "deflate round trip");
  expect(zlib.unzipSync(z).equals(input), "unzipSync reads zlib");
  let sync = true;
  const seen = new Promise((resolve) =>
    zlib.gzip(input, (error, out) => resolve({ error, out, sync })));
  sync = false;
  const result = await seen;
  expect(result.sync === false, "callback is asynchronous");
  expect(result.error === null && Buffer.isBuffer(result.out), "callback gets (null, Buffer)");
  const failed = await new Promise((resolve) =>
    zlib.inflate(Buffer.from("not zlib"), (error) => resolve(error)));
  expect(failed instanceof Error, "bad input reports an error");
  let threw = null;
  try { zlib.gzip(input); } catch (error) { threw = error; }
  expect(threw?.code === "ERR_INVALID_ARG_TYPE", "missing callback throws");
  expect(zlib.crc32("hello") === 0x3610a686, "crc32");
  const streamed = await new Promise((resolve, reject) => {
    const gzip = zlib.createGzip();
    const gunzip = zlib.createGunzip();
    const out = [];
    gzip.pipe(gunzip);
    gunzip.on("data", (c) => out.push(c));
    gunzip.on("end", () => resolve(Buffer.concat(out)));
    gunzip.on("error", reject);
    gzip.write(input.subarray(0, 100));
    gzip.end(input.subarray(100));
  });
  expect(streamed.equals(input), "createGzip/createGunzip round trip");
  return failures;
}

function urlChecks() {
  const failures = [];
  const expect = (cond, what) => { if (!cond) failures.push(what); };
  const code = (fn) => { try { fn(); return null; } catch (e) { return e.code; } };
  expect(fileURLToPath("file:///a/b%20c") === "/a/b c", "fileURLToPath decodes");
  expect(fileURLToPath(new URL("file:///x/y")) === "/x/y", "fileURLToPath takes a URL");
  expect(code(() => fileURLToPath("http://x/y")) === "ERR_INVALID_URL_SCHEME", "scheme");
  expect(code(() => fileURLToPath("file://host/y")) === "ERR_INVALID_FILE_URL_HOST", "host");
  expect(code(() => fileURLToPath("file:///a%2Fb")) === "ERR_INVALID_FILE_URL_PATH", "encoded slash");
  expect(code(() => fileURLToPath(42)) === "ERR_INVALID_ARG_TYPE", "argument type");
  expect(pathToFileURL("/a b#?%").href === "file:///a%20b%23%3F%25", "pathToFileURL encodes");
  expect(pathToFileURL("rel/x").href === "file:///rel/x", "pathToFileURL resolves against /");
  expect(pathToFileURL("/d/").href === "file:///d/", "pathToFileURL keeps the slash");
  expect(format({ protocol: "https", hostname: "e.com", pathname: "/p", query: { a: "1" } }) ===
    "https://e.com/p?a=1", "format of a legacy object");
  expect(format(new URL("https://u:p@e.com/p#h"), { auth: false, fragment: false }) ===
    "https://e.com/p", "format of a URL");
  expect(domainToUnicode("xn--maana-pta.com") === "mañana.com", "domainToUnicode");
  return failures;
}

export default {
  async fetch(request, env, ctx) {
    const { pathname } = new URL(request.url);
    if (pathname.startsWith("/node/")) return handler.fetch(request, env, ctx);
    if (pathname === "/health") return Response.json({ ok: true });
    if (pathname === "/check/zlib") {
      const failures = await zlibChecks();
      return Response.json({ ok: failures.length === 0, failures });
    }
    if (pathname === "/check/url") {
      const failures = urlChecks();
      return Response.json({ ok: failures.length === 0, failures });
    }
    if (pathname === "/check/http") {
      const failures = [];
      const expect = (cond, what) => { if (!cond) failures.push(what); };
      expect(STATUS_CODES[404] === "Not Found", "STATUS_CODES");
      expect(server.address().port === 8080 && server.listening, "address");
      const other = createServer((req, res) => res.end("ephemeral " + req.url));
      await new Promise((resolve) => other.listen(0, resolve));
      const port = other.address().port;
      const response = await handleAsNodeRequest(port, new Request("http://x/q?1"));
      expect(await response.text() === "ephemeral /q?1", "handleAsNodeRequest");
      const echoed = await handleAsNodeRequest(8080, new Request("http://x/node/echo", {
        method: "POST", body: "hi",
      }));
      expect(echoed.statusText === "Echoed", "statusMessage becomes statusText");
      expect(await echoed.text() === "HI", "request body reaches the server");
      const clash = createServer();
      const error = await new Promise((resolve) => {
        clash.once("error", resolve);
        clash.listen(8080);
      });
      expect(error.code === "EADDRINUSE", "duplicate port");
      await new Promise((resolve) => other.close(resolve));
      let missing = null;
      try { handleAsNodeRequest(port, new Request("http://x/")); } catch (e) { missing = e; }
      expect(missing instanceof Error, "closed port is gone");
      const notRunning = await new Promise((resolve) => idle.close(resolve));
      expect(notRunning?.code === "ERR_SERVER_NOT_RUNNING", "close when not listening");
      return Response.json({ ok: failures.length === 0, failures });
    }
    if (pathname === "/check/timers") {
      // nodejs_compat after 2026-02-10 implies enable_nodejs_global_timers.
      const failures = [];
      const expect = (cond, what) => { if (!cond) failures.push(what); };
      let fired = 0;
      const cleared = setTimeout(() => fired++, 5);
      expect(typeof cleared === "object" && cleared.constructor.name === "Timeout", "Timeout object");
      expect(Cloudflare.compatibilityFlags.enable_nodejs_global_timers === true, "flag reported");
      expect(cleared.unref() === cleared && cleared.hasRef() === false, "unref");
      expect(cleared.ref().hasRef() === true, "ref");
      expect(typeof +cleared === "number", "primitive id");
      clearTimeout(cleared);
      let ticks = 0;
      const interval = setInterval(() => { if (++ticks === 2) clearInterval(interval); }, 1);
      interval.unref();
      const refreshed = await new Promise((resolve) => {
        const started = Date.now();
        const t = setTimeout(() => resolve(Date.now() - started), 20);
        setTimeout(() => t.refresh(), 10);
      });
      await new Promise((resolve) => setTimeout(resolve, 30));
      expect(fired === 0, "clearTimeout takes a Timeout");
      expect(ticks === 2, "clearInterval takes a Timeout");
      expect(refreshed >= 25, "refresh restarts the count");
      return Response.json({ ok: failures.length === 0, failures });
    }
    if (pathname === "/check/sse-events") return Response.json({ events });
    // Answered at once with a body that never ends: the client leaving
    // mid-stream must abort request.signal.
    if (pathname === "/signal/stream") {
      request.signal.addEventListener("abort", () =>
        events.push("signal aborted: " + request.signal.reason?.message));
      const { readable, writable } = new TransformStream();
      writable.getWriter().write(new TextEncoder().encode("open\n"));
      return new Response(readable);
    }
    return new Response("not found", { status: 404 });
  },
};
