// Modified by ryuzcorp (ryuzcorp/celld): new file. Apache-2.0.
// node:url for celld.
//
// The WHATWG `URL` and `URLSearchParams` are the globals. `fileURLToPath`,
// `pathToFileURL`, `urlToHttpOptions`, `domainToASCII`, `domainToUnicode`
// and `format` follow Node.js (lib/internal/url.js, lib/url.js; MIT) on the
// POSIX platform workerd reports (`process.platform === "linux"`), and match
// workerd's `src/node/internal/internal_url.ts`. The legacy parser
// (`parse`, `resolve`, `resolveObject`, `Url`) is not ported: calling it
// throws, as every unimplemented Node.js API in celld does.
//
// Injected lazily, so an isolate that never imports node:url pays nothing.
(() => {
  "use strict";

  const nodeError = (Type, code, message) => {
    const error = new Type(message);
    error.code = code;
    return error;
  };
  const received = (value) => {
    if (value === null) return "Received null";
    if (value === undefined) return "Received undefined";
    if (typeof value === "function") return "Received function " + value.name;
    if (typeof value === "object") {
      const name = value.constructor?.name;
      return name ? "Received an instance of " + name : "Received " + typeof value;
    }
    let shown = String(value);
    if (shown.length > 28) shown = shown.slice(0, 25) + "...";
    if (typeof value === "string") shown = "'" + shown + "'";
    return "Received type " + typeof value + " (" + shown + ")";
  };
  const invalidArgType = (name, expected, value) =>
    nodeError(
      TypeError,
      "ERR_INVALID_ARG_TYPE",
      `The "${name}" argument must be ${expected}. ${received(value)}`,
    );
  const unsupported = (name) => () => {
    throw new Error("node:url." + name + " is not implemented in celld");
  };

  const isURL = (value) =>
    value != null && typeof value.href === "string" &&
    typeof value.protocol === "string" && value.auth === undefined &&
    value.path === undefined;

  const path = () => process.getBuiltinModule("node:path");

  // Node's getPathFromURLPosix.
  function fileURLToPath(input, options) {
    if (options?.windows)
      throw new Error(
        "node:url.fileURLToPath with { windows: true } is not implemented in celld",
      );
    let url = input;
    if (typeof url === "string") url = new URL(url);
    else if (!isURL(url))
      throw invalidArgType("path", "of type string or an instance of URL", input);
    if (url.protocol !== "file:")
      throw nodeError(TypeError, "ERR_INVALID_URL_SCHEME", "The URL must be of scheme file");
    if (url.hostname !== "")
      throw nodeError(
        TypeError,
        "ERR_INVALID_FILE_URL_HOST",
        'File URL host must be "localhost" or empty on linux',
      );
    const pathname = url.pathname;
    for (let n = 0; n < pathname.length; n++) {
      if (pathname[n] === "%") {
        const third = pathname.codePointAt(n + 2) | 0x20;
        if (pathname[n + 1] === "2" && third === 102) {
          throw nodeError(
            TypeError,
            "ERR_INVALID_FILE_URL_PATH",
            "File URL path must not include encoded / characters",
          );
        }
      }
    }
    return decodeURIComponent(pathname);
  }

  // Node's pathToFileURL on POSIX: resolve against the working directory,
  // keep a trailing slash, and percent-encode what the URL parser would
  // otherwise read as structure or strip.
  function pathToFileURL(filepath, options) {
    if (typeof filepath !== "string")
      throw invalidArgType("path", "of type string", filepath);
    if (options?.windows)
      throw new Error(
        "node:url.pathToFileURL with { windows: true } is not implemented in celld",
      );
    let resolved = path().resolve(filepath);
    if (filepath.charCodeAt(filepath.length - 1) === 47 &&
        resolved[resolved.length - 1] !== "/") resolved += "/";
    let encoded = "";
    for (const char of resolved) {
      switch (char) {
        case "%": encoded += "%25"; break;
        case "\\": encoded += "%5C"; break;
        case "\n": encoded += "%0A"; break;
        case "\r": encoded += "%0D"; break;
        case "\t": encoded += "%09"; break;
        case "#": encoded += "%23"; break;
        case "?": encoded += "%3F"; break;
        default: encoded += char;
      }
    }
    return new URL("file://" + encoded);
  }

  function urlToHttpOptions(url) {
    const options = {
      protocol: url.protocol,
      hostname: typeof url.hostname === "string" &&
          url.hostname.startsWith("[")
        ? url.hostname.slice(1, -1)
        : url.hostname,
      hash: url.hash,
      search: url.search,
      pathname: url.pathname,
      path: `${url.pathname || ""}${url.search || ""}`,
      href: url.href,
    };
    if (url.port !== "") options.port = Number(url.port);
    if (url.username || url.password)
      options.auth = `${decodeURIComponent(url.username)}:${decodeURIComponent(url.password)}`;
    return options;
  }

  function domainToASCII(domain) {
    if (arguments.length < 1)
      throw nodeError(TypeError, "ERR_MISSING_ARGS", 'The "domain" argument must be specified');
    try {
      return new URL("ws://" + String(domain)).hostname;
    } catch {
      return "";
    }
  }

  // RFC 3492 decoding, label by label, after the URL parser has validated
  // and normalized the domain.
  const punycodeDecode = (input) => {
    const base = 36, tMin = 1, tMax = 26, skew = 38, damp = 700;
    const output = [];
    let basic = input.lastIndexOf("-");
    if (basic < 0) basic = 0;
    for (let j = 0; j < basic; j++) output.push(input.charCodeAt(j));
    let n = 128, bias = 72, i = 0;
    const adapt = (delta, points, first) => {
      let k = 0;
      delta = first ? Math.floor(delta / damp) : delta >> 1;
      delta += Math.floor(delta / points);
      for (; delta > ((base - tMin) * tMax) >> 1; k += base)
        delta = Math.floor(delta / (base - tMin));
      return Math.floor(k + ((base - tMin + 1) * delta) / (delta + skew));
    };
    for (let index = basic > 0 ? basic + 1 : 0; index < input.length;) {
      const oldi = i;
      for (let w = 1, k = base; ; k += base) {
        if (index >= input.length) throw new RangeError("invalid punycode");
        const code = input.charCodeAt(index++);
        const digit = code - 48 < 10 ? code - 22
          : code - 65 < 26 ? code - 65
          : code - 97 < 26 ? code - 97 : base;
        if (digit >= base) throw new RangeError("invalid punycode");
        i += digit * w;
        const t = k <= bias ? tMin : k >= bias + tMax ? tMax : k - bias;
        if (digit < t) break;
        w *= base - t;
      }
      const length = output.length + 1;
      bias = adapt(i - oldi, length, oldi === 0);
      n += Math.floor(i / length);
      i %= length;
      output.splice(i++, 0, n);
    }
    return String.fromCodePoint(...output);
  };

  function domainToUnicode(domain) {
    if (arguments.length < 1)
      throw nodeError(TypeError, "ERR_MISSING_ARGS", 'The "domain" argument must be specified');
    const ascii = domainToASCII(domain);
    if (ascii === "") return "";
    try {
      return ascii.split(".").map((label) =>
        label.startsWith("xn--") ? punycodeDecode(label.slice(4)) : label
      ).join(".");
    } catch {
      return "";
    }
  }

  // Node's url.format: a WHATWG URL honours the `auth`, `fragment`,
  // `search` and `unicode` options; a string is parsed with the WHATWG
  // parser (Node uses the legacy one, which agrees for absolute URLs); a
  // plain object is assembled the way the legacy `Url#format` does.
  const SLASHED = new Set(["http:", "https:", "ftp:", "gopher:", "file:", "ws:", "wss:"]);
  function format(urlObject, options) {
    if (typeof urlObject === "string") urlObject = new URL(urlObject);
    else if (urlObject === null || typeof urlObject !== "object")
      throw invalidArgType("urlObject", "one of type object or string", urlObject);
    if (urlObject instanceof URL) {
      const opts = { auth: true, fragment: true, search: true, unicode: false, ...options };
      const url = new URL(urlObject.href);
      if (!opts.auth) { url.username = ""; url.password = ""; }
      if (!opts.fragment) url.hash = "";
      if (!opts.search) url.search = "";
      let href = url.href;
      if (opts.unicode && url.hostname) {
        const unicode = domainToUnicode(url.hostname);
        if (unicode) href = href.replace(url.hostname, unicode);
      }
      return href;
    }
    let auth = urlObject.auth || "";
    if (auth) auth = encodeURIComponent(auth).replace(/%3A/i, ":") + "@";
    let protocol = urlObject.protocol || "";
    let pathname = urlObject.pathname || "";
    let hash = urlObject.hash || "";
    let host = "";
    let query = "";
    if (urlObject.host) host = auth + urlObject.host;
    else if (urlObject.hostname) {
      const hostname = String(urlObject.hostname);
      host = auth + (hostname.includes(":") && !hostname.startsWith("[")
        ? "[" + hostname + "]"
        : hostname);
      if (urlObject.port) host += ":" + urlObject.port;
    }
    if (urlObject.query !== null && typeof urlObject.query === "object")
      query = new URLSearchParams(urlObject.query).toString();
    let search = urlObject.search || (query && "?" + query) || "";
    if (protocol && !protocol.endsWith(":")) protocol += ":";
    pathname = pathname.replace(/[?#]/g, encodeURIComponent);
    search = search.replace(/#/g, "%23");
    if (urlObject.slashes || SLASHED.has(protocol)) {
      if (urlObject.slashes || host) {
        if (pathname && pathname[0] !== "/") pathname = "/" + pathname;
        host = "//" + host;
      } else if (protocol.length >= 4 && protocol.startsWith("file")) {
        host = "//";
      }
    }
    if (hash && hash[0] !== "#") hash = "#" + hash;
    if (search && search[0] !== "?") search = "?" + search;
    return protocol + host + pathname + search + hash;
  }

  const url = {
    URL: globalThis.URL,
    URLSearchParams: globalThis.URLSearchParams,
    fileURLToPath,
    pathToFileURL,
    urlToHttpOptions,
    domainToASCII,
    domainToUnicode,
    format,
    parse: unsupported("parse"),
    resolve: unsupported("resolve"),
    resolveObject: unsupported("resolveObject"),
    Url: unsupported("Url"),
  };
  __celld.__urlModule = url;
})();
