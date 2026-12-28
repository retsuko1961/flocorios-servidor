var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __commonJS = (cb, mod) => function __require() {
  try {
    return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
  } catch (e) {
    throw mod = 0, e;
  }
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key2 of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key2) && key2 !== except)
        __defProp(to, key2, { get: () => from[key2], enumerable: !(desc = __getOwnPropDesc(from, key2)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));

// node_modules/ws/lib/constants.js
var require_constants = __commonJS({
  "node_modules/ws/lib/constants.js"(exports2, module2) {
    "use strict";
    var BINARY_TYPES = ["nodebuffer", "arraybuffer", "fragments"];
    var hasBlob = typeof Blob !== "undefined";
    if (hasBlob) BINARY_TYPES.push("blob");
    module2.exports = {
      BINARY_TYPES,
      CLOSE_TIMEOUT: 3e4,
      EMPTY_BUFFER: Buffer.alloc(0),
      GUID: "258EAFA5-E914-47DA-95CA-C5AB0DC85B11",
      hasBlob,
      kForOnEventAttribute: /* @__PURE__ */ Symbol("kIsForOnEventAttribute"),
      kListener: /* @__PURE__ */ Symbol("kListener"),
      kStatusCode: /* @__PURE__ */ Symbol("status-code"),
      kWebSocket: /* @__PURE__ */ Symbol("websocket"),
      NOOP: () => {
      }
    };
  }
});

// node_modules/ws/lib/buffer-util.js
var require_buffer_util = __commonJS({
  "node_modules/ws/lib/buffer-util.js"(exports2, module2) {
    "use strict";
    var { websocketMask, websocketUnmask } = require("http");
    var {
      types: { isAnyArrayBuffer }
    } = require("util");
    var { EMPTY_BUFFER } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    function concat(list, totalLength) {
      if (list.length === 0) return EMPTY_BUFFER;
      if (list.length === 1) return list[0];
      const target = Buffer.allocUnsafe(totalLength);
      let offset = 0;
      for (let i = 0; i < list.length; i++) {
        const buf = list[i];
        target.set(buf, offset);
        offset += buf.length;
      }
      if (offset < totalLength) {
        return new FastBuffer(target.buffer, target.byteOffset, offset);
      }
      return target;
    }
    function concatSlow(list, totalLength) {
      if (list.length === 0) return EMPTY_BUFFER;
      if (list.length === 1) {
        const buf = list[0];
        if (buf.length === buf.buffer.byteLength) return buf;
        const target2 = Buffer.allocUnsafeSlow(buf.length);
        target2.set(buf);
        return target2;
      }
      const target = Buffer.allocUnsafeSlow(totalLength);
      let offset = 0;
      for (let i = 0; i < list.length; i++) {
        const buf = list[i];
        target.set(buf, offset);
        offset += buf.length;
      }
      if (offset < totalLength) {
        return new FastBuffer(target.buffer, target.byteOffset, offset);
      }
      return target;
    }
    function _mask(source, mask, output, offset, length) {
      for (let i = 0; i < length; i++) {
        output[offset + i] = source[i] ^ mask[i & 3];
      }
    }
    function _unmask(buffer, mask) {
      for (let i = 0; i < buffer.length; i++) {
        buffer[i] ^= mask[i & 3];
      }
    }
    function toArrayBuffer(buf) {
      if (buf.length === buf.buffer.byteLength) {
        return buf.buffer;
      }
      return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.length);
    }
    function toBuffer(data) {
      toBuffer.readOnly = true;
      if (Buffer.isBuffer(data)) return data;
      let buf;
      if (isAnyArrayBuffer(data)) {
        buf = new FastBuffer(data);
      } else if (ArrayBuffer.isView(data)) {
        buf = new FastBuffer(data.buffer, data.byteOffset, data.byteLength);
      } else {
        buf = Buffer.from(data);
        toBuffer.readOnly = false;
      }
      return buf;
    }
    module2.exports = {
      concat,
      concatSlow,
      mask: _mask,
      toArrayBuffer,
      toBuffer,
      unmask: _unmask
    };
    if (websocketMask) {
      module2.exports.mask = function(source, mask, output, offset, length) {
        if (length < 24) _mask(source, mask, output, offset, length);
        else websocketMask(source, mask, output, offset, length);
      };
      module2.exports.unmask = function(buffer, mask) {
        if (buffer.length < 24) _unmask(buffer, mask);
        else websocketUnmask(buffer, mask);
      };
    } else if (!process.env.WS_NO_BUFFER_UTIL) {
      try {
        const bufferUtil = require("bufferutil");
        module2.exports.mask = function(source, mask, output, offset, length) {
          if (length < 48) _mask(source, mask, output, offset, length);
          else bufferUtil.mask(source, mask, output, offset, length);
        };
        module2.exports.unmask = function(buffer, mask) {
          if (buffer.length < 32) _unmask(buffer, mask);
          else bufferUtil.unmask(buffer, mask);
        };
      } catch (e) {
      }
    }
  }
});

// node_modules/ws/lib/limiter.js
var require_limiter = __commonJS({
  "node_modules/ws/lib/limiter.js"(exports2, module2) {
    "use strict";
    var kDone = /* @__PURE__ */ Symbol("kDone");
    var kRun = /* @__PURE__ */ Symbol("kRun");
    var Limiter = class {
      /**
       * Creates a new `Limiter`.
       *
       * @param {Number} [concurrency=Infinity] The maximum number of jobs allowed
       *     to run concurrently
       */
      constructor(concurrency) {
        this[kDone] = () => {
          this.pending--;
          this[kRun]();
        };
        this.concurrency = concurrency || Infinity;
        this.jobs = [];
        this.pending = 0;
      }
      /**
       * Adds a job to the queue.
       *
       * @param {Function} job The job to run
       * @public
       */
      add(job) {
        this.jobs.push(job);
        this[kRun]();
      }
      /**
       * Removes a job from the queue and runs it if possible.
       *
       * @private
       */
      [kRun]() {
        if (this.pending === this.concurrency) return;
        if (this.jobs.length) {
          const job = this.jobs.shift();
          this.pending++;
          job(this[kDone]);
        }
      }
    };
    module2.exports = Limiter;
  }
});

// node_modules/ws/lib/permessage-deflate.js
var require_permessage_deflate = __commonJS({
  "node_modules/ws/lib/permessage-deflate.js"(exports2, module2) {
    "use strict";
    var zlib = require("zlib");
    var bufferUtil = require_buffer_util();
    var Limiter = require_limiter();
    var { kStatusCode } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    var TRAILER = Buffer.from([0, 0, 255, 255]);
    var kPerMessageDeflate = /* @__PURE__ */ Symbol("permessage-deflate");
    var kTotalLength = /* @__PURE__ */ Symbol("total-length");
    var kCallback = /* @__PURE__ */ Symbol("callback");
    var kBuffers = /* @__PURE__ */ Symbol("buffers");
    var kError = /* @__PURE__ */ Symbol("error");
    var windowBitsRegex = /^(?:[89]|1[0-5])$/;
    var zlibLimiter;
    var PerMessageDeflate2 = class {
      /**
       * Creates a PerMessageDeflate instance.
       *
       * @param {Object} [options] Configuration options
       * @param {(Boolean|Number)} [options.clientMaxWindowBits] Advertise support
       *     for, or request, a custom client window size
       * @param {Boolean} [options.clientNoContextTakeover=false] Advertise/
       *     acknowledge disabling of client context takeover
       * @param {Number} [options.concurrencyLimit=10] The number of concurrent
       *     calls to zlib
       * @param {Boolean} [options.isServer=false] Create the instance in either
       *     server or client mode
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {(Boolean|Number)} [options.serverMaxWindowBits] Request/confirm the
       *     use of a custom server window size
       * @param {Boolean} [options.serverNoContextTakeover=false] Request/accept
       *     disabling of server context takeover
       * @param {Number} [options.threshold=1024] Size (in bytes) below which
       *     messages should not be compressed if context takeover is disabled
       * @param {Object} [options.zlibDeflateOptions] Options to pass to zlib on
       *     deflate
       * @param {Object} [options.zlibInflateOptions] Options to pass to zlib on
       *     inflate
       */
      constructor(options) {
        this._options = options || {};
        this._threshold = this._options.threshold !== void 0 ? this._options.threshold : 1024;
        this._maxPayload = this._options.maxPayload | 0;
        this._isServer = !!this._options.isServer;
        this._deflate = null;
        this._inflate = null;
        this.params = null;
        if (!zlibLimiter) {
          const concurrency = this._options.concurrencyLimit !== void 0 ? this._options.concurrencyLimit : 10;
          zlibLimiter = new Limiter(concurrency);
        }
      }
      /**
       * @type {String}
       */
      static get extensionName() {
        return "permessage-deflate";
      }
      /**
       * Create an extension negotiation offer.
       *
       * @return {Object} Extension parameters
       * @public
       */
      offer() {
        const params = {};
        if (this._options.serverNoContextTakeover) {
          params.server_no_context_takeover = true;
        }
        if (this._options.clientNoContextTakeover) {
          params.client_no_context_takeover = true;
        }
        if (this._options.serverMaxWindowBits) {
          params.server_max_window_bits = this._options.serverMaxWindowBits;
        }
        if (this._options.clientMaxWindowBits) {
          params.client_max_window_bits = this._options.clientMaxWindowBits;
        } else if (this._options.clientMaxWindowBits == null) {
          params.client_max_window_bits = true;
        }
        return params;
      }
      /**
       * Accept an extension negotiation offer/response.
       *
       * @param {Array} configurations The extension negotiation offers/response
       * @return {Object} Accepted configuration
       * @public
       */
      accept(configurations) {
        configurations = this.normalizeParams(configurations);
        this.params = this._isServer ? this.acceptAsServer(configurations) : this.acceptAsClient(configurations);
        return this.params;
      }
      /**
       * Releases all resources used by the extension.
       *
       * @public
       */
      cleanup() {
        if (this._inflate) {
          this._inflate.close();
          this._inflate = null;
        }
        if (this._deflate) {
          const callback = this._deflate[kCallback];
          this._deflate.close();
          this._deflate = null;
          if (callback) {
            callback(
              new Error(
                "The deflate stream was closed while data was being processed"
              )
            );
          }
        }
      }
      /**
       *  Accept an extension negotiation offer.
       *
       * @param {Array} offers The extension negotiation offers
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsServer(offers) {
        const opts = this._options;
        const accepted = offers.find((params) => {
          if (opts.serverNoContextTakeover === false && params.server_no_context_takeover || params.server_max_window_bits && (opts.serverMaxWindowBits === false || typeof opts.serverMaxWindowBits === "number" && opts.serverMaxWindowBits > params.server_max_window_bits) || typeof opts.clientMaxWindowBits === "number" && (typeof params.client_max_window_bits === "number" ? opts.clientMaxWindowBits > params.client_max_window_bits : !params.client_max_window_bits)) {
            return false;
          }
          return true;
        });
        if (!accepted) {
          throw new Error("None of the extension offers can be accepted");
        }
        if (opts.serverNoContextTakeover) {
          accepted.server_no_context_takeover = true;
        }
        if (opts.clientNoContextTakeover) {
          accepted.client_no_context_takeover = true;
        }
        if (typeof opts.serverMaxWindowBits === "number") {
          accepted.server_max_window_bits = opts.serverMaxWindowBits;
        }
        if (typeof opts.clientMaxWindowBits === "number") {
          accepted.client_max_window_bits = opts.clientMaxWindowBits;
        } else if (accepted.client_max_window_bits === true || opts.clientMaxWindowBits === false) {
          delete accepted.client_max_window_bits;
        }
        return accepted;
      }
      /**
       * Accept the extension negotiation response.
       *
       * @param {Array} response The extension negotiation response
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsClient(response) {
        const params = response[0];
        if (this._options.clientNoContextTakeover === false && params.client_no_context_takeover) {
          throw new Error('Unexpected parameter "client_no_context_takeover"');
        }
        if (!params.client_max_window_bits) {
          if (typeof this._options.clientMaxWindowBits === "number") {
            params.client_max_window_bits = this._options.clientMaxWindowBits;
          }
        } else if (this._options.clientMaxWindowBits === false || typeof this._options.clientMaxWindowBits === "number" && params.client_max_window_bits > this._options.clientMaxWindowBits) {
          throw new Error(
            'Unexpected or invalid parameter "client_max_window_bits"'
          );
        }
        return params;
      }
      /**
       * Normalize parameters.
       *
       * @param {Array} configurations The extension negotiation offers/response
       * @return {Array} The offers/response with normalized parameters
       * @private
       */
      normalizeParams(configurations) {
        configurations.forEach((params) => {
          Object.keys(params).forEach((key2) => {
            let value = params[key2];
            if (value.length > 1) {
              throw new Error(`Parameter "${key2}" must have only a single value`);
            }
            value = value[0];
            if (key2 === "client_max_window_bits") {
              if (value !== true) {
                if (!windowBitsRegex.test(value)) {
                  throw new TypeError(
                    `Invalid value for parameter "${key2}": ${value}`
                  );
                }
                value = +value;
              } else if (!this._isServer) {
                throw new TypeError(
                  `Invalid value for parameter "${key2}": ${value}`
                );
              }
            } else if (key2 === "server_max_window_bits") {
              if (!windowBitsRegex.test(value)) {
                throw new TypeError(
                  `Invalid value for parameter "${key2}": ${value}`
                );
              }
              value = +value;
            } else if (key2 === "client_no_context_takeover" || key2 === "server_no_context_takeover") {
              if (value !== true) {
                throw new TypeError(
                  `Invalid value for parameter "${key2}": ${value}`
                );
              }
            } else {
              throw new Error(`Unknown parameter "${key2}"`);
            }
            params[key2] = value;
          });
        });
        return configurations;
      }
      /**
       * Decompress data. Concurrency limited.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      decompress(data, fin, callback) {
        zlibLimiter.add((done) => {
          this._decompress(data, fin, (err, result) => {
            done();
            callback(err, result);
          });
        });
      }
      /**
       * Compress data. Concurrency limited.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      compress(data, fin, callback) {
        zlibLimiter.add((done) => {
          this._compress(data, fin, (err, result) => {
            done();
            callback(err, result);
          });
        });
      }
      /**
       * Decompress data.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _decompress(data, fin, callback) {
        const endpoint = this._isServer ? "client" : "server";
        if (!this._inflate) {
          const key2 = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key2] !== "number" ? zlib.Z_DEFAULT_WINDOWBITS : this.params[key2];
          this._inflate = zlib.createInflateRaw({
            ...this._options.zlibInflateOptions,
            windowBits
          });
          this._inflate[kPerMessageDeflate] = this;
          this._inflate[kTotalLength] = 0;
          this._inflate[kBuffers] = [];
          this._inflate.on("error", inflateOnError);
          this._inflate.on("data", inflateOnData);
        }
        this._inflate[kCallback] = callback;
        this._inflate.write(data);
        if (fin) this._inflate.write(TRAILER);
        this._inflate.flush(() => {
          const err = this._inflate[kError];
          if (err) {
            this._inflate.close();
            this._inflate = null;
            callback(err);
            return;
          }
          const concat = fin ? bufferUtil.concat : bufferUtil.concatSlow;
          const data2 = concat(this._inflate[kBuffers], this._inflate[kTotalLength]);
          if (this._inflate._readableState.endEmitted) {
            this._inflate.close();
            this._inflate = null;
          } else {
            this._inflate[kTotalLength] = 0;
            this._inflate[kBuffers] = [];
            if (fin && this.params[`${endpoint}_no_context_takeover`]) {
              this._inflate.reset();
            }
          }
          callback(null, data2);
        });
      }
      /**
       * Compress data.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _compress(data, fin, callback) {
        const endpoint = this._isServer ? "server" : "client";
        if (!this._deflate) {
          const key2 = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key2] !== "number" ? zlib.Z_DEFAULT_WINDOWBITS : this.params[key2];
          this._deflate = zlib.createDeflateRaw({
            ...this._options.zlibDeflateOptions,
            windowBits
          });
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          this._deflate.on("data", deflateOnData);
        }
        this._deflate[kCallback] = callback;
        this._deflate.write(data);
        this._deflate.flush(zlib.Z_SYNC_FLUSH, () => {
          if (!this._deflate) {
            return;
          }
          let data2 = bufferUtil.concat(
            this._deflate[kBuffers],
            this._deflate[kTotalLength]
          );
          if (fin) {
            data2 = new FastBuffer(data2.buffer, data2.byteOffset, data2.length - 4);
          }
          this._deflate[kCallback] = null;
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          if (fin && this.params[`${endpoint}_no_context_takeover`]) {
            this._deflate.reset();
          }
          callback(null, data2);
        });
      }
    };
    module2.exports = PerMessageDeflate2;
    function deflateOnData(chunk) {
      this[kBuffers].push(chunk);
      this[kTotalLength] += chunk.length;
    }
    function inflateOnData(chunk) {
      this[kTotalLength] += chunk.length;
      if (this[kPerMessageDeflate]._maxPayload < 1 || this[kTotalLength] <= this[kPerMessageDeflate]._maxPayload) {
        this[kBuffers].push(chunk);
        return;
      }
      this[kError] = new RangeError("Max payload size exceeded");
      this[kError].code = "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH";
      this[kError][kStatusCode] = 1009;
      this.removeListener("data", inflateOnData);
      this.reset();
    }
    function inflateOnError(err) {
      this[kPerMessageDeflate]._inflate = null;
      if (this[kError]) {
        this[kCallback](this[kError]);
        return;
      }
      err[kStatusCode] = 1007;
      this[kCallback](err);
    }
  }
});

// node_modules/ws/lib/validation.js
var require_validation = __commonJS({
  "node_modules/ws/lib/validation.js"(exports2, module2) {
    "use strict";
    var { isUtf8 } = require("buffer");
    var { hasBlob } = require_constants();
    var tokenChars = [
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 0 - 15
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 16 - 31
      0,
      1,
      0,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      1,
      1,
      0,
      1,
      1,
      0,
      // 32 - 47
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      0,
      0,
      0,
      // 48 - 63
      0,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 64 - 79
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      1,
      1,
      // 80 - 95
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 96 - 111
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      1,
      0,
      1,
      0
      // 112 - 127
    ];
    function isValidStatusCode(code2) {
      return code2 >= 1e3 && code2 <= 1014 && code2 !== 1004 && code2 !== 1005 && code2 !== 1006 || code2 >= 3e3 && code2 <= 4999;
    }
    function _isValidUTF8(buf) {
      const len = buf.length;
      let i = 0;
      while (i < len) {
        if ((buf[i] & 128) === 0) {
          i++;
        } else if ((buf[i] & 224) === 192) {
          if (i + 1 === len || (buf[i + 1] & 192) !== 128 || (buf[i] & 254) === 192) {
            return false;
          }
          i += 2;
        } else if ((buf[i] & 240) === 224) {
          if (i + 2 >= len || (buf[i + 1] & 192) !== 128 || (buf[i + 2] & 192) !== 128 || buf[i] === 224 && (buf[i + 1] & 224) === 128 || // Overlong
          buf[i] === 237 && (buf[i + 1] & 224) === 160) {
            return false;
          }
          i += 3;
        } else if ((buf[i] & 248) === 240) {
          if (i + 3 >= len || (buf[i + 1] & 192) !== 128 || (buf[i + 2] & 192) !== 128 || (buf[i + 3] & 192) !== 128 || buf[i] === 240 && (buf[i + 1] & 240) === 128 || // Overlong
          buf[i] === 244 && buf[i + 1] > 143 || buf[i] > 244) {
            return false;
          }
          i += 4;
        } else {
          return false;
        }
      }
      return true;
    }
    function isBlob(value) {
      return hasBlob && typeof value === "object" && typeof value.arrayBuffer === "function" && typeof value.type === "string" && typeof value.stream === "function" && (value[Symbol.toStringTag] === "Blob" || value[Symbol.toStringTag] === "File");
    }
    module2.exports = {
      isBlob,
      isValidStatusCode,
      isValidUTF8: _isValidUTF8,
      tokenChars
    };
    if (isUtf8) {
      module2.exports.isValidUTF8 = function(buf) {
        return buf.length < 24 ? _isValidUTF8(buf) : isUtf8(buf);
      };
    } else if (!process.env.WS_NO_UTF_8_VALIDATE) {
      try {
        const isValidUTF8 = require("utf-8-validate");
        module2.exports.isValidUTF8 = function(buf) {
          return buf.length < 32 ? _isValidUTF8(buf) : isValidUTF8(buf);
        };
      } catch (e) {
      }
    }
  }
});

// node_modules/ws/lib/receiver.js
var require_receiver = __commonJS({
  "node_modules/ws/lib/receiver.js"(exports2, module2) {
    "use strict";
    var { Writable } = require("stream");
    var PerMessageDeflate2 = require_permessage_deflate();
    var {
      BINARY_TYPES,
      EMPTY_BUFFER,
      kStatusCode,
      kWebSocket
    } = require_constants();
    var { concat, toArrayBuffer, unmask } = require_buffer_util();
    var { isValidStatusCode, isValidUTF8 } = require_validation();
    var FastBuffer = Buffer[Symbol.species];
    var GET_INFO = 0;
    var GET_PAYLOAD_LENGTH_16 = 1;
    var GET_PAYLOAD_LENGTH_64 = 2;
    var GET_MASK = 3;
    var GET_DATA = 4;
    var INFLATING = 5;
    var DEFER_EVENT = 6;
    var Receiver2 = class extends Writable {
      /**
       * Creates a Receiver instance.
       *
       * @param {Object} [options] Options object
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {String} [options.binaryType=nodebuffer] The type for binary data
       * @param {Object} [options.extensions] An object containing the negotiated
       *     extensions
       * @param {Boolean} [options.isServer=false] Specifies whether to operate in
       *     client or server mode
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       */
      constructor(options = {}) {
        super();
        this._allowSynchronousEvents = options.allowSynchronousEvents !== void 0 ? options.allowSynchronousEvents : true;
        this._binaryType = options.binaryType || BINARY_TYPES[0];
        this._extensions = options.extensions || {};
        this._isServer = !!options.isServer;
        this._maxBufferedChunks = options.maxBufferedChunks | 0;
        this._maxFragments = options.maxFragments | 0;
        this._maxPayload = options.maxPayload | 0;
        this._skipUTF8Validation = !!options.skipUTF8Validation;
        this[kWebSocket] = void 0;
        this._bufferedBytes = 0;
        this._buffers = [];
        this._compressed = false;
        this._payloadLength = 0;
        this._mask = void 0;
        this._fragmented = 0;
        this._masked = false;
        this._fin = false;
        this._opcode = 0;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._numFragments = 0;
        this._fragments = [];
        this._errored = false;
        this._loop = false;
        this._state = GET_INFO;
      }
      /**
       * Implements `Writable.prototype._write()`.
       *
       * @param {Buffer} chunk The chunk of data to write
       * @param {String} encoding The character encoding of `chunk`
       * @param {Function} cb Callback
       * @private
       */
      _write(chunk, encoding, cb) {
        if (this._errored || this._opcode === 8 && this._state === GET_INFO) {
          cb();
          return;
        }
        if (this._maxBufferedChunks > 0 && this._buffers.length >= this._maxBufferedChunks) {
          cb(
            this.createError(
              RangeError,
              "Too many buffered chunks",
              false,
              1008,
              "WS_ERR_TOO_MANY_BUFFERED_PARTS"
            )
          );
          return;
        }
        this._bufferedBytes += chunk.length;
        this._buffers.push(chunk);
        this.startLoop(cb);
      }
      /**
       * Consumes `n` bytes from the buffered data.
       *
       * @param {Number} n The number of bytes to consume
       * @return {Buffer} The consumed bytes
       * @private
       */
      consume(n2) {
        this._bufferedBytes -= n2;
        if (n2 === this._buffers[0].length) {
          const buf = this._buffers.shift();
          if (!this._fin && !this._compressed && this._state === GET_DATA && buf.length !== buf.buffer.byteLength) {
            const dst2 = Buffer.allocUnsafeSlow(n2);
            dst2.set(buf);
            return dst2;
          }
          return buf;
        }
        if (n2 < this._buffers[0].length) {
          const buf = this._buffers[0];
          this._buffers[0] = new FastBuffer(
            buf.buffer,
            buf.byteOffset + n2,
            buf.length - n2
          );
          if (!this._fin && !this._compressed && this._state === GET_DATA) {
            const dst2 = Buffer.allocUnsafeSlow(n2);
            dst2.set(new Uint8Array(buf.buffer, buf.byteOffset, n2));
            return dst2;
          }
          return new FastBuffer(buf.buffer, buf.byteOffset, n2);
        }
        let dst;
        if (!this._fin && !this._compressed && this._state === GET_DATA) {
          dst = Buffer.allocUnsafeSlow(n2);
        } else {
          dst = Buffer.allocUnsafe(n2);
        }
        do {
          const buf = this._buffers[0];
          const offset = dst.length - n2;
          if (n2 >= buf.length) {
            dst.set(this._buffers.shift(), offset);
          } else {
            dst.set(new Uint8Array(buf.buffer, buf.byteOffset, n2), offset);
            this._buffers[0] = new FastBuffer(
              buf.buffer,
              buf.byteOffset + n2,
              buf.length - n2
            );
          }
          n2 -= buf.length;
        } while (n2 > 0);
        return dst;
      }
      /**
       * Starts the parsing loop.
       *
       * @param {Function} cb Callback
       * @private
       */
      startLoop(cb) {
        this._loop = true;
        do {
          switch (this._state) {
            case GET_INFO:
              this.getInfo(cb);
              break;
            case GET_PAYLOAD_LENGTH_16:
              this.getPayloadLength16(cb);
              break;
            case GET_PAYLOAD_LENGTH_64:
              this.getPayloadLength64(cb);
              break;
            case GET_MASK:
              this.getMask();
              break;
            case GET_DATA:
              this.getData(cb);
              break;
            case INFLATING:
            case DEFER_EVENT:
              this._loop = false;
              return;
          }
        } while (this._loop);
        if (!this._errored) cb();
      }
      /**
       * Reads the first two bytes of a frame.
       *
       * @param {Function} cb Callback
       * @private
       */
      getInfo(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        let buf = this._buffers[0];
        if (buf.length > 2) {
          this._bufferedBytes -= 2;
          this._buffers[0] = new FastBuffer(
            buf.buffer,
            buf.byteOffset + 2,
            buf.length - 2
          );
        } else {
          buf = this.consume(2);
        }
        if ((buf[0] & 48) !== 0) {
          const error = this.createError(
            RangeError,
            "RSV2 and RSV3 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_2_3"
          );
          cb(error);
          return;
        }
        const compressed = (buf[0] & 64) === 64;
        if (compressed && !this._extensions[PerMessageDeflate2.extensionName]) {
          const error = this.createError(
            RangeError,
            "RSV1 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_1"
          );
          cb(error);
          return;
        }
        this._fin = (buf[0] & 128) === 128;
        this._opcode = buf[0] & 15;
        this._payloadLength = buf[1] & 127;
        if (this._opcode === 0) {
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (!this._fragmented) {
            const error = this.createError(
              RangeError,
              "invalid opcode 0",
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._opcode = this._fragmented;
        } else if (this._opcode === 1 || this._opcode === 2) {
          if (this._fragmented) {
            const error = this.createError(
              RangeError,
              `invalid opcode ${this._opcode}`,
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._compressed = compressed;
        } else if (this._opcode > 7 && this._opcode < 11) {
          if (!this._fin) {
            const error = this.createError(
              RangeError,
              "FIN must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_FIN"
            );
            cb(error);
            return;
          }
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (this._payloadLength > 125 || this._opcode === 8 && this._payloadLength === 1) {
            const error = this.createError(
              RangeError,
              `invalid payload length ${this._payloadLength}`,
              true,
              1002,
              "WS_ERR_INVALID_CONTROL_PAYLOAD_LENGTH"
            );
            cb(error);
            return;
          }
        } else {
          const error = this.createError(
            RangeError,
            `invalid opcode ${this._opcode}`,
            true,
            1002,
            "WS_ERR_INVALID_OPCODE"
          );
          cb(error);
          return;
        }
        if (!this._fin && !this._fragmented) this._fragmented = this._opcode;
        this._masked = (buf[1] & 128) === 128;
        if (this._isServer) {
          if (!this._masked) {
            const error = this.createError(
              RangeError,
              "MASK must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_MASK"
            );
            cb(error);
            return;
          }
        } else if (this._masked) {
          const error = this.createError(
            RangeError,
            "MASK must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_MASK"
          );
          cb(error);
          return;
        }
        if (this._payloadLength === 126) this._state = GET_PAYLOAD_LENGTH_16;
        else if (this._payloadLength === 127) this._state = GET_PAYLOAD_LENGTH_64;
        else this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+16).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength16(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        this._payloadLength = this.consume(2).readUInt16BE(0);
        this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+64).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength64(cb) {
        if (this._bufferedBytes < 8) {
          this._loop = false;
          return;
        }
        const buf = this.consume(8);
        const num2 = buf.readUInt32BE(0);
        if (num2 > Math.pow(2, 53 - 32) - 1) {
          const error = this.createError(
            RangeError,
            "Unsupported WebSocket frame: payload length > 2^53 - 1",
            false,
            1009,
            "WS_ERR_UNSUPPORTED_DATA_PAYLOAD_LENGTH"
          );
          cb(error);
          return;
        }
        this._payloadLength = num2 * Math.pow(2, 32) + buf.readUInt32BE(4);
        this.haveLength(cb);
      }
      /**
       * Payload length has been read.
       *
       * @param {Function} cb Callback
       * @private
       */
      haveLength(cb) {
        if (this._payloadLength && this._opcode < 8) {
          this._totalPayloadLength += this._payloadLength;
          if (this._totalPayloadLength > this._maxPayload && this._maxPayload > 0) {
            const error = this.createError(
              RangeError,
              "Max payload size exceeded",
              false,
              1009,
              "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
            );
            cb(error);
            return;
          }
        }
        if (this._masked) this._state = GET_MASK;
        else this._state = GET_DATA;
      }
      /**
       * Reads mask bytes.
       *
       * @private
       */
      getMask() {
        if (this._bufferedBytes < 4) {
          this._loop = false;
          return;
        }
        this._mask = this.consume(4);
        this._state = GET_DATA;
      }
      /**
       * Reads data bytes.
       *
       * @param {Function} cb Callback
       * @private
       */
      getData(cb) {
        let data = EMPTY_BUFFER;
        if (this._payloadLength) {
          if (this._bufferedBytes < this._payloadLength) {
            this._loop = false;
            return;
          }
          data = this.consume(this._payloadLength);
          if (this._masked && (this._mask[0] | this._mask[1] | this._mask[2] | this._mask[3]) !== 0) {
            unmask(data, this._mask);
          }
        }
        this._mask = void 0;
        if (this._opcode > 7) {
          this.controlMessage(data, cb);
          return;
        }
        if (this._maxFragments > 0 && ++this._numFragments > this._maxFragments) {
          const error = this.createError(
            RangeError,
            "Too many message fragments",
            false,
            1008,
            "WS_ERR_TOO_MANY_BUFFERED_PARTS"
          );
          cb(error);
          return;
        }
        if (this._compressed) {
          this._state = INFLATING;
          this.decompress(data, cb);
          return;
        }
        if (data.length) {
          this._messageLength = this._totalPayloadLength;
          this._fragments.push(data);
        }
        this.dataMessage(cb);
      }
      /**
       * Decompresses data.
       *
       * @param {Buffer} data Compressed data
       * @param {Function} cb Callback
       * @private
       */
      decompress(data, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        perMessageDeflate.decompress(data, this._fin, (err, buf) => {
          if (err) return cb(err);
          if (buf.length) {
            this._messageLength += buf.length;
            if (this._messageLength > this._maxPayload && this._maxPayload > 0) {
              const error = this.createError(
                RangeError,
                "Max payload size exceeded",
                false,
                1009,
                "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
              );
              cb(error);
              return;
            }
            this._fragments.push(buf);
          }
          this.dataMessage(cb);
          if (this._state === GET_INFO) this.startLoop(cb);
        });
      }
      /**
       * Handles a data message.
       *
       * @param {Function} cb Callback
       * @private
       */
      dataMessage(cb) {
        if (!this._fin) {
          this._state = GET_INFO;
          return;
        }
        const messageLength = this._messageLength;
        const fragments = this._fragments;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._fragmented = 0;
        this._numFragments = 0;
        this._fragments = [];
        if (this._opcode === 2) {
          let data;
          if (this._binaryType === "nodebuffer") {
            data = concat(fragments, messageLength);
          } else if (this._binaryType === "arraybuffer") {
            data = toArrayBuffer(concat(fragments, messageLength));
          } else if (this._binaryType === "blob") {
            data = new Blob(fragments);
          } else {
            data = fragments;
          }
          if (this._allowSynchronousEvents) {
            this.emit("message", data, true);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", data, true);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        } else {
          const buf = concat(fragments, messageLength);
          if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
            const error = this.createError(
              Error,
              "invalid UTF-8 sequence",
              true,
              1007,
              "WS_ERR_INVALID_UTF8"
            );
            cb(error);
            return;
          }
          if (this._state === INFLATING || this._allowSynchronousEvents) {
            this.emit("message", buf, false);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", buf, false);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        }
      }
      /**
       * Handles a control message.
       *
       * @param {Buffer} data Data to handle
       * @return {(Error|RangeError|undefined)} A possible error
       * @private
       */
      controlMessage(data, cb) {
        if (this._opcode === 8) {
          if (data.length === 0) {
            this._loop = false;
            this.emit("conclude", 1005, EMPTY_BUFFER);
            this.end();
          } else {
            const code2 = data.readUInt16BE(0);
            if (!isValidStatusCode(code2)) {
              const error = this.createError(
                RangeError,
                `invalid status code ${code2}`,
                true,
                1002,
                "WS_ERR_INVALID_CLOSE_CODE"
              );
              cb(error);
              return;
            }
            const buf = new FastBuffer(
              data.buffer,
              data.byteOffset + 2,
              data.length - 2
            );
            if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
              const error = this.createError(
                Error,
                "invalid UTF-8 sequence",
                true,
                1007,
                "WS_ERR_INVALID_UTF8"
              );
              cb(error);
              return;
            }
            this._loop = false;
            this.emit("conclude", code2, buf);
            this.end();
          }
          this._state = GET_INFO;
          return;
        }
        if (this._allowSynchronousEvents) {
          this.emit(this._opcode === 9 ? "ping" : "pong", data);
          this._state = GET_INFO;
        } else {
          this._state = DEFER_EVENT;
          setImmediate(() => {
            this.emit(this._opcode === 9 ? "ping" : "pong", data);
            this._state = GET_INFO;
            this.startLoop(cb);
          });
        }
      }
      /**
       * Builds an error object.
       *
       * @param {function(new:Error|RangeError)} ErrorCtor The error constructor
       * @param {String} message The error message
       * @param {Boolean} prefix Specifies whether or not to add a default prefix to
       *     `message`
       * @param {Number} statusCode The status code
       * @param {String} errorCode The exposed error code
       * @return {(Error|RangeError)} The error
       * @private
       */
      createError(ErrorCtor, message, prefix, statusCode, errorCode) {
        this._loop = false;
        this._errored = true;
        const err = new ErrorCtor(
          prefix ? `Invalid WebSocket frame: ${message}` : message
        );
        Error.captureStackTrace(err, this.createError);
        err.code = errorCode;
        err[kStatusCode] = statusCode;
        return err;
      }
    };
    module2.exports = Receiver2;
  }
});

// node_modules/ws/lib/sender.js
var require_sender = __commonJS({
  "node_modules/ws/lib/sender.js"(exports2, module2) {
    "use strict";
    var { Duplex } = require("stream");
    var { randomFillSync } = require("crypto");
    var {
      types: { isUint8Array }
    } = require("util");
    var PerMessageDeflate2 = require_permessage_deflate();
    var { EMPTY_BUFFER, kWebSocket, NOOP } = require_constants();
    var { isBlob, isValidStatusCode } = require_validation();
    var { mask: applyMask, toBuffer } = require_buffer_util();
    var kByteLength = /* @__PURE__ */ Symbol("kByteLength");
    var maskBuffer = Buffer.alloc(4);
    var RANDOM_POOL_SIZE = 8 * 1024;
    var randomPool;
    var randomPoolPointer = RANDOM_POOL_SIZE;
    var DEFAULT = 0;
    var DEFLATING = 1;
    var GET_BLOB_DATA = 2;
    var Sender2 = class _Sender {
      /**
       * Creates a Sender instance.
       *
       * @param {Duplex} socket The connection socket
       * @param {Object} [extensions] An object containing the negotiated extensions
       * @param {Function} [generateMask] The function used to generate the masking
       *     key
       */
      constructor(socket, extensions, generateMask) {
        this._extensions = extensions || {};
        if (generateMask) {
          this._generateMask = generateMask;
          this._maskBuffer = Buffer.alloc(4);
        }
        this._socket = socket;
        this._firstFragment = true;
        this._compress = false;
        this._bufferedBytes = 0;
        this._queue = [];
        this._state = DEFAULT;
        this.onerror = NOOP;
        this[kWebSocket] = void 0;
      }
      /**
       * Frames a piece of data according to the HyBi WebSocket protocol.
       *
       * @param {(Buffer|String)} data The data to frame
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @return {(Buffer|String)[]} The framed data
       * @public
       */
      static frame(data, options) {
        let mask;
        let merge = false;
        let offset = 2;
        let skipMasking = false;
        if (options.mask) {
          mask = options.maskBuffer || maskBuffer;
          if (options.generateMask) {
            options.generateMask(mask);
          } else {
            if (randomPoolPointer === RANDOM_POOL_SIZE) {
              if (randomPool === void 0) {
                randomPool = Buffer.alloc(RANDOM_POOL_SIZE);
              }
              randomFillSync(randomPool, 0, RANDOM_POOL_SIZE);
              randomPoolPointer = 0;
            }
            mask[0] = randomPool[randomPoolPointer++];
            mask[1] = randomPool[randomPoolPointer++];
            mask[2] = randomPool[randomPoolPointer++];
            mask[3] = randomPool[randomPoolPointer++];
          }
          skipMasking = (mask[0] | mask[1] | mask[2] | mask[3]) === 0;
          offset = 6;
        }
        let dataLength;
        if (typeof data === "string") {
          if ((!options.mask || skipMasking) && options[kByteLength] !== void 0) {
            dataLength = options[kByteLength];
          } else {
            data = Buffer.from(data);
            dataLength = data.length;
          }
        } else {
          dataLength = data.length;
          merge = options.mask && options.readOnly && !skipMasking;
        }
        let payloadLength = dataLength;
        if (dataLength >= 65536) {
          offset += 8;
          payloadLength = 127;
        } else if (dataLength > 125) {
          offset += 2;
          payloadLength = 126;
        }
        const target = Buffer.allocUnsafe(merge ? dataLength + offset : offset);
        target[0] = options.fin ? options.opcode | 128 : options.opcode;
        if (options.rsv1) target[0] |= 64;
        target[1] = payloadLength;
        if (payloadLength === 126) {
          target.writeUInt16BE(dataLength, 2);
        } else if (payloadLength === 127) {
          target[2] = target[3] = 0;
          target.writeUIntBE(dataLength, 4, 6);
        }
        if (!options.mask) {
          return dataLength ? [target, data] : [target];
        }
        target[1] |= 128;
        target[offset - 4] = mask[0];
        target[offset - 3] = mask[1];
        target[offset - 2] = mask[2];
        target[offset - 1] = mask[3];
        if (!dataLength) return [target];
        if (skipMasking) return [target, data];
        if (merge) {
          applyMask(data, mask, target, offset, dataLength);
          return [target];
        }
        applyMask(data, mask, data, 0, dataLength);
        return [target, data];
      }
      /**
       * Sends a close message to the other peer.
       *
       * @param {Number} [code] The status code component of the body
       * @param {(String|Buffer)} [data] The message component of the body
       * @param {Boolean} [mask=false] Specifies whether or not to mask the message
       * @param {Function} [cb] Callback
       * @public
       */
      close(code2, data, mask, cb) {
        let buf;
        if (code2 === void 0) {
          buf = EMPTY_BUFFER;
        } else if (typeof code2 !== "number" || !isValidStatusCode(code2)) {
          throw new TypeError("First argument must be a valid error code number");
        } else if (data === void 0 || !data.length) {
          buf = Buffer.allocUnsafe(2);
          buf.writeUInt16BE(code2, 0);
        } else {
          const length = Buffer.byteLength(data);
          if (length > 123) {
            throw new RangeError("The message must not be greater than 123 bytes");
          }
          buf = Buffer.allocUnsafe(2 + length);
          buf.writeUInt16BE(code2, 0);
          if (typeof data === "string") {
            buf.write(data, 2);
          } else if (isUint8Array(data)) {
            buf.set(data, 2);
          } else {
            throw new TypeError("Second argument must be a string or a Uint8Array");
          }
        }
        const options = {
          [kByteLength]: buf.length,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 8,
          readOnly: false,
          rsv1: false
        };
        if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, buf, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(buf, options), cb);
        }
      }
      /**
       * Sends a ping message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      ping(data, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 9,
          readOnly,
          rsv1: false
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, false, options, cb]);
          } else {
            this.getBlobData(data, false, options, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(data, options), cb);
        }
      }
      /**
       * Sends a pong message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      pong(data, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 10,
          readOnly,
          rsv1: false
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, false, options, cb]);
          } else {
            this.getBlobData(data, false, options, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(data, options), cb);
        }
      }
      /**
       * Sends a data message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Object} options Options object
       * @param {Boolean} [options.binary=false] Specifies whether `data` is binary
       *     or text
       * @param {Boolean} [options.compress=false] Specifies whether or not to
       *     compress `data`
       * @param {Boolean} [options.fin=false] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Function} [cb] Callback
       * @public
       */
      send(data, options, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        let opcode = options.binary ? 2 : 1;
        let rsv1 = options.compress;
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (this._firstFragment) {
          this._firstFragment = false;
          if (rsv1 && perMessageDeflate && perMessageDeflate.params[perMessageDeflate._isServer ? "server_no_context_takeover" : "client_no_context_takeover"]) {
            rsv1 = byteLength >= perMessageDeflate._threshold;
          }
          this._compress = rsv1;
        } else {
          rsv1 = false;
          opcode = 0;
        }
        if (options.fin) this._firstFragment = true;
        const opts = {
          [kByteLength]: byteLength,
          fin: options.fin,
          generateMask: this._generateMask,
          mask: options.mask,
          maskBuffer: this._maskBuffer,
          opcode,
          readOnly,
          rsv1
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, this._compress, opts, cb]);
          } else {
            this.getBlobData(data, this._compress, opts, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, this._compress, opts, cb]);
        } else {
          this.dispatch(data, this._compress, opts, cb);
        }
      }
      /**
       * Gets the contents of a blob as binary data.
       *
       * @param {Blob} blob The blob
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     the data
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      getBlobData(blob, compress, options, cb) {
        this._bufferedBytes += options[kByteLength];
        this._state = GET_BLOB_DATA;
        blob.arrayBuffer().then((arrayBuffer) => {
          if (this._socket.destroyed) {
            const err = new Error(
              "The socket was closed while the blob was being read"
            );
            process.nextTick(callCallbacks, this, err, cb);
            return;
          }
          this._bufferedBytes -= options[kByteLength];
          const data = toBuffer(arrayBuffer);
          if (!compress) {
            this._state = DEFAULT;
            this.sendFrame(_Sender.frame(data, options), cb);
            this.dequeue();
          } else {
            this.dispatch(data, compress, options, cb);
          }
        }).catch((err) => {
          process.nextTick(onError, this, err, cb);
        });
      }
      /**
       * Dispatches a message.
       *
       * @param {(Buffer|String)} data The message to send
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     `data`
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      dispatch(data, compress, options, cb) {
        if (!compress) {
          this.sendFrame(_Sender.frame(data, options), cb);
          return;
        }
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        this._bufferedBytes += options[kByteLength];
        this._state = DEFLATING;
        perMessageDeflate.compress(data, options.fin, (_, buf) => {
          if (this._socket.destroyed) {
            const err = new Error(
              "The socket was closed while data was being compressed"
            );
            callCallbacks(this, err, cb);
            return;
          }
          this._bufferedBytes -= options[kByteLength];
          this._state = DEFAULT;
          options.readOnly = false;
          this.sendFrame(_Sender.frame(buf, options), cb);
          this.dequeue();
        });
      }
      /**
       * Executes queued send operations.
       *
       * @private
       */
      dequeue() {
        while (this._state === DEFAULT && this._queue.length) {
          const params = this._queue.shift();
          this._bufferedBytes -= params[3][kByteLength];
          Reflect.apply(params[0], this, params.slice(1));
        }
      }
      /**
       * Enqueues a send operation.
       *
       * @param {Array} params Send operation parameters.
       * @private
       */
      enqueue(params) {
        this._bufferedBytes += params[3][kByteLength];
        this._queue.push(params);
      }
      /**
       * Sends a frame.
       *
       * @param {(Buffer | String)[]} list The frame to send
       * @param {Function} [cb] Callback
       * @private
       */
      sendFrame(list, cb) {
        if (list.length === 2) {
          this._socket.cork();
          this._socket.write(list[0]);
          this._socket.write(list[1], cb);
          this._socket.uncork();
        } else {
          this._socket.write(list[0], cb);
        }
      }
    };
    module2.exports = Sender2;
    function callCallbacks(sender, err, cb) {
      if (typeof cb === "function") cb(err);
      for (let i = 0; i < sender._queue.length; i++) {
        const params = sender._queue[i];
        const callback = params[params.length - 1];
        if (typeof callback === "function") callback(err);
      }
    }
    function onError(sender, err, cb) {
      callCallbacks(sender, err, cb);
      sender.onerror(err);
    }
  }
});

// node_modules/ws/lib/event-target.js
var require_event_target = __commonJS({
  "node_modules/ws/lib/event-target.js"(exports2, module2) {
    "use strict";
    var { kForOnEventAttribute, kListener } = require_constants();
    var kCode = /* @__PURE__ */ Symbol("kCode");
    var kData = /* @__PURE__ */ Symbol("kData");
    var kError = /* @__PURE__ */ Symbol("kError");
    var kMessage = /* @__PURE__ */ Symbol("kMessage");
    var kReason = /* @__PURE__ */ Symbol("kReason");
    var kTarget = /* @__PURE__ */ Symbol("kTarget");
    var kType = /* @__PURE__ */ Symbol("kType");
    var kWasClean = /* @__PURE__ */ Symbol("kWasClean");
    var Event = class {
      /**
       * Create a new `Event`.
       *
       * @param {String} type The name of the event
       * @throws {TypeError} If the `type` argument is not specified
       */
      constructor(type) {
        this[kTarget] = null;
        this[kType] = type;
      }
      /**
       * @type {*}
       */
      get target() {
        return this[kTarget];
      }
      /**
       * @type {String}
       */
      get type() {
        return this[kType];
      }
    };
    Object.defineProperty(Event.prototype, "target", { enumerable: true });
    Object.defineProperty(Event.prototype, "type", { enumerable: true });
    var CloseEvent = class extends Event {
      /**
       * Create a new `CloseEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {Number} [options.code=0] The status code explaining why the
       *     connection was closed
       * @param {String} [options.reason=''] A human-readable string explaining why
       *     the connection was closed
       * @param {Boolean} [options.wasClean=false] Indicates whether or not the
       *     connection was cleanly closed
       */
      constructor(type, options = {}) {
        super(type);
        this[kCode] = options.code === void 0 ? 0 : options.code;
        this[kReason] = options.reason === void 0 ? "" : options.reason;
        this[kWasClean] = options.wasClean === void 0 ? false : options.wasClean;
      }
      /**
       * @type {Number}
       */
      get code() {
        return this[kCode];
      }
      /**
       * @type {String}
       */
      get reason() {
        return this[kReason];
      }
      /**
       * @type {Boolean}
       */
      get wasClean() {
        return this[kWasClean];
      }
    };
    Object.defineProperty(CloseEvent.prototype, "code", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "reason", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "wasClean", { enumerable: true });
    var ErrorEvent = class extends Event {
      /**
       * Create a new `ErrorEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.error=null] The error that generated this event
       * @param {String} [options.message=''] The error message
       */
      constructor(type, options = {}) {
        super(type);
        this[kError] = options.error === void 0 ? null : options.error;
        this[kMessage] = options.message === void 0 ? "" : options.message;
      }
      /**
       * @type {*}
       */
      get error() {
        return this[kError];
      }
      /**
       * @type {String}
       */
      get message() {
        return this[kMessage];
      }
    };
    Object.defineProperty(ErrorEvent.prototype, "error", { enumerable: true });
    Object.defineProperty(ErrorEvent.prototype, "message", { enumerable: true });
    var MessageEvent = class extends Event {
      /**
       * Create a new `MessageEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.data=null] The message content
       */
      constructor(type, options = {}) {
        super(type);
        this[kData] = options.data === void 0 ? null : options.data;
      }
      /**
       * @type {*}
       */
      get data() {
        return this[kData];
      }
    };
    Object.defineProperty(MessageEvent.prototype, "data", { enumerable: true });
    var EventTarget = {
      /**
       * Register an event listener.
       *
       * @param {String} type A string representing the event type to listen for
       * @param {(Function|Object)} handler The listener to add
       * @param {Object} [options] An options object specifies characteristics about
       *     the event listener
       * @param {Boolean} [options.once=false] A `Boolean` indicating that the
       *     listener should be invoked at most once after being added. If `true`,
       *     the listener would be automatically removed when invoked.
       * @public
       */
      addEventListener(type, handler, options = {}) {
        for (const listener of this.listeners(type)) {
          if (!options[kForOnEventAttribute] && listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            return;
          }
        }
        let wrapper;
        if (type === "message") {
          wrapper = function onMessage(data, isBinary) {
            const event = new MessageEvent("message", {
              data: isBinary ? data : data.toString()
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "close") {
          wrapper = function onClose(code2, message) {
            const event = new CloseEvent("close", {
              code: code2,
              reason: message.toString(),
              wasClean: this._closeFrameReceived && this._closeFrameSent
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "error") {
          wrapper = function onError(error) {
            const event = new ErrorEvent("error", {
              error,
              message: error.message
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "open") {
          wrapper = function onOpen() {
            const event = new Event("open");
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else {
          return;
        }
        wrapper[kForOnEventAttribute] = !!options[kForOnEventAttribute];
        wrapper[kListener] = handler;
        if (options.once) {
          this.once(type, wrapper);
        } else {
          this.on(type, wrapper);
        }
      },
      /**
       * Remove an event listener.
       *
       * @param {String} type A string representing the event type to remove
       * @param {(Function|Object)} handler The listener to remove
       * @public
       */
      removeEventListener(type, handler) {
        for (const listener of this.listeners(type)) {
          if (listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            this.removeListener(type, listener);
            break;
          }
        }
      }
    };
    module2.exports = {
      CloseEvent,
      ErrorEvent,
      Event,
      EventTarget,
      MessageEvent
    };
    function callListener(listener, thisArg, event) {
      if (typeof listener === "object" && listener.handleEvent) {
        listener.handleEvent.call(listener, event);
      } else {
        listener.call(thisArg, event);
      }
    }
  }
});

// node_modules/ws/lib/extension.js
var require_extension = __commonJS({
  "node_modules/ws/lib/extension.js"(exports2, module2) {
    "use strict";
    var { tokenChars } = require_validation();
    function push(dest, name, elem) {
      if (dest[name] === void 0) dest[name] = [elem];
      else dest[name].push(elem);
    }
    function parse(header) {
      const offers = /* @__PURE__ */ Object.create(null);
      let params = /* @__PURE__ */ Object.create(null);
      let mustUnescape = false;
      let isEscaping = false;
      let inQuotes = false;
      let extensionName;
      let paramName;
      let start = -1;
      let code2 = -1;
      let end = -1;
      let i = 0;
      for (; i < header.length; i++) {
        code2 = header.charCodeAt(i);
        if (extensionName === void 0) {
          if (end === -1 && tokenChars[code2] === 1) {
            if (start === -1) start = i;
          } else if (i !== 0 && (code2 === 32 || code2 === 9)) {
            if (end === -1 && start !== -1) end = i;
          } else if (code2 === 59 || code2 === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            const name = header.slice(start, end);
            if (code2 === 44) {
              push(offers, name, params);
              params = /* @__PURE__ */ Object.create(null);
            } else {
              extensionName = name;
            }
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        } else if (paramName === void 0) {
          if (end === -1 && tokenChars[code2] === 1) {
            if (start === -1) start = i;
          } else if (code2 === 32 || code2 === 9) {
            if (end === -1 && start !== -1) end = i;
          } else if (code2 === 59 || code2 === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            push(params, header.slice(start, end), true);
            if (code2 === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            start = end = -1;
          } else if (code2 === 61 && start !== -1 && end === -1) {
            paramName = header.slice(start, i);
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        } else {
          if (isEscaping) {
            if (tokenChars[code2] !== 1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (start === -1) start = i;
            else if (!mustUnescape) mustUnescape = true;
            isEscaping = false;
          } else if (inQuotes) {
            if (tokenChars[code2] === 1) {
              if (start === -1) start = i;
            } else if (code2 === 34 && start !== -1) {
              inQuotes = false;
              end = i;
            } else if (code2 === 92) {
              isEscaping = true;
            } else {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
          } else if (code2 === 34 && header.charCodeAt(i - 1) === 61) {
            inQuotes = true;
          } else if (end === -1 && tokenChars[code2] === 1) {
            if (start === -1) start = i;
          } else if (start !== -1 && (code2 === 32 || code2 === 9)) {
            if (end === -1) end = i;
          } else if (code2 === 59 || code2 === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            let value = header.slice(start, end);
            if (mustUnescape) {
              value = value.replace(/\\/g, "");
              mustUnescape = false;
            }
            push(params, paramName, value);
            if (code2 === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            paramName = void 0;
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        }
      }
      if (start === -1 || inQuotes || code2 === 32 || code2 === 9) {
        throw new SyntaxError("Unexpected end of input");
      }
      if (end === -1) end = i;
      const token = header.slice(start, end);
      if (extensionName === void 0) {
        push(offers, token, params);
      } else {
        if (paramName === void 0) {
          push(params, token, true);
        } else if (mustUnescape) {
          push(params, paramName, token.replace(/\\/g, ""));
        } else {
          push(params, paramName, token);
        }
        push(offers, extensionName, params);
      }
      return offers;
    }
    function format(extensions) {
      return Object.keys(extensions).map((extension2) => {
        let configurations = extensions[extension2];
        if (!Array.isArray(configurations)) configurations = [configurations];
        return configurations.map((params) => {
          return [extension2].concat(
            Object.keys(params).map((k) => {
              let values = params[k];
              if (!Array.isArray(values)) values = [values];
              return values.map((v) => v === true ? k : `${k}=${v}`).join("; ");
            })
          ).join("; ");
        }).join(", ");
      }).join(", ");
    }
    module2.exports = { format, parse };
  }
});

// node_modules/ws/lib/websocket.js
var require_websocket = __commonJS({
  "node_modules/ws/lib/websocket.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events");
    var https = require("https");
    var http2 = require("http");
    var net = require("net");
    var querystring = require("querystring");
    var tls = require("tls");
    var { randomBytes: randomBytes5, createHash: createHash4 } = require("crypto");
    var { Duplex, Readable } = require("stream");
    var { URL: URL2 } = require("url");
    var PerMessageDeflate2 = require_permessage_deflate();
    var Receiver2 = require_receiver();
    var Sender2 = require_sender();
    var { isBlob } = require_validation();
    var {
      BINARY_TYPES,
      CLOSE_TIMEOUT,
      EMPTY_BUFFER,
      GUID,
      kForOnEventAttribute,
      kListener,
      kStatusCode,
      kWebSocket,
      NOOP
    } = require_constants();
    var {
      EventTarget: { addEventListener, removeEventListener }
    } = require_event_target();
    var { format, parse } = require_extension();
    var { toBuffer } = require_buffer_util();
    var kAborted = /* @__PURE__ */ Symbol("kAborted");
    var protocolVersions = [8, 13];
    var readyStates = ["CONNECTING", "OPEN", "CLOSING", "CLOSED"];
    var subprotocolRegex = /^[!#$%&'*+\-.0-9A-Z^_`|a-z~]+$/;
    var WebSocket3 = class _WebSocket extends EventEmitter {
      /**
       * Create a new `WebSocket`.
       *
       * @param {(String|URL)} address The URL to which to connect
       * @param {(String|String[])} [protocols] The subprotocols
       * @param {Object} [options] Connection options
       */
      constructor(address, protocols, options) {
        super();
        this._binaryType = BINARY_TYPES[0];
        this._closeCode = 1006;
        this._closeFrameReceived = false;
        this._closeFrameSent = false;
        this._closeMessage = EMPTY_BUFFER;
        this._closeTimer = null;
        this._errorEmitted = false;
        this._extensions = {};
        this._paused = false;
        this._protocol = "";
        this._readyState = _WebSocket.CONNECTING;
        this._receiver = null;
        this._sender = null;
        this._socket = null;
        if (address !== null) {
          this._bufferedAmount = 0;
          this._isServer = false;
          this._redirects = 0;
          if (protocols === void 0) {
            if (!options || options.protocols === void 0) {
              protocols = [];
            } else if (Array.isArray(options.protocols)) {
              protocols = options.protocols;
            } else {
              protocols = [options.protocols];
            }
          } else if (!Array.isArray(protocols)) {
            if (typeof protocols === "object" && protocols !== null) {
              options = protocols;
              if (options.protocols === void 0) {
                protocols = [];
              } else if (Array.isArray(options.protocols)) {
                protocols = options.protocols;
              } else {
                protocols = [options.protocols];
              }
            } else {
              protocols = [protocols];
            }
          }
          options = initAsClient(this, address, protocols, options);
        } else {
          this._isServer = true;
        }
        if (options.autoPong) {
          this._autoPong = true;
          this._autoPongComplete = () => autoPongComplete(this);
          this._pendingAutoPongs = 0;
          this._maxPendingAutoPongs = options.maxPendingAutoPongs | 0;
        }
        this._closeTimeout = options.closeTimeout;
      }
      /**
       * For historical reasons, the custom "nodebuffer" type is used by the default
       * instead of "blob".
       *
       * @type {String}
       */
      get binaryType() {
        return this._binaryType;
      }
      set binaryType(type) {
        if (!BINARY_TYPES.includes(type)) return;
        this._binaryType = type;
        if (this._receiver) this._receiver._binaryType = type;
      }
      /**
       * @type {Number}
       */
      get bufferedAmount() {
        if (!this._socket) return this._bufferedAmount;
        return this._socket._writableState.length + this._sender._bufferedBytes;
      }
      /**
       * @type {String}
       */
      get extensions() {
        return Object.keys(this._extensions).join();
      }
      /**
       * @type {Boolean}
       */
      get isPaused() {
        return this._paused;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onclose() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onerror() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onopen() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onmessage() {
        return null;
      }
      /**
       * @type {String}
       */
      get protocol() {
        return this._protocol;
      }
      /**
       * @type {Number}
       */
      get readyState() {
        return this._readyState;
      }
      /**
       * @type {String}
       */
      get url() {
        return this._url;
      }
      /**
       * Set up the socket and the internal resources.
       *
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Object} options Options object
       * @param {Boolean} [options.allowSynchronousEvents=false] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message size
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @private
       */
      setSocket(socket, head, options) {
        const receiver = new Receiver2({
          allowSynchronousEvents: options.allowSynchronousEvents,
          binaryType: this.binaryType,
          extensions: this._extensions,
          isServer: this._isServer,
          maxBufferedChunks: options.maxBufferedChunks,
          maxFragments: options.maxFragments,
          maxPayload: options.maxPayload,
          skipUTF8Validation: options.skipUTF8Validation
        });
        const sender = new Sender2(socket, this._extensions, options.generateMask);
        this._receiver = receiver;
        this._sender = sender;
        this._socket = socket;
        receiver[kWebSocket] = this;
        sender[kWebSocket] = this;
        socket[kWebSocket] = this;
        receiver.on("conclude", receiverOnConclude);
        receiver.on("drain", receiverOnDrain);
        receiver.on("error", receiverOnError);
        receiver.on("message", receiverOnMessage);
        receiver.on("ping", receiverOnPing);
        receiver.on("pong", receiverOnPong);
        sender.onerror = senderOnError;
        if (socket.setTimeout) socket.setTimeout(0);
        if (socket.setNoDelay) socket.setNoDelay();
        if (head.length > 0) socket.unshift(head);
        socket.on("close", socketOnClose);
        socket.on("data", socketOnData);
        socket.on("end", socketOnEnd);
        socket.on("error", socketOnError);
        this._readyState = _WebSocket.OPEN;
        this.emit("open");
      }
      /**
       * Emit the `'close'` event.
       *
       * @private
       */
      emitClose() {
        if (!this._socket) {
          this._readyState = _WebSocket.CLOSED;
          this.emit("close", this._closeCode, this._closeMessage);
          return;
        }
        if (this._extensions[PerMessageDeflate2.extensionName]) {
          this._extensions[PerMessageDeflate2.extensionName].cleanup();
        }
        this._receiver.removeAllListeners();
        this._readyState = _WebSocket.CLOSED;
        this.emit("close", this._closeCode, this._closeMessage);
      }
      /**
       * Start a closing handshake.
       *
       *          +----------+   +-----------+   +----------+
       *     - - -|ws.close()|-->|close frame|-->|ws.close()|- - -
       *    |     +----------+   +-----------+   +----------+     |
       *          +----------+   +-----------+         |
       * CLOSING  |ws.close()|<--|close frame|<--+-----+       CLOSING
       *          +----------+   +-----------+   |
       *    |           |                        |   +---+        |
       *                +------------------------+-->|fin| - - - -
       *    |         +---+                      |   +---+
       *     - - - - -|fin|<---------------------+
       *              +---+
       *
       * @param {Number} [code] Status code explaining why the connection is closing
       * @param {(String|Buffer)} [data] The reason why the connection is
       *     closing
       * @public
       */
      close(code2, data) {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this.readyState === _WebSocket.CLOSING) {
          if (this._closeFrameSent && (this._closeFrameReceived || this._receiver._writableState.errorEmitted)) {
            this._socket.end();
          }
          return;
        }
        this._sender.close(code2, data, !this._isServer, (err) => {
          if (err) return;
          this._closeFrameSent = true;
          if (this._closeFrameReceived || this._receiver._writableState.errorEmitted) {
            this._socket.end();
          }
        });
        this._readyState = _WebSocket.CLOSING;
        setCloseTimer(this);
      }
      /**
       * Pause the socket.
       *
       * @public
       */
      pause() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = true;
        this._socket.pause();
      }
      /**
       * Send a ping.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the ping is sent
       * @public
       */
      ping(data, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data === "function") {
          cb = data;
          data = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.ping(data || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Send a pong.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the pong is sent
       * @public
       */
      pong(data, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data === "function") {
          cb = data;
          data = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.pong(data || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Resume the socket.
       *
       * @public
       */
      resume() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = false;
        if (!this._receiver._writableState.needDrain) this._socket.resume();
      }
      /**
       * Send a data message.
       *
       * @param {*} data The message to send
       * @param {Object} [options] Options object
       * @param {Boolean} [options.binary] Specifies whether `data` is binary or
       *     text
       * @param {Boolean} [options.compress] Specifies whether or not to compress
       *     `data`
       * @param {Boolean} [options.fin=true] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when data is written out
       * @public
       */
      send(data, options, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof options === "function") {
          cb = options;
          options = {};
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        const opts = {
          binary: typeof data !== "string",
          mask: !this._isServer,
          compress: true,
          fin: true,
          ...options
        };
        if (!this._extensions[PerMessageDeflate2.extensionName]) {
          opts.compress = false;
        }
        this._sender.send(data || EMPTY_BUFFER, opts, cb);
      }
      /**
       * Forcibly close the connection.
       *
       * @public
       */
      terminate() {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this._socket) {
          this._readyState = _WebSocket.CLOSING;
          this._socket.destroy();
        }
      }
    };
    Object.defineProperty(WebSocket3, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket3.prototype, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket3, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket3.prototype, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket3, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket3.prototype, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket3, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    Object.defineProperty(WebSocket3.prototype, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    [
      "binaryType",
      "bufferedAmount",
      "extensions",
      "isPaused",
      "protocol",
      "readyState",
      "url"
    ].forEach((property) => {
      Object.defineProperty(WebSocket3.prototype, property, { enumerable: true });
    });
    ["open", "error", "close", "message"].forEach((method) => {
      Object.defineProperty(WebSocket3.prototype, `on${method}`, {
        enumerable: true,
        get() {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) return listener[kListener];
          }
          return null;
        },
        set(handler) {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) {
              this.removeListener(method, listener);
              break;
            }
          }
          if (typeof handler !== "function") return;
          this.addEventListener(method, handler, {
            [kForOnEventAttribute]: true
          });
        }
      });
    });
    WebSocket3.prototype.addEventListener = addEventListener;
    WebSocket3.prototype.removeEventListener = removeEventListener;
    module2.exports = WebSocket3;
    function initAsClient(websocket, address, protocols, options) {
      const opts = {
        allowSynchronousEvents: true,
        autoPong: true,
        closeTimeout: CLOSE_TIMEOUT,
        protocolVersion: protocolVersions[1],
        maxBufferedChunks: 256 * 1024,
        maxFragments: 16 * 1024,
        maxPayload: 100 * 1024 * 1024,
        maxPendingAutoPongs: 60,
        skipUTF8Validation: false,
        perMessageDeflate: true,
        followRedirects: false,
        maxRedirects: 10,
        ...options,
        socketPath: void 0,
        hostname: void 0,
        protocol: void 0,
        protocols: void 0,
        timeout: void 0,
        method: "GET",
        host: void 0,
        path: void 0,
        port: void 0
      };
      if (!protocolVersions.includes(opts.protocolVersion)) {
        throw new RangeError(
          `Unsupported protocol version: ${opts.protocolVersion} (supported versions: ${protocolVersions.join(", ")})`
        );
      }
      let parsedUrl;
      if (address instanceof URL2) {
        parsedUrl = address;
      } else {
        try {
          parsedUrl = new URL2(address);
        } catch {
          throw new SyntaxError(`Invalid URL: ${address}`);
        }
      }
      if (parsedUrl.protocol === "http:" || parsedUrl.protocol === "https:") {
        parsedUrl = new URL2(parsedUrl);
        parsedUrl.protocol = parsedUrl.protocol === "http:" ? "ws:" : "wss:";
      }
      websocket._url = parsedUrl.href;
      const isSecure = parsedUrl.protocol === "wss:";
      const isIpcUrl = parsedUrl.protocol === "ws+unix:";
      let invalidUrlMessage;
      if (parsedUrl.protocol !== "ws:" && !isSecure && !isIpcUrl) {
        invalidUrlMessage = `The URL's protocol must be one of "ws:", "wss:", "http:", "https:", or "ws+unix:"`;
      } else if (isIpcUrl && !parsedUrl.pathname) {
        invalidUrlMessage = "The URL's pathname is empty";
      } else if (parsedUrl.hash) {
        invalidUrlMessage = "The URL contains a fragment identifier";
      }
      if (invalidUrlMessage) {
        const err = new SyntaxError(invalidUrlMessage);
        if (websocket._redirects === 0) {
          throw err;
        } else {
          emitErrorAndClose(websocket, err);
          return;
        }
      }
      const defaultPort = isSecure ? 443 : 80;
      const key2 = randomBytes5(16).toString("base64");
      const request = isSecure ? https.request : http2.request;
      const protocolSet = /* @__PURE__ */ new Set();
      let perMessageDeflate;
      opts.createConnection = opts.createConnection || (isSecure ? tlsConnect : netConnect);
      opts.defaultPort = opts.defaultPort || defaultPort;
      opts.port = parsedUrl.port || defaultPort;
      opts.host = parsedUrl.hostname.startsWith("[") ? parsedUrl.hostname.slice(1, -1) : parsedUrl.hostname;
      opts.headers = {
        ...opts.headers,
        "Sec-WebSocket-Version": opts.protocolVersion,
        "Sec-WebSocket-Key": key2,
        Connection: "Upgrade",
        Upgrade: "websocket"
      };
      opts.path = parsedUrl.pathname + parsedUrl.search;
      opts.timeout = opts.handshakeTimeout;
      if (opts.perMessageDeflate) {
        perMessageDeflate = new PerMessageDeflate2({
          ...opts.perMessageDeflate,
          isServer: false,
          maxPayload: opts.maxPayload
        });
        opts.headers["Sec-WebSocket-Extensions"] = format({
          [PerMessageDeflate2.extensionName]: perMessageDeflate.offer()
        });
      }
      if (protocols.length) {
        for (const protocol of protocols) {
          if (typeof protocol !== "string" || !subprotocolRegex.test(protocol) || protocolSet.has(protocol)) {
            throw new SyntaxError(
              "An invalid or duplicated subprotocol was specified"
            );
          }
          protocolSet.add(protocol);
        }
        opts.headers["Sec-WebSocket-Protocol"] = protocols.join(",");
      }
      if (opts.origin) {
        if (opts.protocolVersion < 13) {
          opts.headers["Sec-WebSocket-Origin"] = opts.origin;
        } else {
          opts.headers.Origin = opts.origin;
        }
      }
      if (parsedUrl.username || parsedUrl.password) {
        const username = querystring.unescape(parsedUrl.username);
        const password = querystring.unescape(parsedUrl.password);
        opts.auth = `${username}:${password}`;
      }
      if (isIpcUrl) {
        const i = opts.path.indexOf(":");
        if (i === -1) {
          opts.socketPath = opts.path;
          opts.path = "";
        } else {
          opts.socketPath = opts.path.slice(0, i);
          opts.path = opts.path.slice(i + 1);
        }
      }
      let req;
      if (opts.followRedirects) {
        if (websocket._redirects === 0) {
          websocket._originalIpc = isIpcUrl;
          websocket._originalSecure = isSecure;
          websocket._originalHostOrSocketPath = isIpcUrl ? opts.socketPath : parsedUrl.host;
          const headers = options && options.headers;
          options = { ...options, headers: {} };
          if (headers) {
            for (const [key3, value] of Object.entries(headers)) {
              options.headers[key3.toLowerCase()] = value;
            }
          }
        } else if (websocket.listenerCount("redirect") === 0) {
          const isSameHost = isIpcUrl ? websocket._originalIpc ? opts.socketPath === websocket._originalHostOrSocketPath : false : websocket._originalIpc ? false : parsedUrl.host === websocket._originalHostOrSocketPath;
          if (!isSameHost || websocket._originalSecure && !isSecure) {
            delete opts.headers.authorization;
            delete opts.headers.cookie;
            if (!isSameHost) delete opts.headers.host;
            opts.auth = void 0;
          }
        }
        if (opts.auth && !options.headers.authorization) {
          options.headers.authorization = "Basic " + Buffer.from(opts.auth).toString("base64");
        }
        try {
          req = websocket._req = request(opts);
        } catch (err) {
          if (websocket._redirects === 0) throw err;
          emitErrorAndClose(websocket, err);
          return;
        }
        if (websocket._redirects) {
          websocket.emit("redirect", websocket.url, req);
        }
      } else {
        req = websocket._req = request(opts);
      }
      if (opts.timeout) {
        req.on("timeout", () => {
          abortHandshake(websocket, req, "Opening handshake has timed out");
        });
      }
      req.on("error", (err) => {
        if (req === null || req[kAborted]) return;
        req = websocket._req = null;
        emitErrorAndClose(websocket, err);
      });
      req.on("response", (res) => {
        const location = res.headers.location;
        const statusCode = res.statusCode;
        if (location && opts.followRedirects && statusCode >= 300 && statusCode < 400) {
          if (++websocket._redirects > opts.maxRedirects) {
            abortHandshake(websocket, req, "Maximum redirects exceeded");
            return;
          }
          req.abort();
          let addr;
          try {
            addr = new URL2(location, address);
          } catch (e) {
            const err = new SyntaxError(`Invalid URL: ${location}`);
            emitErrorAndClose(websocket, err);
            return;
          }
          initAsClient(websocket, addr, protocols, options);
        } else if (!websocket.emit("unexpected-response", req, res)) {
          abortHandshake(
            websocket,
            req,
            `Unexpected server response: ${res.statusCode}`
          );
        }
      });
      req.on("upgrade", (res, socket, head) => {
        websocket.emit("upgrade", res);
        if (websocket.readyState !== WebSocket3.CONNECTING) return;
        req = websocket._req = null;
        const upgrade = res.headers.upgrade;
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          abortHandshake(websocket, socket, "Invalid Upgrade header");
          return;
        }
        const digest = createHash4("sha1").update(key2 + GUID).digest("base64");
        if (res.headers["sec-websocket-accept"] !== digest) {
          abortHandshake(websocket, socket, "Invalid Sec-WebSocket-Accept header");
          return;
        }
        const serverProt = res.headers["sec-websocket-protocol"];
        let protError;
        if (serverProt !== void 0) {
          if (!protocolSet.size) {
            protError = "Server sent a subprotocol but none was requested";
          } else if (!protocolSet.has(serverProt)) {
            protError = "Server sent an invalid subprotocol";
          }
        } else if (protocolSet.size) {
          protError = "Server sent no subprotocol";
        }
        if (protError) {
          abortHandshake(websocket, socket, protError);
          return;
        }
        if (serverProt) websocket._protocol = serverProt;
        const secWebSocketExtensions = res.headers["sec-websocket-extensions"];
        if (secWebSocketExtensions !== void 0) {
          if (!perMessageDeflate) {
            const message = "Server sent a Sec-WebSocket-Extensions header but no extension was requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          let extensions;
          try {
            extensions = parse(secWebSocketExtensions);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          const extensionNames = Object.keys(extensions);
          if (extensionNames.length !== 1 || extensionNames[0] !== PerMessageDeflate2.extensionName) {
            const message = "Server indicated an extension that was not requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          try {
            perMessageDeflate.accept(extensions[PerMessageDeflate2.extensionName]);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          websocket._extensions[PerMessageDeflate2.extensionName] = perMessageDeflate;
        }
        websocket.setSocket(socket, head, {
          allowSynchronousEvents: opts.allowSynchronousEvents,
          generateMask: opts.generateMask,
          maxBufferedChunks: opts.maxBufferedChunks,
          maxFragments: opts.maxFragments,
          maxPayload: opts.maxPayload,
          skipUTF8Validation: opts.skipUTF8Validation
        });
      });
      if (opts.finishRequest) {
        opts.finishRequest(req, websocket);
      } else {
        req.end();
      }
      return opts;
    }
    function emitErrorAndClose(websocket, err) {
      websocket._readyState = WebSocket3.CLOSING;
      websocket._errorEmitted = true;
      websocket.emit("error", err);
      websocket.emitClose();
    }
    function netConnect(options) {
      options.path = options.socketPath;
      return net.connect(options);
    }
    function tlsConnect(options) {
      options.path = void 0;
      if (!options.servername && options.servername !== "") {
        options.servername = net.isIP(options.host) ? "" : options.host;
      }
      return tls.connect(options);
    }
    function abortHandshake(websocket, stream, message) {
      websocket._readyState = WebSocket3.CLOSING;
      const err = new Error(message);
      Error.captureStackTrace(err, abortHandshake);
      if (stream.setHeader) {
        stream[kAborted] = true;
        stream.abort();
        if (stream.socket && !stream.socket.destroyed) {
          stream.socket.destroy();
        }
        process.nextTick(emitErrorAndClose, websocket, err);
      } else {
        stream.destroy(err);
        stream.once("error", websocket.emit.bind(websocket, "error"));
        stream.once("close", websocket.emitClose.bind(websocket));
      }
    }
    function sendAfterClose(websocket, data, cb) {
      if (data) {
        const length = isBlob(data) ? data.size : toBuffer(data).length;
        if (websocket._socket) websocket._sender._bufferedBytes += length;
        else websocket._bufferedAmount += length;
      }
      if (cb) {
        const err = new Error(
          `WebSocket is not open: readyState ${websocket.readyState} (${readyStates[websocket.readyState]})`
        );
        process.nextTick(cb, err);
      }
    }
    function receiverOnConclude(code2, reason) {
      const websocket = this[kWebSocket];
      websocket._closeFrameReceived = true;
      websocket._closeCode = code2;
      if (reason.length === 0) {
        websocket._closeMessage = EMPTY_BUFFER;
      } else {
        websocket._closeMessage = Buffer.allocUnsafeSlow(reason.length);
        websocket._closeMessage.set(reason);
      }
      if (websocket._socket[kWebSocket] === void 0) return;
      websocket._socket.removeListener("data", socketOnData);
      process.nextTick(resume, websocket._socket);
      if (code2 === 1005) websocket.close();
      else websocket.close(code2, reason);
    }
    function receiverOnDrain() {
      const websocket = this[kWebSocket];
      if (!websocket.isPaused) websocket._socket.resume();
    }
    function receiverOnError(err) {
      const websocket = this[kWebSocket];
      if (websocket._socket[kWebSocket] !== void 0) {
        websocket._socket.removeListener("data", socketOnData);
        process.nextTick(resume, websocket._socket);
        websocket.close(err[kStatusCode]);
      }
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err);
      }
    }
    function receiverOnFinish() {
      this[kWebSocket].emitClose();
    }
    function receiverOnMessage(data, isBinary) {
      this[kWebSocket].emit("message", data, isBinary);
    }
    function receiverOnPing(data) {
      const websocket = this[kWebSocket];
      if (websocket._autoPong && websocket.readyState === WebSocket3.OPEN) {
        if (websocket._maxPendingAutoPongs > 0 && websocket._pendingAutoPongs >= websocket._maxPendingAutoPongs) {
          websocket.terminate();
        } else {
          websocket._pendingAutoPongs++;
          websocket.pong(data, !this._isServer, websocket._autoPongComplete);
        }
      }
      websocket.emit("ping", data);
    }
    function autoPongComplete(websocket) {
      websocket._pendingAutoPongs--;
    }
    function receiverOnPong(data) {
      this[kWebSocket].emit("pong", data);
    }
    function resume(stream) {
      stream.resume();
    }
    function senderOnError(err) {
      const websocket = this[kWebSocket];
      if (websocket.readyState === WebSocket3.CLOSED) return;
      if (websocket.readyState === WebSocket3.OPEN) {
        websocket._readyState = WebSocket3.CLOSING;
        setCloseTimer(websocket);
      }
      this._socket.end();
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err);
      }
    }
    function setCloseTimer(websocket) {
      websocket._closeTimer = setTimeout(
        websocket._socket.destroy.bind(websocket._socket),
        websocket._closeTimeout
      );
    }
    function socketOnClose() {
      const websocket = this[kWebSocket];
      this.removeListener("close", socketOnClose);
      this.removeListener("data", socketOnData);
      this.removeListener("end", socketOnEnd);
      websocket._readyState = WebSocket3.CLOSING;
      if (!this._readableState.endEmitted && !websocket._closeFrameReceived && !websocket._receiver._writableState.errorEmitted && this._readableState.length !== 0) {
        const chunk = this.read(this._readableState.length);
        websocket._receiver.write(chunk);
      }
      websocket._receiver.end();
      this[kWebSocket] = void 0;
      clearTimeout(websocket._closeTimer);
      if (websocket._receiver._writableState.finished || websocket._receiver._writableState.errorEmitted) {
        websocket.emitClose();
      } else {
        websocket._receiver.on("error", receiverOnFinish);
        websocket._receiver.on("finish", receiverOnFinish);
      }
    }
    function socketOnData(chunk) {
      if (!this[kWebSocket]._receiver.write(chunk)) {
        this.pause();
      }
    }
    function socketOnEnd() {
      const websocket = this[kWebSocket];
      websocket._readyState = WebSocket3.CLOSING;
      websocket._receiver.end();
      this.end();
    }
    function socketOnError() {
      const websocket = this[kWebSocket];
      this.removeListener("error", socketOnError);
      this.on("error", NOOP);
      if (websocket) {
        websocket._readyState = WebSocket3.CLOSING;
        this.destroy();
      }
    }
  }
});

// node_modules/ws/lib/stream.js
var require_stream = __commonJS({
  "node_modules/ws/lib/stream.js"(exports2, module2) {
    "use strict";
    var WebSocket3 = require_websocket();
    var { Duplex } = require("stream");
    function emitClose(stream) {
      stream.emit("close");
    }
    function duplexOnEnd() {
      if (!this.destroyed && this._writableState.finished) {
        this.destroy();
      }
    }
    function duplexOnError(err) {
      this.removeListener("error", duplexOnError);
      this.destroy();
      if (this.listenerCount("error") === 0) {
        this.emit("error", err);
      }
    }
    function createWebSocketStream2(ws, options) {
      let terminateOnDestroy = true;
      const duplex = new Duplex({
        ...options,
        autoDestroy: false,
        emitClose: false,
        objectMode: false,
        writableObjectMode: false
      });
      ws.on("message", function message(msg, isBinary) {
        const data = !isBinary && duplex._readableState.objectMode ? msg.toString() : msg;
        if (!duplex.push(data)) ws.pause();
      });
      ws.once("error", function error(err) {
        if (duplex.destroyed) return;
        terminateOnDestroy = false;
        duplex.destroy(err);
      });
      ws.once("close", function close() {
        if (duplex.destroyed) return;
        duplex.push(null);
      });
      duplex._destroy = function(err, callback) {
        if (ws.readyState === ws.CLOSED) {
          callback(err);
          process.nextTick(emitClose, duplex);
          return;
        }
        let called = false;
        ws.once("error", function error(err2) {
          called = true;
          callback(err2);
        });
        ws.once("close", function close() {
          if (!called) callback(err);
          process.nextTick(emitClose, duplex);
        });
        if (terminateOnDestroy) ws.terminate();
      };
      duplex._final = function(callback) {
        if (ws.readyState === ws.CONNECTING) {
          ws.once("open", function open() {
            duplex._final(callback);
          });
          return;
        }
        if (ws._socket === null) return;
        if (ws._socket._writableState.finished) {
          callback();
          if (duplex._readableState.endEmitted) duplex.destroy();
        } else {
          ws._socket.once("finish", function finish() {
            callback();
          });
          ws.close();
        }
      };
      duplex._read = function() {
        if (ws.isPaused) ws.resume();
      };
      duplex._write = function(chunk, encoding, callback) {
        if (ws.readyState === ws.CONNECTING) {
          ws.once("open", function open() {
            duplex._write(chunk, encoding, callback);
          });
          return;
        }
        ws.send(chunk, callback);
      };
      duplex.on("end", duplexOnEnd);
      duplex.on("error", duplexOnError);
      return duplex;
    }
    module2.exports = createWebSocketStream2;
  }
});

// node_modules/ws/lib/subprotocol.js
var require_subprotocol = __commonJS({
  "node_modules/ws/lib/subprotocol.js"(exports2, module2) {
    "use strict";
    var { tokenChars } = require_validation();
    function parse(header) {
      const protocols = /* @__PURE__ */ new Set();
      let start = -1;
      let end = -1;
      let i = 0;
      for (i; i < header.length; i++) {
        const code2 = header.charCodeAt(i);
        if (end === -1 && tokenChars[code2] === 1) {
          if (start === -1) start = i;
        } else if (i !== 0 && (code2 === 32 || code2 === 9)) {
          if (end === -1 && start !== -1) end = i;
        } else if (code2 === 44) {
          if (start === -1) {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
          if (end === -1) end = i;
          const protocol2 = header.slice(start, end);
          if (protocols.has(protocol2)) {
            throw new SyntaxError(`The "${protocol2}" subprotocol is duplicated`);
          }
          protocols.add(protocol2);
          start = end = -1;
        } else {
          throw new SyntaxError(`Unexpected character at index ${i}`);
        }
      }
      if (start === -1 || end !== -1) {
        throw new SyntaxError("Unexpected end of input");
      }
      const protocol = header.slice(start, i);
      if (protocols.has(protocol)) {
        throw new SyntaxError(`The "${protocol}" subprotocol is duplicated`);
      }
      protocols.add(protocol);
      return protocols;
    }
    module2.exports = { parse };
  }
});

// node_modules/ws/lib/websocket-server.js
var require_websocket_server = __commonJS({
  "node_modules/ws/lib/websocket-server.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events");
    var http2 = require("http");
    var { Duplex } = require("stream");
    var { createHash: createHash4 } = require("crypto");
    var extension2 = require_extension();
    var PerMessageDeflate2 = require_permessage_deflate();
    var subprotocol2 = require_subprotocol();
    var WebSocket3 = require_websocket();
    var { CLOSE_TIMEOUT, GUID, kWebSocket } = require_constants();
    var keyRegex = /^[+/0-9A-Za-z]{22}==$/;
    var RUNNING = 0;
    var CLOSING = 1;
    var CLOSED = 2;
    var WebSocketServer2 = class extends EventEmitter {
      /**
       * Create a `WebSocketServer` instance.
       *
       * @param {Object} options Configuration options
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Boolean} [options.autoPong=true] Specifies whether or not to
       *     automatically send a pong in response to a ping
       * @param {Number} [options.backlog=511] The maximum length of the queue of
       *     pending connections
       * @param {Boolean} [options.clientTracking=true] Specifies whether or not to
       *     track clients
       * @param {Number} [options.closeTimeout=30000] Duration in milliseconds to
       *     wait for the closing handshake to finish after `websocket.close()` is
       *     called
       * @param {Function} [options.handleProtocols] A hook to handle protocols
       * @param {String} [options.host] The hostname where to bind the server
       * @param {Number} [options.maxBufferedChunks=262144] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=16384] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=104857600] The maximum allowed message
       *     size
       * @param {Number} [options.maxPendingAutoPongs=60] The maximum number of
       *     pending automatic pongs
       * @param {Boolean} [options.noServer=false] Enable no server mode
       * @param {String} [options.path] Accept only connections matching this path
       * @param {(Boolean|Object)} [options.perMessageDeflate=false] Enable/disable
       *     permessage-deflate
       * @param {Number} [options.port] The port where to bind the server
       * @param {(http.Server|https.Server)} [options.server] A pre-created HTTP/S
       *     server to use
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @param {Function} [options.verifyClient] A hook to reject connections
       * @param {Function} [options.WebSocket=WebSocket] Specifies the `WebSocket`
       *     class to use. It must be the `WebSocket` class or class that extends it
       * @param {Function} [callback] A listener for the `listening` event
       */
      constructor(options, callback) {
        super();
        options = {
          allowSynchronousEvents: true,
          autoPong: true,
          maxBufferedChunks: 256 * 1024,
          maxFragments: 16 * 1024,
          maxPayload: 100 * 1024 * 1024,
          maxPendingAutoPongs: 60,
          skipUTF8Validation: false,
          perMessageDeflate: false,
          handleProtocols: null,
          clientTracking: true,
          closeTimeout: CLOSE_TIMEOUT,
          verifyClient: null,
          noServer: false,
          backlog: null,
          // use default (511 as implemented in net.js)
          server: null,
          host: null,
          path: null,
          port: null,
          WebSocket: WebSocket3,
          ...options
        };
        if (options.port == null && !options.server && !options.noServer || options.port != null && (options.server || options.noServer) || options.server && options.noServer) {
          throw new TypeError(
            'One and only one of the "port", "server", or "noServer" options must be specified'
          );
        }
        if (options.port != null) {
          this._server = http2.createServer((req, res) => {
            const body = http2.STATUS_CODES[426];
            res.writeHead(426, {
              "Content-Length": body.length,
              "Content-Type": "text/plain"
            });
            res.end(body);
          });
          this._server.listen(
            options.port,
            options.host,
            options.backlog,
            callback
          );
        } else if (options.server) {
          this._server = options.server;
        }
        if (this._server) {
          const emitConnection = this.emit.bind(this, "connection");
          this._removeListeners = addListeners(this._server, {
            listening: this.emit.bind(this, "listening"),
            error: this.emit.bind(this, "error"),
            upgrade: (req, socket, head) => {
              this.handleUpgrade(req, socket, head, emitConnection);
            }
          });
        }
        if (options.perMessageDeflate === true) options.perMessageDeflate = {};
        if (options.clientTracking) {
          this.clients = /* @__PURE__ */ new Set();
          this._shouldEmitClose = false;
        }
        this.options = options;
        this._state = RUNNING;
      }
      /**
       * Returns the bound address, the address family name, and port of the server
       * as reported by the operating system if listening on an IP socket.
       * If the server is listening on a pipe or UNIX domain socket, the name is
       * returned as a string.
       *
       * @return {(Object|String|null)} The address of the server
       * @public
       */
      address() {
        if (this.options.noServer) {
          throw new Error('The server is operating in "noServer" mode');
        }
        if (!this._server) return null;
        return this._server.address();
      }
      /**
       * Stop the server from accepting new connections and emit the `'close'` event
       * when all existing connections are closed.
       *
       * @param {Function} [cb] A one-time listener for the `'close'` event
       * @public
       */
      close(cb) {
        if (this._state === CLOSED) {
          if (cb) {
            this.once("close", () => {
              cb(new Error("The server is not running"));
            });
          }
          process.nextTick(emitClose, this);
          return;
        }
        if (cb) this.once("close", cb);
        if (this._state === CLOSING) return;
        this._state = CLOSING;
        if (this.options.noServer || this.options.server) {
          if (this._server) {
            this._removeListeners();
            this._removeListeners = this._server = null;
          }
          if (this.clients) {
            if (!this.clients.size) {
              process.nextTick(emitClose, this);
            } else {
              this._shouldEmitClose = true;
            }
          } else {
            process.nextTick(emitClose, this);
          }
        } else {
          const server = this._server;
          this._removeListeners();
          this._removeListeners = this._server = null;
          server.close(() => {
            emitClose(this);
          });
        }
      }
      /**
       * See if a given request should be handled by this server instance.
       *
       * @param {http.IncomingMessage} req Request object to inspect
       * @return {Boolean} `true` if the request is valid, else `false`
       * @public
       */
      shouldHandle(req) {
        if (this.options.path) {
          const index = req.url.indexOf("?");
          const pathname = index !== -1 ? req.url.slice(0, index) : req.url;
          if (pathname !== this.options.path) return false;
        }
        return true;
      }
      /**
       * Handle a HTTP Upgrade request.
       *
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @public
       */
      handleUpgrade(req, socket, head, cb) {
        socket.on("error", socketOnError);
        const key2 = req.headers["sec-websocket-key"];
        const upgrade = req.headers.upgrade;
        const version = req.headers["sec-websocket-version"];
        if (req.method !== "GET") {
          const message = "Invalid HTTP method";
          abortHandshakeOrEmitwsClientError(this, req, socket, 405, message);
          return;
        }
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          const message = "Invalid Upgrade header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (key2 === void 0 || !keyRegex.test(key2)) {
          const message = "Missing or invalid Sec-WebSocket-Key header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (version !== "13" && version !== "8") {
          const message = "Missing or invalid Sec-WebSocket-Version header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message, {
            "Sec-WebSocket-Version": "13, 8"
          });
          return;
        }
        if (!this.shouldHandle(req)) {
          abortHandshake(socket, 400);
          return;
        }
        const secWebSocketProtocol = req.headers["sec-websocket-protocol"];
        let protocols = /* @__PURE__ */ new Set();
        if (secWebSocketProtocol !== void 0) {
          try {
            protocols = subprotocol2.parse(secWebSocketProtocol);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Protocol header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        const secWebSocketExtensions = req.headers["sec-websocket-extensions"];
        const extensions = {};
        if (this.options.perMessageDeflate && secWebSocketExtensions !== void 0) {
          const perMessageDeflate = new PerMessageDeflate2({
            ...this.options.perMessageDeflate,
            isServer: true,
            maxPayload: this.options.maxPayload
          });
          try {
            const offers = extension2.parse(secWebSocketExtensions);
            if (offers[PerMessageDeflate2.extensionName]) {
              perMessageDeflate.accept(offers[PerMessageDeflate2.extensionName]);
              extensions[PerMessageDeflate2.extensionName] = perMessageDeflate;
            }
          } catch (err) {
            const message = "Invalid or unacceptable Sec-WebSocket-Extensions header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        if (this.options.verifyClient) {
          const info = {
            origin: req.headers[`${version === "8" ? "sec-websocket-origin" : "origin"}`],
            secure: !!(req.socket.authorized || req.socket.encrypted),
            req
          };
          if (this.options.verifyClient.length === 2) {
            this.options.verifyClient(info, (verified, code2, message, headers) => {
              if (!verified) {
                return abortHandshake(socket, code2 || 401, message, headers);
              }
              this.completeUpgrade(
                extensions,
                key2,
                protocols,
                req,
                socket,
                head,
                cb
              );
            });
            return;
          }
          if (!this.options.verifyClient(info)) return abortHandshake(socket, 401);
        }
        this.completeUpgrade(extensions, key2, protocols, req, socket, head, cb);
      }
      /**
       * Upgrade the connection to WebSocket.
       *
       * @param {Object} extensions The accepted extensions
       * @param {String} key The value of the `Sec-WebSocket-Key` header
       * @param {Set} protocols The subprotocols
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @throws {Error} If called more than once with the same socket
       * @private
       */
      completeUpgrade(extensions, key2, protocols, req, socket, head, cb) {
        if (!socket.readable || !socket.writable) return socket.destroy();
        if (socket[kWebSocket]) {
          throw new Error(
            "server.handleUpgrade() was called more than once with the same socket, possibly due to a misconfiguration"
          );
        }
        if (this._state > RUNNING) return abortHandshake(socket, 503);
        const digest = createHash4("sha1").update(key2 + GUID).digest("base64");
        const headers = [
          "HTTP/1.1 101 Switching Protocols",
          "Upgrade: websocket",
          "Connection: Upgrade",
          `Sec-WebSocket-Accept: ${digest}`
        ];
        const ws = new this.options.WebSocket(null, void 0, this.options);
        if (protocols.size) {
          const protocol = this.options.handleProtocols ? this.options.handleProtocols(protocols, req) : protocols.values().next().value;
          if (protocol) {
            headers.push(`Sec-WebSocket-Protocol: ${protocol}`);
            ws._protocol = protocol;
          }
        }
        if (extensions[PerMessageDeflate2.extensionName]) {
          const params = extensions[PerMessageDeflate2.extensionName].params;
          const value = extension2.format({
            [PerMessageDeflate2.extensionName]: [params]
          });
          headers.push(`Sec-WebSocket-Extensions: ${value}`);
          ws._extensions = extensions;
        }
        this.emit("headers", headers, req);
        socket.write(headers.concat("\r\n").join("\r\n"));
        socket.removeListener("error", socketOnError);
        ws.setSocket(socket, head, {
          allowSynchronousEvents: this.options.allowSynchronousEvents,
          maxBufferedChunks: this.options.maxBufferedChunks,
          maxFragments: this.options.maxFragments,
          maxPayload: this.options.maxPayload,
          skipUTF8Validation: this.options.skipUTF8Validation
        });
        if (this.clients) {
          this.clients.add(ws);
          ws.on("close", () => {
            this.clients.delete(ws);
            if (this._shouldEmitClose && !this.clients.size) {
              process.nextTick(emitClose, this);
            }
          });
        }
        cb(ws, req);
      }
    };
    module2.exports = WebSocketServer2;
    function addListeners(server, map) {
      for (const event of Object.keys(map)) server.on(event, map[event]);
      return function removeListeners() {
        for (const event of Object.keys(map)) {
          server.removeListener(event, map[event]);
        }
      };
    }
    function emitClose(server) {
      server._state = CLOSED;
      server.emit("close");
    }
    function socketOnError() {
      this.destroy();
    }
    function abortHandshake(socket, code2, message, headers) {
      message = message || http2.STATUS_CODES[code2];
      headers = {
        Connection: "close",
        "Content-Type": "text/html",
        "Content-Length": Buffer.byteLength(message),
        ...headers
      };
      socket.once("finish", socket.destroy);
      socket.end(
        `HTTP/1.1 ${code2} ${http2.STATUS_CODES[code2]}\r
` + Object.keys(headers).map((h) => `${h}: ${headers[h]}`).join("\r\n") + "\r\n\r\n" + message
      );
    }
    function abortHandshakeOrEmitwsClientError(server, req, socket, code2, message, headers) {
      if (server.listenerCount("wsClientError")) {
        const err = new Error(message);
        Error.captureStackTrace(err, abortHandshakeOrEmitwsClientError);
        server.emit("wsClientError", err, socket, req);
      } else {
        abortHandshake(socket, code2, message, headers);
      }
    }
  }
});

// node_modules/postgres-array/index.js
var require_postgres_array = __commonJS({
  "node_modules/postgres-array/index.js"(exports2) {
    "use strict";
    exports2.parse = function(source, transform) {
      return new ArrayParser(source, transform).parse();
    };
    var ArrayParser = class _ArrayParser {
      constructor(source, transform) {
        this.source = source;
        this.transform = transform || identity;
        this.position = 0;
        this.entries = [];
        this.recorded = [];
        this.dimension = 0;
      }
      isEof() {
        return this.position >= this.source.length;
      }
      nextCharacter() {
        var character = this.source[this.position++];
        if (character === "\\") {
          return {
            value: this.source[this.position++],
            escaped: true
          };
        }
        return {
          value: character,
          escaped: false
        };
      }
      record(character) {
        this.recorded.push(character);
      }
      newEntry(includeEmpty) {
        var entry;
        if (this.recorded.length > 0 || includeEmpty) {
          entry = this.recorded.join("");
          if (entry === "NULL" && !includeEmpty) {
            entry = null;
          }
          if (entry !== null) entry = this.transform(entry);
          this.entries.push(entry);
          this.recorded = [];
        }
      }
      consumeDimensions() {
        if (this.source[0] === "[") {
          while (!this.isEof()) {
            var char = this.nextCharacter();
            if (char.value === "=") break;
          }
        }
      }
      parse(nested) {
        var character, parser, quote;
        this.consumeDimensions();
        while (!this.isEof()) {
          character = this.nextCharacter();
          if (character.value === "{" && !quote) {
            this.dimension++;
            if (this.dimension > 1) {
              parser = new _ArrayParser(this.source.substr(this.position - 1), this.transform);
              this.entries.push(parser.parse(true));
              this.position += parser.position - 2;
            }
          } else if (character.value === "}" && !quote) {
            this.dimension--;
            if (!this.dimension) {
              this.newEntry();
              if (nested) return this.entries;
            }
          } else if (character.value === '"' && !character.escaped) {
            if (quote) this.newEntry(true);
            quote = !quote;
          } else if (character.value === "," && !quote) {
            this.newEntry();
          } else {
            this.record(character.value);
          }
        }
        if (this.dimension !== 0) {
          throw new Error("array dimension not balanced");
        }
        return this.entries;
      }
    };
    function identity(value) {
      return value;
    }
  }
});

// node_modules/pg-types/lib/arrayParser.js
var require_arrayParser = __commonJS({
  "node_modules/pg-types/lib/arrayParser.js"(exports2, module2) {
    var array = require_postgres_array();
    module2.exports = {
      create: function(source, transform) {
        return {
          parse: function() {
            return array.parse(source, transform);
          }
        };
      }
    };
  }
});

// node_modules/postgres-date/index.js
var require_postgres_date = __commonJS({
  "node_modules/postgres-date/index.js"(exports2, module2) {
    "use strict";
    var DATE_TIME = /(\d{1,})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})(\.\d{1,})?.*?( BC)?$/;
    var DATE = /^(\d{1,})-(\d{2})-(\d{2})( BC)?$/;
    var TIME_ZONE = /([Z+-])(\d{2})?:?(\d{2})?:?(\d{2})?/;
    var INFINITY = /^-?infinity$/;
    module2.exports = function parseDate(isoDate) {
      if (INFINITY.test(isoDate)) {
        return Number(isoDate.replace("i", "I"));
      }
      var matches = DATE_TIME.exec(isoDate);
      if (!matches) {
        return getDate(isoDate) || null;
      }
      var isBC = !!matches[8];
      var year = parseInt(matches[1], 10);
      if (isBC) {
        year = bcYearToNegativeYear(year);
      }
      var month = parseInt(matches[2], 10) - 1;
      var day = matches[3];
      var hour = parseInt(matches[4], 10);
      var minute = parseInt(matches[5], 10);
      var second = parseInt(matches[6], 10);
      var ms = matches[7];
      ms = ms ? 1e3 * parseFloat(ms) : 0;
      var date;
      var offset = timeZoneOffset(isoDate);
      if (offset != null) {
        date = new Date(Date.UTC(year, month, day, hour, minute, second, ms));
        if (is0To99(year)) {
          date.setUTCFullYear(year);
        }
        if (offset !== 0) {
          date.setTime(date.getTime() - offset);
        }
      } else {
        date = new Date(year, month, day, hour, minute, second, ms);
        if (is0To99(year)) {
          date.setFullYear(year);
        }
      }
      return date;
    };
    function getDate(isoDate) {
      var matches = DATE.exec(isoDate);
      if (!matches) {
        return;
      }
      var year = parseInt(matches[1], 10);
      var isBC = !!matches[4];
      if (isBC) {
        year = bcYearToNegativeYear(year);
      }
      var month = parseInt(matches[2], 10) - 1;
      var day = matches[3];
      var date = new Date(year, month, day);
      if (is0To99(year)) {
        date.setFullYear(year);
      }
      return date;
    }
    function timeZoneOffset(isoDate) {
      if (isoDate.endsWith("+00")) {
        return 0;
      }
      var zone = TIME_ZONE.exec(isoDate.split(" ")[1]);
      if (!zone) return;
      var type = zone[1];
      if (type === "Z") {
        return 0;
      }
      var sign = type === "-" ? -1 : 1;
      var offset = parseInt(zone[2], 10) * 3600 + parseInt(zone[3] || 0, 10) * 60 + parseInt(zone[4] || 0, 10);
      return offset * sign * 1e3;
    }
    function bcYearToNegativeYear(year) {
      return -(year - 1);
    }
    function is0To99(num2) {
      return num2 >= 0 && num2 < 100;
    }
  }
});

// node_modules/xtend/mutable.js
var require_mutable = __commonJS({
  "node_modules/xtend/mutable.js"(exports2, module2) {
    module2.exports = extend;
    var hasOwnProperty = Object.prototype.hasOwnProperty;
    function extend(target) {
      for (var i = 1; i < arguments.length; i++) {
        var source = arguments[i];
        for (var key2 in source) {
          if (hasOwnProperty.call(source, key2)) {
            target[key2] = source[key2];
          }
        }
      }
      return target;
    }
  }
});

// node_modules/postgres-interval/index.js
var require_postgres_interval = __commonJS({
  "node_modules/postgres-interval/index.js"(exports2, module2) {
    "use strict";
    var extend = require_mutable();
    module2.exports = PostgresInterval;
    function PostgresInterval(raw) {
      if (!(this instanceof PostgresInterval)) {
        return new PostgresInterval(raw);
      }
      extend(this, parse(raw));
    }
    var properties = ["seconds", "minutes", "hours", "days", "months", "years"];
    PostgresInterval.prototype.toPostgres = function() {
      var filtered = properties.filter(this.hasOwnProperty, this);
      if (this.milliseconds && filtered.indexOf("seconds") < 0) {
        filtered.push("seconds");
      }
      if (filtered.length === 0) return "0";
      return filtered.map(function(property) {
        var value = this[property] || 0;
        if (property === "seconds" && this.milliseconds) {
          value = (value + this.milliseconds / 1e3).toFixed(6).replace(/\.?0+$/, "");
        }
        return value + " " + property;
      }, this).join(" ");
    };
    var propertiesISOEquivalent = {
      years: "Y",
      months: "M",
      days: "D",
      hours: "H",
      minutes: "M",
      seconds: "S"
    };
    var dateProperties = ["years", "months", "days"];
    var timeProperties = ["hours", "minutes", "seconds"];
    PostgresInterval.prototype.toISOString = PostgresInterval.prototype.toISO = function() {
      var datePart = dateProperties.map(buildProperty, this).join("");
      var timePart = timeProperties.map(buildProperty, this).join("");
      return "P" + datePart + "T" + timePart;
      function buildProperty(property) {
        var value = this[property] || 0;
        if (property === "seconds" && this.milliseconds) {
          value = (value + this.milliseconds / 1e3).toFixed(6).replace(/0+$/, "");
        }
        return value + propertiesISOEquivalent[property];
      }
    };
    var NUMBER = "([+-]?\\d+)";
    var YEAR = NUMBER + "\\s+years?";
    var MONTH = NUMBER + "\\s+mons?";
    var DAY = NUMBER + "\\s+days?";
    var TIME = "([+-])?([\\d]*):(\\d\\d):(\\d\\d)\\.?(\\d{1,6})?";
    var INTERVAL = new RegExp([YEAR, MONTH, DAY, TIME].map(function(regexString) {
      return "(" + regexString + ")?";
    }).join("\\s*"));
    var positions = {
      years: 2,
      months: 4,
      days: 6,
      hours: 9,
      minutes: 10,
      seconds: 11,
      milliseconds: 12
    };
    var negatives = ["hours", "minutes", "seconds", "milliseconds"];
    function parseMilliseconds(fraction) {
      var microseconds = fraction + "000000".slice(fraction.length);
      return parseInt(microseconds, 10) / 1e3;
    }
    function parse(interval) {
      if (!interval) return {};
      var matches = INTERVAL.exec(interval);
      var isNegative = matches[8] === "-";
      return Object.keys(positions).reduce(function(parsed, property) {
        var position = positions[property];
        var value = matches[position];
        if (!value) return parsed;
        value = property === "milliseconds" ? parseMilliseconds(value) : parseInt(value, 10);
        if (!value) return parsed;
        if (isNegative && ~negatives.indexOf(property)) {
          value *= -1;
        }
        parsed[property] = value;
        return parsed;
      }, {});
    }
  }
});

// node_modules/postgres-bytea/index.js
var require_postgres_bytea = __commonJS({
  "node_modules/postgres-bytea/index.js"(exports2, module2) {
    "use strict";
    var bufferFrom = Buffer.from || Buffer;
    module2.exports = function parseBytea(input) {
      if (/^\\x/.test(input)) {
        return bufferFrom(input.substr(2), "hex");
      }
      var output = "";
      var i = 0;
      while (i < input.length) {
        if (input[i] !== "\\") {
          output += input[i];
          ++i;
        } else {
          if (/[0-7]{3}/.test(input.substr(i + 1, 3))) {
            output += String.fromCharCode(parseInt(input.substr(i + 1, 3), 8));
            i += 4;
          } else {
            var backslashes = 1;
            while (i + backslashes < input.length && input[i + backslashes] === "\\") {
              backslashes++;
            }
            for (var k = 0; k < Math.floor(backslashes / 2); ++k) {
              output += "\\";
            }
            i += Math.floor(backslashes / 2) * 2;
          }
        }
      }
      return bufferFrom(output, "binary");
    };
  }
});

// node_modules/pg-types/lib/textParsers.js
var require_textParsers = __commonJS({
  "node_modules/pg-types/lib/textParsers.js"(exports2, module2) {
    var array = require_postgres_array();
    var arrayParser = require_arrayParser();
    var parseDate = require_postgres_date();
    var parseInterval = require_postgres_interval();
    var parseByteA = require_postgres_bytea();
    function allowNull(fn) {
      return function nullAllowed(value) {
        if (value === null) return value;
        return fn(value);
      };
    }
    function parseBool(value) {
      if (value === null) return value;
      return value === "TRUE" || value === "t" || value === "true" || value === "y" || value === "yes" || value === "on" || value === "1";
    }
    function parseBoolArray(value) {
      if (!value) return null;
      return array.parse(value, parseBool);
    }
    function parseBaseTenInt(string) {
      return parseInt(string, 10);
    }
    function parseIntegerArray(value) {
      if (!value) return null;
      return array.parse(value, allowNull(parseBaseTenInt));
    }
    function parseBigIntegerArray(value) {
      if (!value) return null;
      return array.parse(value, allowNull(function(entry) {
        return parseBigInteger(entry).trim();
      }));
    }
    var parsePointArray = function(value) {
      if (!value) {
        return null;
      }
      var p = arrayParser.create(value, function(entry) {
        if (entry !== null) {
          entry = parsePoint(entry);
        }
        return entry;
      });
      return p.parse();
    };
    var parseFloatArray = function(value) {
      if (!value) {
        return null;
      }
      var p = arrayParser.create(value, function(entry) {
        if (entry !== null) {
          entry = parseFloat(entry);
        }
        return entry;
      });
      return p.parse();
    };
    var parseStringArray = function(value) {
      if (!value) {
        return null;
      }
      var p = arrayParser.create(value);
      return p.parse();
    };
    var parseDateArray = function(value) {
      if (!value) {
        return null;
      }
      var p = arrayParser.create(value, function(entry) {
        if (entry !== null) {
          entry = parseDate(entry);
        }
        return entry;
      });
      return p.parse();
    };
    var parseIntervalArray = function(value) {
      if (!value) {
        return null;
      }
      var p = arrayParser.create(value, function(entry) {
        if (entry !== null) {
          entry = parseInterval(entry);
        }
        return entry;
      });
      return p.parse();
    };
    var parseByteAArray = function(value) {
      if (!value) {
        return null;
      }
      return array.parse(value, allowNull(parseByteA));
    };
    var parseInteger = function(value) {
      return parseInt(value, 10);
    };
    var parseBigInteger = function(value) {
      var valStr = String(value);
      if (/^\d+$/.test(valStr)) {
        return valStr;
      }
      return value;
    };
    var parseJsonArray = function(value) {
      if (!value) {
        return null;
      }
      return array.parse(value, allowNull(JSON.parse));
    };
    var parsePoint = function(value) {
      if (value[0] !== "(") {
        return null;
      }
      value = value.substring(1, value.length - 1).split(",");
      return {
        x: parseFloat(value[0]),
        y: parseFloat(value[1])
      };
    };
    var parseCircle = function(value) {
      if (value[0] !== "<" && value[1] !== "(") {
        return null;
      }
      var point = "(";
      var radius = "";
      var pointParsed = false;
      for (var i = 2; i < value.length - 1; i++) {
        if (!pointParsed) {
          point += value[i];
        }
        if (value[i] === ")") {
          pointParsed = true;
          continue;
        } else if (!pointParsed) {
          continue;
        }
        if (value[i] === ",") {
          continue;
        }
        radius += value[i];
      }
      var result = parsePoint(point);
      result.radius = parseFloat(radius);
      return result;
    };
    var init = function(register) {
      register(20, parseBigInteger);
      register(21, parseInteger);
      register(23, parseInteger);
      register(26, parseInteger);
      register(700, parseFloat);
      register(701, parseFloat);
      register(16, parseBool);
      register(1082, parseDate);
      register(1114, parseDate);
      register(1184, parseDate);
      register(600, parsePoint);
      register(651, parseStringArray);
      register(718, parseCircle);
      register(1e3, parseBoolArray);
      register(1001, parseByteAArray);
      register(1005, parseIntegerArray);
      register(1007, parseIntegerArray);
      register(1028, parseIntegerArray);
      register(1016, parseBigIntegerArray);
      register(1017, parsePointArray);
      register(1021, parseFloatArray);
      register(1022, parseFloatArray);
      register(1231, parseFloatArray);
      register(1014, parseStringArray);
      register(1015, parseStringArray);
      register(1008, parseStringArray);
      register(1009, parseStringArray);
      register(1040, parseStringArray);
      register(1041, parseStringArray);
      register(1115, parseDateArray);
      register(1182, parseDateArray);
      register(1185, parseDateArray);
      register(1186, parseInterval);
      register(1187, parseIntervalArray);
      register(17, parseByteA);
      register(114, JSON.parse.bind(JSON));
      register(3802, JSON.parse.bind(JSON));
      register(199, parseJsonArray);
      register(3807, parseJsonArray);
      register(3907, parseStringArray);
      register(2951, parseStringArray);
      register(791, parseStringArray);
      register(1183, parseStringArray);
      register(1270, parseStringArray);
    };
    module2.exports = {
      init
    };
  }
});

// node_modules/pg-int8/index.js
var require_pg_int8 = __commonJS({
  "node_modules/pg-int8/index.js"(exports2, module2) {
    "use strict";
    var BASE = 1e6;
    function readInt8(buffer) {
      var high = buffer.readInt32BE(0);
      var low = buffer.readUInt32BE(4);
      var sign = "";
      if (high < 0) {
        high = ~high + (low === 0);
        low = ~low + 1 >>> 0;
        sign = "-";
      }
      var result = "";
      var carry;
      var t;
      var digits;
      var pad;
      var l;
      var i;
      {
        carry = high % BASE;
        high = high / BASE >>> 0;
        t = 4294967296 * carry + low;
        low = t / BASE >>> 0;
        digits = "" + (t - BASE * low);
        if (low === 0 && high === 0) {
          return sign + digits + result;
        }
        pad = "";
        l = 6 - digits.length;
        for (i = 0; i < l; i++) {
          pad += "0";
        }
        result = pad + digits + result;
      }
      {
        carry = high % BASE;
        high = high / BASE >>> 0;
        t = 4294967296 * carry + low;
        low = t / BASE >>> 0;
        digits = "" + (t - BASE * low);
        if (low === 0 && high === 0) {
          return sign + digits + result;
        }
        pad = "";
        l = 6 - digits.length;
        for (i = 0; i < l; i++) {
          pad += "0";
        }
        result = pad + digits + result;
      }
      {
        carry = high % BASE;
        high = high / BASE >>> 0;
        t = 4294967296 * carry + low;
        low = t / BASE >>> 0;
        digits = "" + (t - BASE * low);
        if (low === 0 && high === 0) {
          return sign + digits + result;
        }
        pad = "";
        l = 6 - digits.length;
        for (i = 0; i < l; i++) {
          pad += "0";
        }
        result = pad + digits + result;
      }
      {
        carry = high % BASE;
        t = 4294967296 * carry + low;
        digits = "" + t % BASE;
        return sign + digits + result;
      }
    }
    module2.exports = readInt8;
  }
});

// node_modules/pg-types/lib/binaryParsers.js
var require_binaryParsers = __commonJS({
  "node_modules/pg-types/lib/binaryParsers.js"(exports2, module2) {
    var parseInt64 = require_pg_int8();
    var parseBits = function(data, bits, offset, invert, callback) {
      offset = offset || 0;
      invert = invert || false;
      callback = callback || function(lastValue, newValue, bits2) {
        return lastValue * Math.pow(2, bits2) + newValue;
      };
      var offsetBytes = offset >> 3;
      var inv = function(value) {
        if (invert) {
          return ~value & 255;
        }
        return value;
      };
      var mask = 255;
      var firstBits = 8 - offset % 8;
      if (bits < firstBits) {
        mask = 255 << 8 - bits & 255;
        firstBits = bits;
      }
      if (offset) {
        mask = mask >> offset % 8;
      }
      var result = 0;
      if (offset % 8 + bits >= 8) {
        result = callback(0, inv(data[offsetBytes]) & mask, firstBits);
      }
      var bytes = bits + offset >> 3;
      for (var i = offsetBytes + 1; i < bytes; i++) {
        result = callback(result, inv(data[i]), 8);
      }
      var lastBits = (bits + offset) % 8;
      if (lastBits > 0) {
        result = callback(result, inv(data[bytes]) >> 8 - lastBits, lastBits);
      }
      return result;
    };
    var parseFloatFromBits = function(data, precisionBits, exponentBits) {
      var bias = Math.pow(2, exponentBits - 1) - 1;
      var sign = parseBits(data, 1);
      var exponent = parseBits(data, exponentBits, 1);
      if (exponent === 0) {
        return 0;
      }
      var precisionBitsCounter = 1;
      var parsePrecisionBits = function(lastValue, newValue, bits) {
        if (lastValue === 0) {
          lastValue = 1;
        }
        for (var i = 1; i <= bits; i++) {
          precisionBitsCounter /= 2;
          if ((newValue & 1 << bits - i) > 0) {
            lastValue += precisionBitsCounter;
          }
        }
        return lastValue;
      };
      var mantissa = parseBits(data, precisionBits, exponentBits + 1, false, parsePrecisionBits);
      if (exponent == Math.pow(2, exponentBits + 1) - 1) {
        if (mantissa === 0) {
          return sign === 0 ? Infinity : -Infinity;
        }
        return NaN;
      }
      return (sign === 0 ? 1 : -1) * Math.pow(2, exponent - bias) * mantissa;
    };
    var parseInt16 = function(value) {
      if (parseBits(value, 1) == 1) {
        return -1 * (parseBits(value, 15, 1, true) + 1);
      }
      return parseBits(value, 15, 1);
    };
    var parseInt32 = function(value) {
      if (parseBits(value, 1) == 1) {
        return -1 * (parseBits(value, 31, 1, true) + 1);
      }
      return parseBits(value, 31, 1);
    };
    var parseFloat32 = function(value) {
      return parseFloatFromBits(value, 23, 8);
    };
    var parseFloat64 = function(value) {
      return parseFloatFromBits(value, 52, 11);
    };
    var parseNumeric = function(value) {
      var sign = parseBits(value, 16, 32);
      if (sign == 49152) {
        return NaN;
      }
      var weight = Math.pow(1e4, parseBits(value, 16, 16));
      var result = 0;
      var digits = [];
      var ndigits = parseBits(value, 16);
      for (var i = 0; i < ndigits; i++) {
        result += parseBits(value, 16, 64 + 16 * i) * weight;
        weight /= 1e4;
      }
      var scale = Math.pow(10, parseBits(value, 16, 48));
      return (sign === 0 ? 1 : -1) * Math.round(result * scale) / scale;
    };
    var parseDate = function(isUTC, value) {
      var sign = parseBits(value, 1);
      var rawValue = parseBits(value, 63, 1);
      var result = new Date((sign === 0 ? 1 : -1) * rawValue / 1e3 + 9466848e5);
      if (!isUTC) {
        result.setTime(result.getTime() + result.getTimezoneOffset() * 6e4);
      }
      result.usec = rawValue % 1e3;
      result.getMicroSeconds = function() {
        return this.usec;
      };
      result.setMicroSeconds = function(value2) {
        this.usec = value2;
      };
      result.getUTCMicroSeconds = function() {
        return this.usec;
      };
      return result;
    };
    var parseArray = function(value) {
      var dim2 = parseBits(value, 32);
      var flags = parseBits(value, 32, 32);
      var elementType = parseBits(value, 32, 64);
      var offset = 96;
      var dims = [];
      for (var i = 0; i < dim2; i++) {
        dims[i] = parseBits(value, 32, offset);
        offset += 32;
        offset += 32;
      }
      var parseElement = function(elementType2) {
        var length = parseBits(value, 32, offset);
        offset += 32;
        if (length == 4294967295) {
          return null;
        }
        var result;
        if (elementType2 == 23 || elementType2 == 20) {
          result = parseBits(value, length * 8, offset);
          offset += length * 8;
          return result;
        } else if (elementType2 == 25) {
          result = value.toString(this.encoding, offset >> 3, (offset += length << 3) >> 3);
          return result;
        } else {
          console.log("ERROR: ElementType not implemented: " + elementType2);
        }
      };
      var parse = function(dimension, elementType2) {
        var array = [];
        var i2;
        if (dimension.length > 1) {
          var count = dimension.shift();
          for (i2 = 0; i2 < count; i2++) {
            array[i2] = parse(dimension, elementType2);
          }
          dimension.unshift(count);
        } else {
          for (i2 = 0; i2 < dimension[0]; i2++) {
            array[i2] = parseElement(elementType2);
          }
        }
        return array;
      };
      return parse(dims, elementType);
    };
    var parseText = function(value) {
      return value.toString("utf8");
    };
    var parseBool = function(value) {
      if (value === null) return null;
      return parseBits(value, 8) > 0;
    };
    var init = function(register) {
      register(20, parseInt64);
      register(21, parseInt16);
      register(23, parseInt32);
      register(26, parseInt32);
      register(1700, parseNumeric);
      register(700, parseFloat32);
      register(701, parseFloat64);
      register(16, parseBool);
      register(1114, parseDate.bind(null, false));
      register(1184, parseDate.bind(null, true));
      register(1e3, parseArray);
      register(1007, parseArray);
      register(1016, parseArray);
      register(1008, parseArray);
      register(1009, parseArray);
      register(25, parseText);
    };
    module2.exports = {
      init
    };
  }
});

// node_modules/pg-types/lib/builtins.js
var require_builtins = __commonJS({
  "node_modules/pg-types/lib/builtins.js"(exports2, module2) {
    module2.exports = {
      BOOL: 16,
      BYTEA: 17,
      CHAR: 18,
      INT8: 20,
      INT2: 21,
      INT4: 23,
      REGPROC: 24,
      TEXT: 25,
      OID: 26,
      TID: 27,
      XID: 28,
      CID: 29,
      JSON: 114,
      XML: 142,
      PG_NODE_TREE: 194,
      SMGR: 210,
      PATH: 602,
      POLYGON: 604,
      CIDR: 650,
      FLOAT4: 700,
      FLOAT8: 701,
      ABSTIME: 702,
      RELTIME: 703,
      TINTERVAL: 704,
      CIRCLE: 718,
      MACADDR8: 774,
      MONEY: 790,
      MACADDR: 829,
      INET: 869,
      ACLITEM: 1033,
      BPCHAR: 1042,
      VARCHAR: 1043,
      DATE: 1082,
      TIME: 1083,
      TIMESTAMP: 1114,
      TIMESTAMPTZ: 1184,
      INTERVAL: 1186,
      TIMETZ: 1266,
      BIT: 1560,
      VARBIT: 1562,
      NUMERIC: 1700,
      REFCURSOR: 1790,
      REGPROCEDURE: 2202,
      REGOPER: 2203,
      REGOPERATOR: 2204,
      REGCLASS: 2205,
      REGTYPE: 2206,
      UUID: 2950,
      TXID_SNAPSHOT: 2970,
      PG_LSN: 3220,
      PG_NDISTINCT: 3361,
      PG_DEPENDENCIES: 3402,
      TSVECTOR: 3614,
      TSQUERY: 3615,
      GTSVECTOR: 3642,
      REGCONFIG: 3734,
      REGDICTIONARY: 3769,
      JSONB: 3802,
      REGNAMESPACE: 4089,
      REGROLE: 4096
    };
  }
});

// node_modules/pg-types/index.js
var require_pg_types = __commonJS({
  "node_modules/pg-types/index.js"(exports2) {
    var textParsers = require_textParsers();
    var binaryParsers = require_binaryParsers();
    var arrayParser = require_arrayParser();
    var builtinTypes = require_builtins();
    exports2.getTypeParser = getTypeParser;
    exports2.setTypeParser = setTypeParser;
    exports2.arrayParser = arrayParser;
    exports2.builtins = builtinTypes;
    var typeParsers = {
      text: {},
      binary: {}
    };
    function noParse(val) {
      return String(val);
    }
    function getTypeParser(oid, format) {
      format = format || "text";
      if (!typeParsers[format]) {
        return noParse;
      }
      return typeParsers[format][oid] || noParse;
    }
    function setTypeParser(oid, format, parseFn) {
      if (typeof format == "function") {
        parseFn = format;
        format = "text";
      }
      typeParsers[format][oid] = parseFn;
    }
    textParsers.init(function(oid, converter) {
      typeParsers.text[oid] = converter;
    });
    binaryParsers.init(function(oid, converter) {
      typeParsers.binary[oid] = converter;
    });
  }
});

// node_modules/pg/lib/defaults.js
var require_defaults = __commonJS({
  "node_modules/pg/lib/defaults.js"(exports2, module2) {
    "use strict";
    var user;
    try {
      user = process.platform === "win32" ? process.env.USERNAME : process.env.USER;
    } catch {
    }
    module2.exports = {
      // database host. defaults to localhost
      host: "localhost",
      // database user's name
      user,
      // name of database to connect
      database: void 0,
      // database user's password
      password: null,
      // a Postgres connection string to be used instead of setting individual connection items
      // NOTE:  Setting this value will cause it to override any other value (such as database or user) defined
      // in the defaults object.
      connectionString: void 0,
      // database port
      port: 5432,
      // number of rows to return at a time from a prepared statement's
      // portal. 0 will return all rows at once
      rows: 0,
      // binary result mode
      binary: false,
      // Connection pool options - see https://github.com/brianc/node-pg-pool
      // number of connections to use in connection pool
      // 0 will disable connection pooling
      max: 10,
      // max milliseconds a client can go unused before it is removed
      // from the pool and destroyed
      idleTimeoutMillis: 3e4,
      client_encoding: "",
      ssl: false,
      // SSL negotiation style: 'postgres' (traditional SSLRequest) or 'direct'
      sslnegotiation: void 0,
      application_name: void 0,
      fallback_application_name: void 0,
      options: void 0,
      parseInputDatesAsUTC: false,
      // max milliseconds any query using this connection will execute for before timing out in error.
      // false=unlimited
      statement_timeout: false,
      // Abort any statement that waits longer than the specified duration in milliseconds while attempting to acquire a lock.
      // false=unlimited
      lock_timeout: false,
      // Terminate any session with an open transaction that has been idle for longer than the specified duration in milliseconds
      // false=unlimited
      idle_in_transaction_session_timeout: false,
      // max milliseconds to wait for query to complete (client side)
      query_timeout: false,
      connect_timeout: 0,
      keepalives: 1,
      keepalives_idle: 0
    };
    var pgTypes = require_pg_types();
    var parseBigInteger = pgTypes.getTypeParser(20, "text");
    var parseBigIntegerArray = pgTypes.getTypeParser(1016, "text");
    module2.exports.__defineSetter__("parseInt8", function(val) {
      pgTypes.setTypeParser(20, "text", val ? pgTypes.getTypeParser(23, "text") : parseBigInteger);
      pgTypes.setTypeParser(1016, "text", val ? pgTypes.getTypeParser(1007, "text") : parseBigIntegerArray);
    });
  }
});

// node_modules/pg/lib/utils.js
var require_utils = __commonJS({
  "node_modules/pg/lib/utils.js"(exports2, module2) {
    "use strict";
    var defaults2 = require_defaults();
    var nodeUtils = require("util");
    var { isDate } = require("util/types");
    var invalidDateDeprecationNotice = nodeUtils.deprecate(
      () => {
      },
      "Sending an invalid date to Postgres is deprecated and will throw an error in the next major version of pg. Ensure any Date object passed as a query parameter is valid.",
      "PG_INVALID_DATE"
    );
    function escapeElement(elementRepresentation) {
      const escaped = elementRepresentation.replace(/\\/g, "\\\\").replace(/"/g, '\\"');
      return '"' + escaped + '"';
    }
    function arrayString(val) {
      let result = "{";
      for (let i = 0; i < val.length; i++) {
        if (i > 0) {
          result += ",";
        }
        let item = val[i];
        if (item == null) {
          result += "NULL";
        } else if (Array.isArray(item)) {
          result += arrayString(item);
        } else if (ArrayBuffer.isView(item)) {
          if (!(item instanceof Buffer)) {
            item = Buffer.from(item.buffer, item.byteOffset, item.byteLength);
          }
          result += "\\\\x" + item.toString("hex");
        } else {
          result += escapeElement(prepareValue(item));
        }
      }
      result += "}";
      return result;
    }
    var prepareValue = function(val, seen) {
      if (val == null) {
        return null;
      }
      if (typeof val === "object") {
        if (val instanceof Buffer) {
          return val;
        }
        if (ArrayBuffer.isView(val)) {
          return Buffer.from(val.buffer, val.byteOffset, val.byteLength);
        }
        if (isDate(val)) {
          if (isNaN(val.getTime())) {
            invalidDateDeprecationNotice();
          }
          if (defaults2.parseInputDatesAsUTC) {
            return dateToStringUTC(val);
          } else {
            return dateToString(val);
          }
        }
        if (Array.isArray(val)) {
          return arrayString(val);
        }
        return prepareObject(val, seen);
      }
      return val.toString();
    };
    function prepareObject(val, seen) {
      if (val && typeof val.toPostgres === "function") {
        seen = seen || [];
        if (seen.indexOf(val) !== -1) {
          throw new Error('circular reference detected while preparing "' + val + '" for query');
        }
        seen.push(val);
        return prepareValue(val.toPostgres(prepareValue), seen);
      }
      return JSON.stringify(val);
    }
    function dateToString(date) {
      let offset = -date.getTimezoneOffset();
      let year = date.getFullYear();
      const isBCYear = year < 1;
      if (isBCYear) year = Math.abs(year) + 1;
      let ret = String(year).padStart(4, "0") + "-" + String(date.getMonth() + 1).padStart(2, "0") + "-" + String(date.getDate()).padStart(2, "0") + "T" + String(date.getHours()).padStart(2, "0") + ":" + String(date.getMinutes()).padStart(2, "0") + ":" + String(date.getSeconds()).padStart(2, "0") + "." + String(date.getMilliseconds()).padStart(3, "0");
      if (offset < 0) {
        ret += "-";
        offset *= -1;
      } else {
        ret += "+";
      }
      ret += String(Math.floor(offset / 60)).padStart(2, "0") + ":" + String(offset % 60).padStart(2, "0");
      if (isBCYear) ret += " BC";
      return ret;
    }
    function dateToStringUTC(date) {
      let year = date.getUTCFullYear();
      const isBCYear = year < 1;
      if (isBCYear) year = Math.abs(year) + 1;
      let ret = String(year).padStart(4, "0") + "-" + String(date.getUTCMonth() + 1).padStart(2, "0") + "-" + String(date.getUTCDate()).padStart(2, "0") + "T" + String(date.getUTCHours()).padStart(2, "0") + ":" + String(date.getUTCMinutes()).padStart(2, "0") + ":" + String(date.getUTCSeconds()).padStart(2, "0") + "." + String(date.getUTCMilliseconds()).padStart(3, "0");
      ret += "+00:00";
      if (isBCYear) ret += " BC";
      return ret;
    }
    function normalizeQueryConfig(config, values, callback) {
      config = typeof config === "string" ? { text: config } : cloneQueryConfig(config);
      if (values) {
        if (typeof values === "function") {
          config.callback = values;
        } else {
          config.values = values;
        }
      }
      if (callback) {
        config.callback = callback;
      }
      return config;
    }
    function cloneQueryConfig(config) {
      if (config == null) {
        return config;
      }
      return Object.defineProperties(Object.create(Object.getPrototypeOf(config)), Object.getOwnPropertyDescriptors(config));
    }
    var escapeIdentifier2 = function(str) {
      return '"' + str.replace(/"/g, '""') + '"';
    };
    var escapeLiteral2 = function(str) {
      let hasBackslash = false;
      let escaped = "'";
      if (str == null) {
        return "''";
      }
      if (typeof str !== "string") {
        return "''";
      }
      for (let i = 0; i < str.length; i++) {
        const c = str[i];
        if (c === "'") {
          escaped += c + c;
        } else if (c === "\\") {
          escaped += c + c;
          hasBackslash = true;
        } else {
          escaped += c;
        }
      }
      escaped += "'";
      if (hasBackslash === true) {
        escaped = " E" + escaped;
      }
      return escaped;
    };
    module2.exports = {
      prepareValue: function prepareValueWrapper(value) {
        return prepareValue(value);
      },
      normalizeQueryConfig,
      escapeIdentifier: escapeIdentifier2,
      escapeLiteral: escapeLiteral2
    };
  }
});

// node_modules/pg/lib/crypto/utils.js
var require_utils2 = __commonJS({
  "node_modules/pg/lib/crypto/utils.js"(exports2, module2) {
    var nodeCrypto = require("crypto");
    module2.exports = {
      postgresMd5PasswordHash,
      randomBytes: randomBytes5,
      deriveKey,
      sha256,
      hashByName,
      hmacSha256,
      md5
    };
    var webCrypto = nodeCrypto.webcrypto || globalThis.crypto;
    var subtleCrypto = webCrypto.subtle;
    var textEncoder = new TextEncoder();
    function randomBytes5(length) {
      return webCrypto.getRandomValues(Buffer.alloc(length));
    }
    async function md5(string) {
      try {
        return nodeCrypto.createHash("md5").update(string, "utf-8").digest("hex");
      } catch (e) {
        const data = typeof string === "string" ? textEncoder.encode(string) : string;
        const hash = await subtleCrypto.digest("MD5", data);
        return Array.from(new Uint8Array(hash)).map((b) => b.toString(16).padStart(2, "0")).join("");
      }
    }
    async function postgresMd5PasswordHash(user, password, salt) {
      const inner = await md5(password + user);
      const outer = await md5(Buffer.concat([Buffer.from(inner), salt]));
      return "md5" + outer;
    }
    async function sha256(text) {
      return await subtleCrypto.digest("SHA-256", text);
    }
    async function hashByName(hashName, text) {
      return await subtleCrypto.digest(hashName, text);
    }
    async function hmacSha256(keyBuffer, msg) {
      const key2 = await subtleCrypto.importKey("raw", keyBuffer, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
      return await subtleCrypto.sign("HMAC", key2, textEncoder.encode(msg));
    }
    async function deriveKey(password, salt, iterations) {
      const key2 = await subtleCrypto.importKey("raw", textEncoder.encode(password), "PBKDF2", false, ["deriveBits"]);
      const params = { name: "PBKDF2", hash: "SHA-256", salt, iterations };
      return await subtleCrypto.deriveBits(params, key2, 32 * 8, ["deriveBits"]);
    }
  }
});

// node_modules/pg/lib/crypto/cert-signatures.js
var require_cert_signatures = __commonJS({
  "node_modules/pg/lib/crypto/cert-signatures.js"(exports2, module2) {
    function x509Error(msg, cert) {
      return new Error("SASL channel binding: " + msg + " when parsing public certificate " + cert.toString("base64"));
    }
    function readASN1Length(data, index) {
      let length = data[index++];
      if (length < 128) return { length, index };
      const lengthBytes = length & 127;
      if (lengthBytes > 4) throw x509Error("bad length", data);
      length = 0;
      for (let i = 0; i < lengthBytes; i++) {
        length = length << 8 | data[index++];
      }
      return { length, index };
    }
    function readASN1OID(data, index) {
      if (data[index++] !== 6) throw x509Error("non-OID data", data);
      const { length: OIDLength, index: indexAfterOIDLength } = readASN1Length(data, index);
      index = indexAfterOIDLength;
      const lastIndex = index + OIDLength;
      const byte1 = data[index++];
      let oid = (byte1 / 40 >> 0) + "." + byte1 % 40;
      while (index < lastIndex) {
        let value = 0;
        while (index < lastIndex) {
          const nextByte = data[index++];
          value = value << 7 | nextByte & 127;
          if (nextByte < 128) break;
        }
        oid += "." + value;
      }
      return { oid, index };
    }
    function expectASN1Seq(data, index) {
      if (data[index++] !== 48) throw x509Error("non-sequence data", data);
      return readASN1Length(data, index);
    }
    function signatureAlgorithmHashFromCertificate(data, index) {
      if (index === void 0) index = 0;
      index = expectASN1Seq(data, index).index;
      const { length: certInfoLength, index: indexAfterCertInfoLength } = expectASN1Seq(data, index);
      index = indexAfterCertInfoLength + certInfoLength;
      index = expectASN1Seq(data, index).index;
      const { oid, index: indexAfterOID } = readASN1OID(data, index);
      switch (oid) {
        // RSA
        case "1.2.840.113549.1.1.4":
          return "MD5";
        case "1.2.840.113549.1.1.5":
          return "SHA-1";
        case "1.2.840.113549.1.1.11":
          return "SHA-256";
        case "1.2.840.113549.1.1.12":
          return "SHA-384";
        case "1.2.840.113549.1.1.13":
          return "SHA-512";
        case "1.2.840.113549.1.1.14":
          return "SHA-224";
        case "1.2.840.113549.1.1.15":
          return "SHA512-224";
        case "1.2.840.113549.1.1.16":
          return "SHA512-256";
        // ECDSA
        case "1.2.840.10045.4.1":
          return "SHA-1";
        case "1.2.840.10045.4.3.1":
          return "SHA-224";
        case "1.2.840.10045.4.3.2":
          return "SHA-256";
        case "1.2.840.10045.4.3.3":
          return "SHA-384";
        case "1.2.840.10045.4.3.4":
          return "SHA-512";
        // RSASSA-PSS: hash is indicated separately
        case "1.2.840.113549.1.1.10": {
          index = indexAfterOID;
          index = expectASN1Seq(data, index).index;
          if (data[index++] !== 160) throw x509Error("non-tag data", data);
          index = readASN1Length(data, index).index;
          index = expectASN1Seq(data, index).index;
          const { oid: hashOID } = readASN1OID(data, index);
          switch (hashOID) {
            // standalone hash OIDs
            case "1.2.840.113549.2.5":
              return "MD5";
            case "1.3.14.3.2.26":
              return "SHA-1";
            case "2.16.840.1.101.3.4.2.1":
              return "SHA-256";
            case "2.16.840.1.101.3.4.2.2":
              return "SHA-384";
            case "2.16.840.1.101.3.4.2.3":
              return "SHA-512";
          }
          throw x509Error("unknown hash OID " + hashOID, data);
        }
        // Ed25519 -- see https://github.com/openssl/openssl/issues/15477
        case "1.3.101.110":
        case "1.3.101.112":
          return "SHA-512";
        // Ed448 -- still not in pg 17.2 (if supported, digest would be SHAKE256 x 64 bytes)
        case "1.3.101.111":
        case "1.3.101.113":
          throw x509Error("Ed448 certificate channel binding is not currently supported by Postgres");
      }
      throw x509Error("unknown OID " + oid, data);
    }
    module2.exports = { signatureAlgorithmHashFromCertificate };
  }
});

// node_modules/pg/lib/crypto/sasl.js
var require_sasl = __commonJS({
  "node_modules/pg/lib/crypto/sasl.js"(exports2, module2) {
    "use strict";
    var crypto2 = require_utils2();
    var { signatureAlgorithmHashFromCertificate } = require_cert_signatures();
    function saslprep(password) {
      const nonAsciiSpace = /[\u00A0\u1680\u2000-\u200B\u202F\u205F\u3000]/g;
      const mappedToNothing = /[\u00AD\u034F\u1806\u180B\u180C\u180D\u200C\u200D\u2060\uFE00-\uFE0F\uFEFF]/g;
      return password.replace(nonAsciiSpace, " ").replace(mappedToNothing, "").normalize("NFKC");
    }
    var DEFAULT_MAX_SCRAM_ITERATIONS = 1e5;
    function startSession(mechanisms, stream, scramMaxIterations = DEFAULT_MAX_SCRAM_ITERATIONS) {
      const candidates = ["SCRAM-SHA-256"];
      if (stream) candidates.unshift("SCRAM-SHA-256-PLUS");
      const mechanism = candidates.find((candidate) => mechanisms.includes(candidate));
      if (!mechanism) {
        throw new Error("SASL: Only mechanism(s) " + candidates.join(" and ") + " are supported");
      }
      if (mechanism === "SCRAM-SHA-256-PLUS" && typeof stream.getPeerCertificate !== "function") {
        throw new Error("SASL: Mechanism SCRAM-SHA-256-PLUS requires a certificate");
      }
      const clientNonce = crypto2.randomBytes(18).toString("base64");
      const gs2Header = mechanism === "SCRAM-SHA-256-PLUS" ? "p=tls-server-end-point" : stream ? "y" : "n";
      return {
        mechanism,
        clientNonce,
        response: gs2Header + ",,n=*,r=" + clientNonce,
        message: "SASLInitialResponse",
        scramMaxIterations
      };
    }
    async function continueSession(session, password, serverData, stream) {
      if (session.message !== "SASLInitialResponse") {
        throw new Error("SASL: Last message was not SASLInitialResponse");
      }
      if (typeof password !== "string") {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: client password must be a string");
      }
      if (password === "") {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: client password must be a non-empty string");
      }
      if (typeof serverData !== "string") {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: serverData must be a string");
      }
      const sv2 = parseServerFirstMessage(serverData);
      if (!sv2.nonce.startsWith(session.clientNonce)) {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: server nonce does not start with client nonce");
      } else if (sv2.nonce.length === session.clientNonce.length) {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: server nonce is too short");
      }
      const scramMaxIterations = typeof session.scramMaxIterations === "number" ? session.scramMaxIterations : DEFAULT_MAX_SCRAM_ITERATIONS;
      if (scramMaxIterations !== 0 && sv2.iteration > scramMaxIterations) {
        throw new Error(
          "SASL: SCRAM-SERVER-FIRST-MESSAGE: iteration count " + sv2.iteration + " exceeds scramMaxIterations of " + scramMaxIterations
        );
      }
      const clientFirstMessageBare = "n=*,r=" + session.clientNonce;
      const serverFirstMessage = "r=" + sv2.nonce + ",s=" + sv2.salt + ",i=" + sv2.iteration;
      let channelBinding = stream ? "eSws" : "biws";
      if (session.mechanism === "SCRAM-SHA-256-PLUS") {
        const peerCert = stream.getPeerCertificate().raw;
        let hashName = signatureAlgorithmHashFromCertificate(peerCert);
        if (hashName === "MD5" || hashName === "SHA-1") hashName = "SHA-256";
        const certHash = await crypto2.hashByName(hashName, peerCert);
        const bindingData = Buffer.concat([Buffer.from("p=tls-server-end-point,,"), Buffer.from(certHash)]);
        channelBinding = bindingData.toString("base64");
      }
      const clientFinalMessageWithoutProof = "c=" + channelBinding + ",r=" + sv2.nonce;
      const authMessage = clientFirstMessageBare + "," + serverFirstMessage + "," + clientFinalMessageWithoutProof;
      const saltBytes = Buffer.from(sv2.salt, "base64");
      const saltedPassword = await crypto2.deriveKey(saslprep(password), saltBytes, sv2.iteration);
      const clientKey = await crypto2.hmacSha256(saltedPassword, "Client Key");
      const storedKey = await crypto2.sha256(clientKey);
      const clientSignature = await crypto2.hmacSha256(storedKey, authMessage);
      const clientProof = xorBuffers(Buffer.from(clientKey), Buffer.from(clientSignature)).toString("base64");
      const serverKey = await crypto2.hmacSha256(saltedPassword, "Server Key");
      const serverSignatureBytes = await crypto2.hmacSha256(serverKey, authMessage);
      session.message = "SASLResponse";
      session.serverSignature = Buffer.from(serverSignatureBytes).toString("base64");
      session.response = clientFinalMessageWithoutProof + ",p=" + clientProof;
    }
    function finalizeSession(session, serverData) {
      if (session.message !== "SASLResponse") {
        throw new Error("SASL: Last message was not SASLResponse");
      }
      if (typeof serverData !== "string") {
        throw new Error("SASL: SCRAM-SERVER-FINAL-MESSAGE: serverData must be a string");
      }
      const { serverSignature } = parseServerFinalMessage(serverData);
      if (serverSignature !== session.serverSignature) {
        throw new Error("SASL: SCRAM-SERVER-FINAL-MESSAGE: server signature does not match");
      }
    }
    function isPrintableChars(text) {
      if (typeof text !== "string") {
        throw new TypeError("SASL: text must be a string");
      }
      return text.split("").map((_, i) => text.charCodeAt(i)).every((c) => c >= 33 && c <= 43 || c >= 45 && c <= 126);
    }
    function isBase64(text) {
      return /^(?:[a-zA-Z0-9+/]{4})*(?:[a-zA-Z0-9+/]{2}==|[a-zA-Z0-9+/]{3}=)?$/.test(text);
    }
    function parseAttributePairs(text) {
      if (typeof text !== "string") {
        throw new TypeError("SASL: attribute pairs text must be a string");
      }
      return new Map(
        text.split(",").map((attrValue) => {
          if (!/^.=/.test(attrValue)) {
            throw new Error("SASL: Invalid attribute pair entry");
          }
          const name = attrValue[0];
          const value = attrValue.substring(2);
          return [name, value];
        })
      );
    }
    function parseServerFirstMessage(data) {
      const attrPairs = parseAttributePairs(data);
      const nonce = attrPairs.get("r");
      if (!nonce) {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: nonce missing");
      } else if (!isPrintableChars(nonce)) {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: nonce must only contain printable characters");
      }
      const salt = attrPairs.get("s");
      if (!salt) {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: salt missing");
      } else if (!isBase64(salt)) {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: salt must be base64");
      }
      const iterationText = attrPairs.get("i");
      if (!iterationText) {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: iteration missing");
      } else if (!/^[1-9][0-9]*$/.test(iterationText)) {
        throw new Error("SASL: SCRAM-SERVER-FIRST-MESSAGE: invalid iteration count");
      }
      const iteration = parseInt(iterationText, 10);
      return {
        nonce,
        salt,
        iteration
      };
    }
    function parseServerFinalMessage(serverData) {
      const attrPairs = parseAttributePairs(serverData);
      const error = attrPairs.get("e");
      const serverSignature = attrPairs.get("v");
      if (error) {
        throw new Error(`SASL: SCRAM-SERVER-FINAL-MESSAGE: server returned error: "${error}"`);
      }
      if (!serverSignature) {
        throw new Error("SASL: SCRAM-SERVER-FINAL-MESSAGE: server signature is missing");
      } else if (!isBase64(serverSignature)) {
        throw new Error("SASL: SCRAM-SERVER-FINAL-MESSAGE: server signature must be base64");
      }
      return {
        serverSignature
      };
    }
    function xorBuffers(a, b) {
      if (!Buffer.isBuffer(a)) {
        throw new TypeError("first argument must be a Buffer");
      }
      if (!Buffer.isBuffer(b)) {
        throw new TypeError("second argument must be a Buffer");
      }
      if (a.length !== b.length) {
        throw new Error("Buffer lengths must match");
      }
      if (a.length === 0) {
        throw new Error("Buffers cannot be empty");
      }
      return Buffer.from(a.map((_, i) => a[i] ^ b[i]));
    }
    module2.exports = {
      startSession,
      continueSession,
      finalizeSession,
      DEFAULT_MAX_SCRAM_ITERATIONS
    };
  }
});

// node_modules/pg/lib/type-overrides.js
var require_type_overrides = __commonJS({
  "node_modules/pg/lib/type-overrides.js"(exports2, module2) {
    "use strict";
    var types2 = require_pg_types();
    function TypeOverrides2(userTypes) {
      this._types = userTypes || types2;
      this.text = {};
      this.binary = {};
    }
    TypeOverrides2.prototype.getOverrides = function(format) {
      switch (format) {
        case "text":
          return this.text;
        case "binary":
          return this.binary;
        default:
          return {};
      }
    };
    TypeOverrides2.prototype.setTypeParser = function(oid, format, parseFn) {
      if (typeof format === "function") {
        parseFn = format;
        format = "text";
      }
      this.getOverrides(format)[oid] = parseFn;
    };
    TypeOverrides2.prototype.getTypeParser = function(oid, format) {
      format = format || "text";
      return this.getOverrides(format)[oid] || this._types.getTypeParser(oid, format);
    };
    module2.exports = TypeOverrides2;
  }
});

// node_modules/pg-connection-string/index.js
var require_pg_connection_string = __commonJS({
  "node_modules/pg-connection-string/index.js"(exports2, module2) {
    "use strict";
    function parse(str, options = {}) {
      if (str.charAt(0) === "/") {
        const config2 = str.split(" ");
        return { host: config2[0], database: config2[1] };
      }
      const config = /* @__PURE__ */ Object.create(null);
      let result;
      let dummyHost = false;
      if (/ |%[^a-f0-9]|%[a-f0-9][^a-f0-9]/i.test(str)) {
        str = encodeURI(str).replace(/%25(\d\d)/g, "%$1");
      }
      try {
        try {
          result = new URL(str, "postgres://base");
        } catch (e) {
          result = new URL(str.replace("@/", "@___DUMMY___/"), "postgres://base");
          dummyHost = true;
        }
      } catch (err) {
        err.input && (err.input = "*****REDACTED*****");
        throw err;
      }
      for (const entry of result.searchParams.entries()) {
        config[entry[0]] = entry[1];
      }
      config.user = config.user || decodeURIComponent(result.username);
      config.password = config.password || decodeURIComponent(result.password);
      if (result.protocol == "socket:") {
        config.host = decodeURI(result.pathname);
        config.database = result.searchParams.get("db");
        config.client_encoding = result.searchParams.get("encoding");
        return config;
      }
      const hostname = (dummyHost ? "" : result.hostname).replace(/^\[(.+)\]$/, "$1");
      if (!config.host) {
        config.host = decodeURIComponent(hostname);
      } else if (hostname && /^%2f/i.test(hostname)) {
        result.pathname = hostname + result.pathname;
      }
      if (!config.port) {
        config.port = result.port;
      }
      const pathname = result.pathname.slice(1) || null;
      config.database = pathname ? decodeURI(pathname) : null;
      if (config.ssl === "true" || config.ssl === "1") {
        config.ssl = true;
      }
      if (config.ssl === "0") {
        config.ssl = false;
      }
      if (config.sslcert || config.sslkey || config.sslrootcert || config.sslmode) {
        config.ssl = {};
      }
      if (config.sslnegotiation === "direct" && config.ssl === void 0) {
        config.ssl = true;
      }
      const fs3 = config.sslcert || config.sslkey || config.sslrootcert ? require("fs") : null;
      if (config.sslcert) {
        config.ssl.cert = fs3.readFileSync(config.sslcert).toString();
      }
      if (config.sslkey) {
        config.ssl.key = fs3.readFileSync(config.sslkey).toString();
      }
      if (config.sslrootcert) {
        config.ssl.ca = fs3.readFileSync(config.sslrootcert).toString();
      }
      if (options.useLibpqCompat && config.uselibpqcompat) {
        throw new Error("Both useLibpqCompat and uselibpqcompat are set. Please use only one of them.");
      }
      if (config.uselibpqcompat === "true" || options.useLibpqCompat) {
        switch (config.sslmode) {
          case "disable": {
            config.ssl = false;
            break;
          }
          case "prefer": {
            config.ssl.rejectUnauthorized = false;
            break;
          }
          case "require": {
            if (config.sslrootcert) {
              config.ssl.checkServerIdentity = function() {
              };
            } else {
              config.ssl.rejectUnauthorized = false;
            }
            break;
          }
          case "verify-ca": {
            if (!config.ssl.ca) {
              throw new Error(
                "SECURITY WARNING: Using sslmode=verify-ca requires specifying a CA with sslrootcert. If a public CA is used, verify-ca allows connections to a server that somebody else may have registered with the CA, making you vulnerable to Man-in-the-Middle attacks. Either specify a custom CA certificate with sslrootcert parameter or use sslmode=verify-full for proper security."
              );
            }
            config.ssl.checkServerIdentity = function() {
            };
            break;
          }
          case "verify-full": {
            break;
          }
        }
      } else {
        switch (config.sslmode) {
          case "disable": {
            config.ssl = false;
            break;
          }
          case "prefer":
          case "require":
          case "verify-ca":
          case "verify-full": {
            if (config.sslmode !== "verify-full") {
              deprecatedSslModeWarning(config.sslmode);
            }
            break;
          }
          case "no-verify": {
            config.ssl.rejectUnauthorized = false;
            break;
          }
        }
      }
      return config;
    }
    function toConnectionOptions(sslConfig) {
      const connectionOptions = Object.entries(sslConfig).reduce((c, [key2, value]) => {
        if (value !== void 0 && value !== null) {
          c[key2] = value;
        }
        return c;
      }, /* @__PURE__ */ Object.create(null));
      return connectionOptions;
    }
    function toClientConfig(config) {
      const poolConfig = Object.entries(config).reduce((c, [key2, value]) => {
        if (key2 === "ssl") {
          const sslConfig = value;
          if (typeof sslConfig === "boolean") {
            c[key2] = sslConfig;
          }
          if (typeof sslConfig === "object") {
            c[key2] = toConnectionOptions(sslConfig);
          }
        } else if (value !== void 0 && value !== null) {
          if (key2 === "port") {
            if (value !== "") {
              const v = parseInt(value, 10);
              if (isNaN(v)) {
                throw new Error(`Invalid ${key2}: ${value}`);
              }
              c[key2] = v;
            }
          } else {
            c[key2] = value;
          }
        }
        return c;
      }, /* @__PURE__ */ Object.create(null));
      return poolConfig;
    }
    function parseIntoClientConfig(str) {
      return toClientConfig(parse(str));
    }
    function deprecatedSslModeWarning(sslmode) {
      if (!deprecatedSslModeWarning.warned && typeof process !== "undefined" && process.emitWarning) {
        deprecatedSslModeWarning.warned = true;
        process.emitWarning(`SECURITY WARNING: The SSL modes 'prefer', 'require', and 'verify-ca' are treated as aliases for 'verify-full'.
In the next major version (pg-connection-string v3.0.0 and pg v9.0.0), these modes will adopt standard libpq semantics, which have weaker security guarantees.

To prepare for this change:
- If you want the current behavior, explicitly use 'sslmode=verify-full'
- If you want libpq compatibility now, use 'uselibpqcompat=true&sslmode=${sslmode}'

See https://www.postgresql.org/docs/current/libpq-ssl.html for libpq SSL mode definitions.`);
      }
    }
    module2.exports = parse;
    parse.parse = parse;
    parse.toClientConfig = toClientConfig;
    parse.parseIntoClientConfig = parseIntoClientConfig;
  }
});

// node_modules/pg/lib/connection-parameters.js
var require_connection_parameters = __commonJS({
  "node_modules/pg/lib/connection-parameters.js"(exports2, module2) {
    "use strict";
    var dns = require("dns");
    var defaults2 = require_defaults();
    var parse = require_pg_connection_string().parse;
    var val = function(key2, config, envVar) {
      if (config[key2]) {
        return config[key2];
      }
      if (envVar === void 0) {
        envVar = process.env["PG" + key2.toUpperCase()];
      } else if (envVar === false) {
      } else {
        envVar = process.env[envVar];
      }
      return envVar || defaults2[key2];
    };
    var readSSLConfigFromEnvironment = function() {
      switch (process.env.PGSSLMODE) {
        case "disable":
          return false;
        case "prefer":
        case "require":
        case "verify-ca":
        case "verify-full":
          return true;
        case "no-verify":
          return { rejectUnauthorized: false };
      }
      return defaults2.ssl;
    };
    var quoteParamValue = function(value) {
      return "'" + ("" + value).replace(/\\/g, "\\\\").replace(/'/g, "\\'") + "'";
    };
    var add = function(params, config, paramName) {
      const value = config[paramName];
      if (value !== void 0 && value !== null) {
        params.push(paramName + "=" + quoteParamValue(value));
      }
    };
    var ConnectionParameters = class {
      constructor(config) {
        config = typeof config === "string" ? parse(config) : config || {};
        if (config.connectionString) {
          config = Object.assign({}, config, parse(config.connectionString));
        }
        this.user = val("user", config);
        this.database = val("database", config);
        if (this.database === void 0) {
          this.database = this.user;
        }
        this.port = parseInt(val("port", config), 10);
        this.host = val("host", config);
        Object.defineProperty(this, "password", {
          configurable: true,
          enumerable: false,
          writable: true,
          value: val("password", config)
        });
        this.binary = val("binary", config);
        this.options = val("options", config);
        this.ssl = typeof config.ssl === "undefined" ? readSSLConfigFromEnvironment() : config.ssl;
        if (typeof this.ssl === "string") {
          if (this.ssl === "true") {
            this.ssl = true;
          }
        }
        if (this.ssl === "no-verify") {
          this.ssl = { rejectUnauthorized: false };
        }
        if (this.ssl && this.ssl.key) {
          Object.defineProperty(this.ssl, "key", {
            enumerable: false
          });
        }
        this.sslnegotiation = val("sslnegotiation", config, "PGSSLNEGOTIATION");
        if (this.sslnegotiation !== void 0 && this.sslnegotiation !== "postgres" && this.sslnegotiation !== "direct") {
          throw new Error(
            `Invalid sslnegotiation value: "${this.sslnegotiation}". Valid values are "postgres" and "direct".`
          );
        }
        if (this.sslnegotiation === "direct" && !this.ssl) {
          throw new Error("sslnegotiation=direct requires SSL to be enabled");
        }
        this.client_encoding = val("client_encoding", config);
        this.replication = val("replication", config);
        this.isDomainSocket = !(this.host || "").indexOf("/");
        this.application_name = val("application_name", config, "PGAPPNAME");
        this.fallback_application_name = val("fallback_application_name", config, false);
        this.statement_timeout = val("statement_timeout", config, false);
        this.lock_timeout = val("lock_timeout", config, false);
        this.idle_in_transaction_session_timeout = val("idle_in_transaction_session_timeout", config, false);
        this.query_timeout = val("query_timeout", config, false);
        if (config.connectionTimeoutMillis === void 0) {
          this.connect_timeout = process.env.PGCONNECT_TIMEOUT || 0;
        } else {
          this.connect_timeout = Math.floor(config.connectionTimeoutMillis / 1e3);
        }
        if (config.keepAlive === false) {
          this.keepalives = 0;
        } else if (config.keepAlive === true) {
          this.keepalives = 1;
        }
        if (typeof config.keepAliveInitialDelayMillis === "number") {
          this.keepalives_idle = Math.floor(config.keepAliveInitialDelayMillis / 1e3);
        }
      }
      getLibpqConnectionString(cb) {
        const params = [];
        add(params, this, "user");
        add(params, this, "password");
        add(params, this, "port");
        add(params, this, "application_name");
        add(params, this, "fallback_application_name");
        add(params, this, "connect_timeout");
        add(params, this, "options");
        const ssl = typeof this.ssl === "object" ? this.ssl : this.ssl ? { sslmode: this.ssl } : {};
        add(params, ssl, "sslmode");
        add(params, ssl, "sslca");
        add(params, ssl, "sslkey");
        add(params, ssl, "sslcert");
        add(params, ssl, "sslrootcert");
        add(params, this, "sslnegotiation");
        if (this.database) {
          params.push("dbname=" + quoteParamValue(this.database));
        }
        if (this.replication) {
          params.push("replication=" + quoteParamValue(this.replication));
        }
        if (this.host) {
          params.push("host=" + quoteParamValue(this.host));
        }
        if (this.isDomainSocket) {
          return cb(null, params.join(" "));
        }
        if (this.client_encoding) {
          params.push("client_encoding=" + quoteParamValue(this.client_encoding));
        }
        dns.lookup(this.host, function(err, address) {
          if (err) return cb(err, null);
          params.push("hostaddr=" + quoteParamValue(address));
          return cb(null, params.join(" "));
        });
      }
    };
    module2.exports = ConnectionParameters;
  }
});

// node_modules/pg/lib/result.js
var require_result = __commonJS({
  "node_modules/pg/lib/result.js"(exports2, module2) {
    "use strict";
    var types2 = require_pg_types();
    var matchRegexp = /^([A-Za-z]+)(?: (\d+))?(?: (\d+))?/;
    var Result2 = class {
      constructor(rowMode, types3) {
        this.command = null;
        this.rowCount = null;
        this.oid = null;
        this.rows = [];
        this.fields = [];
        this._parsers = void 0;
        this._types = types3;
        this.RowCtor = null;
        this.rowAsArray = rowMode === "array";
        if (this.rowAsArray) {
          this.parseRow = this._parseRowAsArray;
        }
        this._prebuiltEmptyResultObject = null;
      }
      // adds a command complete message
      addCommandComplete(msg) {
        let match;
        if (msg.text) {
          match = matchRegexp.exec(msg.text);
        } else {
          match = matchRegexp.exec(msg.command);
        }
        if (match) {
          this.command = match[1];
          if (match[3]) {
            this.oid = parseInt(match[2], 10);
            this.rowCount = parseInt(match[3], 10);
          } else if (match[2]) {
            this.rowCount = parseInt(match[2], 10);
          }
        }
      }
      _parseRowAsArray(rowData) {
        const row = new Array(rowData.length);
        for (let i = 0, len = rowData.length; i < len; i++) {
          const rawValue = rowData[i];
          if (rawValue !== null) {
            row[i] = this._parsers[i](rawValue);
          } else {
            row[i] = null;
          }
        }
        return row;
      }
      parseRow(rowData) {
        const row = { ...this._prebuiltEmptyResultObject };
        for (let i = 0, len = rowData.length; i < len; i++) {
          const rawValue = rowData[i];
          const field = this.fields[i].name;
          if (rawValue !== null) {
            const v = this.fields[i].format === "binary" ? Buffer.from(rawValue) : rawValue;
            row[field] = this._parsers[i](v);
          } else {
            row[field] = null;
          }
        }
        return row;
      }
      addRow(row) {
        this.rows.push(row);
      }
      addFields(fieldDescriptions) {
        this.fields = fieldDescriptions;
        if (this.fields.length) {
          this._parsers = new Array(fieldDescriptions.length);
        }
        const row = /* @__PURE__ */ Object.create(null);
        for (let i = 0; i < fieldDescriptions.length; i++) {
          const desc = fieldDescriptions[i];
          row[desc.name] = null;
          if (this._types) {
            this._parsers[i] = this._types.getTypeParser(desc.dataTypeID, desc.format || "text");
          } else {
            this._parsers[i] = types2.getTypeParser(desc.dataTypeID, desc.format || "text");
          }
        }
        this._prebuiltEmptyResultObject = { ...row };
      }
    };
    module2.exports = Result2;
  }
});

// node_modules/pg/lib/query.js
var require_query = __commonJS({
  "node_modules/pg/lib/query.js"(exports2, module2) {
    "use strict";
    var { EventEmitter } = require("events");
    var Result2 = require_result();
    var utils = require_utils();
    var Query2 = class extends EventEmitter {
      constructor(config, values, callback) {
        super();
        config = utils.normalizeQueryConfig(config, values, callback);
        this.text = config.text;
        this.values = config.values;
        this.rows = config.rows;
        this.types = config.types;
        this.name = config.name;
        this.queryMode = config.queryMode;
        this.binary = config.binary;
        this.portal = config.portal || "";
        this.callback = config.callback;
        this._rowMode = config.rowMode;
        if (process.domain && config.callback) {
          this.callback = process.domain.bind(config.callback);
        }
        this._result = new Result2(this._rowMode, this.types);
        this._results = this._result;
        this._canceledDueToError = false;
      }
      requiresPreparation() {
        if (this.queryMode === "extended") {
          return true;
        }
        if (this.name) {
          return true;
        }
        if (this.rows) {
          return true;
        }
        if (!this.text) {
          return false;
        }
        if (!this.values) {
          return false;
        }
        return this.values.length > 0;
      }
      _checkForMultirow() {
        if (this._result.command) {
          if (!Array.isArray(this._results)) {
            this._results = [this._result];
          }
          this._result = new Result2(this._rowMode, this._result._types);
          this._results.push(this._result);
        }
      }
      // associates row metadata from the supplied
      // message with this query object
      // metadata used when parsing row results
      handleRowDescription(msg) {
        this._checkForMultirow();
        this._result.addFields(msg.fields);
        this._accumulateRows = this.callback || !this.listeners("row").length;
      }
      handleDataRow(msg) {
        let row;
        if (this._canceledDueToError) {
          return;
        }
        try {
          row = this._result.parseRow(msg.fields);
        } catch (err) {
          this._canceledDueToError = err;
          return;
        }
        this.emit("row", row, this._result);
        if (this._accumulateRows) {
          this._result.addRow(row);
        }
      }
      handleCommandComplete(msg, connection) {
        this._checkForMultirow();
        this._result.addCommandComplete(msg);
        if (this.rows) {
          connection.sync();
        }
      }
      // if a named prepared statement is created with empty query text
      // the backend will send an emptyQuery message but *not* a command complete message
      // since we pipeline sync immediately after execute we don't need to do anything here
      // unless we have rows specified, in which case we did not pipeline the initial sync call
      handleEmptyQuery(connection) {
        if (this.rows) {
          connection.sync();
        }
      }
      handleError(err, connection) {
        if (this._canceledDueToError) {
          err = this._canceledDueToError;
          this._canceledDueToError = false;
        }
        if (this.callback) {
          return this.callback(err);
        }
        this.emit("error", err);
      }
      handleReadyForQuery(con) {
        if (this._canceledDueToError) {
          return this.handleError(this._canceledDueToError, con);
        }
        if (this.callback) {
          try {
            this.callback(null, this._results);
          } catch (err) {
            process.nextTick(() => {
              throw err;
            });
          }
        }
        this.emit("end", this._results);
      }
      submit(connection) {
        if (typeof this.text !== "string" && typeof this.name !== "string") {
          return new Error("A query must have either text or a name. Supplying neither is unsupported.");
        }
        const previous = connection.parsedStatements[this.name] || connection.submittedNamedStatements[this.name];
        if (this.text && previous && this.text !== previous) {
          return new Error(`Prepared statements must be unique - '${this.name}' was used for a different statement`);
        }
        if (this.values && !Array.isArray(this.values)) {
          return new Error("Query values must be an array");
        }
        if (this.requiresPreparation()) {
          connection.stream.cork && connection.stream.cork();
          try {
            this.prepare(connection);
          } finally {
            connection.stream.uncork && connection.stream.uncork();
          }
        } else {
          connection.query(this.text);
        }
        return null;
      }
      hasBeenParsed(connection) {
        return this.name && (connection.parsedStatements[this.name] !== void 0 || connection.submittedNamedStatements[this.name] !== void 0);
      }
      handlePortalSuspended(connection) {
        this._getRows(connection, this.rows);
      }
      _getRows(connection, rows) {
        connection.execute({
          portal: this.portal,
          rows
        });
        if (!rows) {
          connection.sync();
        } else {
          connection.flush();
        }
      }
      // http://developer.postgresql.org/pgdocs/postgres/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY
      prepare(connection) {
        if (!this.hasBeenParsed(connection)) {
          connection.parse({
            text: this.text,
            name: this.name,
            types: this.types
          });
          if (this.name) {
            connection.submittedNamedStatements[this.name] = this.text;
          }
        }
        try {
          connection.bind({
            portal: this.portal,
            statement: this.name,
            values: this.values,
            binary: this.binary,
            valueMapper: utils.prepareValue
          });
        } catch (err) {
          connection.close({ type: "S", name: this.name });
          connection.sync();
          this.handleError(err, connection);
          return;
        }
        connection.describe({
          type: "P",
          name: this.portal || ""
        });
        this._getRows(connection, this.rows);
      }
      handleCopyInResponse(connection) {
        connection.sendCopyFail("No source stream defined");
      }
      handleCopyData(msg, connection) {
      }
    };
    module2.exports = Query2;
  }
});

// node_modules/pg-protocol/dist/messages.js
var require_messages = __commonJS({
  "node_modules/pg-protocol/dist/messages.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.NoticeMessage = exports2.DataRowMessage = exports2.CommandCompleteMessage = exports2.ReadyForQueryMessage = exports2.NotificationResponseMessage = exports2.BackendKeyDataMessage = exports2.AuthenticationMD5Password = exports2.ParameterStatusMessage = exports2.ParameterDescriptionMessage = exports2.RowDescriptionMessage = exports2.Field = exports2.CopyResponse = exports2.CopyDataMessage = exports2.DatabaseError = exports2.copyDone = exports2.emptyQuery = exports2.replicationStart = exports2.portalSuspended = exports2.noData = exports2.closeComplete = exports2.bindComplete = exports2.parseComplete = void 0;
    exports2.parseComplete = {
      name: "parseComplete",
      length: 5
    };
    exports2.bindComplete = {
      name: "bindComplete",
      length: 5
    };
    exports2.closeComplete = {
      name: "closeComplete",
      length: 5
    };
    exports2.noData = {
      name: "noData",
      length: 5
    };
    exports2.portalSuspended = {
      name: "portalSuspended",
      length: 5
    };
    exports2.replicationStart = {
      name: "replicationStart",
      length: 4
    };
    exports2.emptyQuery = {
      name: "emptyQuery",
      length: 4
    };
    exports2.copyDone = {
      name: "copyDone",
      length: 4
    };
    var DatabaseError2 = class extends Error {
      constructor(message, length, name) {
        super(message);
        this.length = length;
        this.name = name;
      }
    };
    exports2.DatabaseError = DatabaseError2;
    var CopyDataMessage = class {
      constructor(length, chunk) {
        this.length = length;
        this.chunk = chunk;
        this.name = "copyData";
      }
    };
    exports2.CopyDataMessage = CopyDataMessage;
    var CopyResponse = class {
      constructor(length, name, binary, columnCount) {
        this.length = length;
        this.name = name;
        this.binary = binary;
        this.columnTypes = new Array(columnCount);
      }
    };
    exports2.CopyResponse = CopyResponse;
    var Field = class {
      constructor(name, tableID, columnID, dataTypeID, dataTypeSize, dataTypeModifier, format) {
        this.name = name;
        this.tableID = tableID;
        this.columnID = columnID;
        this.dataTypeID = dataTypeID;
        this.dataTypeSize = dataTypeSize;
        this.dataTypeModifier = dataTypeModifier;
        this.format = format;
      }
    };
    exports2.Field = Field;
    var RowDescriptionMessage = class {
      constructor(length, fieldCount) {
        this.length = length;
        this.fieldCount = fieldCount;
        this.name = "rowDescription";
        this.fields = new Array(this.fieldCount);
      }
    };
    exports2.RowDescriptionMessage = RowDescriptionMessage;
    var ParameterDescriptionMessage = class {
      constructor(length, parameterCount) {
        this.length = length;
        this.parameterCount = parameterCount;
        this.name = "parameterDescription";
        this.dataTypeIDs = new Array(this.parameterCount);
      }
    };
    exports2.ParameterDescriptionMessage = ParameterDescriptionMessage;
    var ParameterStatusMessage = class {
      constructor(length, parameterName, parameterValue) {
        this.length = length;
        this.parameterName = parameterName;
        this.parameterValue = parameterValue;
        this.name = "parameterStatus";
      }
    };
    exports2.ParameterStatusMessage = ParameterStatusMessage;
    var AuthenticationMD5Password = class {
      constructor(length, salt) {
        this.length = length;
        this.salt = salt;
        this.name = "authenticationMD5Password";
      }
    };
    exports2.AuthenticationMD5Password = AuthenticationMD5Password;
    var BackendKeyDataMessage = class {
      constructor(length, processID, secretKey) {
        this.length = length;
        this.processID = processID;
        this.secretKey = secretKey;
        this.name = "backendKeyData";
      }
    };
    exports2.BackendKeyDataMessage = BackendKeyDataMessage;
    var NotificationResponseMessage = class {
      constructor(length, processId, channel, payload) {
        this.length = length;
        this.processId = processId;
        this.channel = channel;
        this.payload = payload;
        this.name = "notification";
      }
    };
    exports2.NotificationResponseMessage = NotificationResponseMessage;
    var ReadyForQueryMessage = class {
      constructor(length, status) {
        this.length = length;
        this.status = status;
        this.name = "readyForQuery";
      }
    };
    exports2.ReadyForQueryMessage = ReadyForQueryMessage;
    var CommandCompleteMessage = class {
      constructor(length, text) {
        this.length = length;
        this.text = text;
        this.name = "commandComplete";
      }
    };
    exports2.CommandCompleteMessage = CommandCompleteMessage;
    var DataRowMessage = class {
      constructor(length, fields) {
        this.length = length;
        this.fields = fields;
        this.name = "dataRow";
        this.fieldCount = fields.length;
      }
    };
    exports2.DataRowMessage = DataRowMessage;
    var NoticeMessage = class {
      constructor(length, message) {
        this.length = length;
        this.message = message;
        this.name = "notice";
      }
    };
    exports2.NoticeMessage = NoticeMessage;
  }
});

// node_modules/pg-protocol/dist/buffer-writer.js
var require_buffer_writer = __commonJS({
  "node_modules/pg-protocol/dist/buffer-writer.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.Writer = void 0;
    var Writer = class {
      constructor(size = 256) {
        this.size = size;
        this.offset = 5;
        this.headerPosition = 0;
        this.buffer = Buffer.allocUnsafe(size);
      }
      ensure(size) {
        const remaining = this.buffer.length - this.offset;
        if (remaining < size) {
          const oldBuffer = this.buffer;
          const newSize = oldBuffer.length + (oldBuffer.length >> 1) + size;
          this.buffer = Buffer.allocUnsafe(newSize);
          oldBuffer.copy(this.buffer, 0, 0, this.offset);
        }
      }
      addInt32(num2) {
        this.ensure(4);
        this.buffer[this.offset++] = num2 >>> 24 & 255;
        this.buffer[this.offset++] = num2 >>> 16 & 255;
        this.buffer[this.offset++] = num2 >>> 8 & 255;
        this.buffer[this.offset++] = num2 >>> 0 & 255;
        return this;
      }
      addInt16(num2) {
        this.ensure(2);
        this.buffer[this.offset++] = num2 >>> 8 & 255;
        this.buffer[this.offset++] = num2 >>> 0 & 255;
        return this;
      }
      addCString(string) {
        if (!string) {
          this.ensure(1);
        } else {
          const len = Buffer.byteLength(string);
          this.ensure(len + 1);
          this.buffer.write(string, this.offset, "utf-8");
          this.offset += len;
        }
        this.buffer[this.offset++] = 0;
        return this;
      }
      addString(string = "") {
        const len = Buffer.byteLength(string);
        this.ensure(len);
        this.buffer.write(string, this.offset);
        this.offset += len;
        return this;
      }
      // Write an Int32 byte-length prefix immediately followed by the string's UTF-8
      // bytes. Postgres' Bind wire format prefixes every parameter with its length,
      // and doing it in one method computes Buffer.byteLength ONCE — the previous
      // `addInt32(Buffer.byteLength(s)).addString(s)` pairing scanned the string
      // three times (byteLength for the prefix, byteLength again inside addString,
      // then the encode), which is costly for large text parameters.
      addInt32PrefixedString(string) {
        const len = Buffer.byteLength(string);
        this.ensure(4 + len);
        const buffer = this.buffer;
        let offset = this.offset;
        buffer[offset++] = len >>> 24 & 255;
        buffer[offset++] = len >>> 16 & 255;
        buffer[offset++] = len >>> 8 & 255;
        buffer[offset++] = len >>> 0 & 255;
        buffer.write(string, offset, "utf-8");
        this.offset = offset + len;
        return this;
      }
      add(otherBuffer) {
        this.ensure(otherBuffer.length);
        otherBuffer.copy(this.buffer, this.offset);
        this.offset += otherBuffer.length;
        return this;
      }
      /**
       * Appends an uninitialized block of {@link size} bytes to the buffer and returns its offset.
       */
      reserveUnsafe(size) {
        const offset = this.offset;
        this.ensure(size);
        this.offset += size;
        return offset;
      }
      join(code2) {
        if (code2) {
          this.buffer[this.headerPosition] = code2;
          const length = this.offset - (this.headerPosition + 1);
          this.buffer.writeInt32BE(length, this.headerPosition + 1);
        }
        return this.buffer.slice(code2 ? 0 : 5, this.offset);
      }
      flush(code2) {
        const result = this.join(code2);
        this.offset = 5;
        this.headerPosition = 0;
        this.buffer = Buffer.allocUnsafe(this.size);
        return result;
      }
      clear() {
        this.offset = 5;
        this.headerPosition = 0;
      }
    };
    exports2.Writer = Writer;
  }
});

// node_modules/pg-protocol/dist/serializer.js
var require_serializer = __commonJS({
  "node_modules/pg-protocol/dist/serializer.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.serialize = void 0;
    var buffer_writer_1 = require_buffer_writer();
    var writer = new buffer_writer_1.Writer();
    var startup = (opts) => {
      writer.addInt16(3).addInt16(0);
      for (const key2 of Object.keys(opts)) {
        writer.addCString(key2).addCString(opts[key2]);
      }
      writer.addCString("client_encoding").addCString("UTF8");
      const bodyBuffer = writer.addCString("").flush();
      const length = bodyBuffer.length + 4;
      return new buffer_writer_1.Writer().addInt32(length).add(bodyBuffer).flush();
    };
    var requestSsl = () => {
      const response = Buffer.allocUnsafe(8);
      response.writeInt32BE(8, 0);
      response.writeInt32BE(80877103, 4);
      return response;
    };
    var password = (password2) => {
      return writer.addCString(password2).flush(
        112
        /* code.startup */
      );
    };
    var sendSASLInitialResponseMessage = function(mechanism, initialResponse) {
      writer.addCString(mechanism).addInt32PrefixedString(initialResponse);
      return writer.flush(
        112
        /* code.startup */
      );
    };
    var sendSCRAMClientFinalMessage = function(additionalData) {
      return writer.addString(additionalData).flush(
        112
        /* code.startup */
      );
    };
    var query = (text) => {
      return writer.addCString(text).flush(
        81
        /* code.query */
      );
    };
    var emptyArray = [];
    var parse = (query2) => {
      const name = query2.name || "";
      if (name.length > 63) {
        console.error("Warning! Postgres only supports 63 characters for query names.");
        console.error("You supplied %s (%s)", name, name.length);
        console.error("This can cause conflicts and silent errors executing queries");
      }
      const types2 = query2.types || emptyArray;
      const len = types2.length;
      const buffer = writer.addCString(name).addCString(query2.text).addInt16(len);
      for (let i = 0; i < len; i++) {
        buffer.addInt32(types2[i]);
      }
      return writer.flush(
        80
        /* code.parse */
      );
    };
    var writeValues = function(values, valueMapper, formatsOffset) {
      const len = values.length;
      for (let i = 0; i < len; i++) {
        const mappedVal = valueMapper ? valueMapper(values[i], i) : values[i];
        let formatByte = 0;
        if (mappedVal == null) {
          writer.addInt32(-1);
        } else if (mappedVal instanceof Buffer) {
          formatByte = 1;
          writer.addInt32(mappedVal.length);
          writer.add(mappedVal);
        } else {
          writer.addInt32PrefixedString(mappedVal);
        }
        const buf = writer.buffer;
        buf[formatsOffset++] = 0;
        buf[formatsOffset++] = formatByte;
      }
    };
    var bind = (config = {}) => {
      const portal = config.portal || "";
      const statement = config.statement || "";
      const binary = config.binary || false;
      const values = config.values || emptyArray;
      const len = values.length;
      writer.addCString(portal).addCString(statement);
      writer.addInt16(len);
      const formatsOffset = writer.reserveUnsafe(len * 2);
      writer.addInt16(len);
      try {
        writeValues(values, config.valueMapper, formatsOffset);
      } catch (err) {
        writer.clear();
        throw err;
      }
      writer.addInt16(1);
      writer.addInt16(
        binary ? 1 : 0
        /* ParamType.STRING */
      );
      return writer.flush(
        66
        /* code.bind */
      );
    };
    var emptyExecute = Buffer.from([69, 0, 0, 0, 9, 0, 0, 0, 0, 0]);
    var execute = (config) => {
      if (!config || !config.portal && !config.rows) {
        return emptyExecute;
      }
      const portal = config.portal || "";
      const rows = config.rows || 0;
      const portalLength = Buffer.byteLength(portal);
      const len = 4 + portalLength + 1 + 4;
      const buff = Buffer.allocUnsafe(1 + len);
      buff[0] = 69;
      buff.writeInt32BE(len, 1);
      buff.write(portal, 5, "utf-8");
      buff[portalLength + 5] = 0;
      buff.writeUInt32BE(rows, buff.length - 4);
      return buff;
    };
    var cancel = (processID, secretKey) => {
      const buffer = Buffer.allocUnsafe(16);
      buffer.writeInt32BE(16, 0);
      buffer.writeInt16BE(1234, 4);
      buffer.writeInt16BE(5678, 6);
      buffer.writeInt32BE(processID, 8);
      buffer.writeInt32BE(secretKey, 12);
      return buffer;
    };
    var cstringMessage = (code2, string) => {
      const stringLen = Buffer.byteLength(string);
      const len = 4 + stringLen + 1;
      const buffer = Buffer.allocUnsafe(1 + len);
      buffer[0] = code2;
      buffer.writeInt32BE(len, 1);
      buffer.write(string, 5, "utf-8");
      buffer[len] = 0;
      return buffer;
    };
    var emptyDescribePortal = writer.addCString("P").flush(
      68
      /* code.describe */
    );
    var emptyDescribeStatement = writer.addCString("S").flush(
      68
      /* code.describe */
    );
    var describe = (msg) => {
      return msg.name ? cstringMessage(68, `${msg.type}${msg.name || ""}`) : msg.type === "P" ? emptyDescribePortal : emptyDescribeStatement;
    };
    var close = (msg) => {
      const text = `${msg.type}${msg.name || ""}`;
      return cstringMessage(67, text);
    };
    var copyData = (chunk) => {
      return writer.add(chunk).flush(
        100
        /* code.copyFromChunk */
      );
    };
    var copyFail = (message) => {
      return cstringMessage(102, message);
    };
    var codeOnlyBuffer = (code2) => Buffer.from([code2, 0, 0, 0, 4]);
    var flushBuffer = codeOnlyBuffer(
      72
      /* code.flush */
    );
    var syncBuffer = codeOnlyBuffer(
      83
      /* code.sync */
    );
    var endBuffer = codeOnlyBuffer(
      88
      /* code.end */
    );
    var copyDoneBuffer = codeOnlyBuffer(
      99
      /* code.copyDone */
    );
    var serialize = {
      startup,
      password,
      requestSsl,
      sendSASLInitialResponseMessage,
      sendSCRAMClientFinalMessage,
      query,
      parse,
      bind,
      execute,
      describe,
      close,
      flush: () => flushBuffer,
      sync: () => syncBuffer,
      end: () => endBuffer,
      copyData,
      copyDone: () => copyDoneBuffer,
      copyFail,
      cancel
    };
    exports2.serialize = serialize;
  }
});

// node_modules/pg-protocol/dist/buffer-reader.js
var require_buffer_reader = __commonJS({
  "node_modules/pg-protocol/dist/buffer-reader.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.BufferReader = void 0;
    var BufferReader = class {
      constructor(offset = 0) {
        this.offset = offset;
        this.buffer = Buffer.allocUnsafe(0);
        this.encoding = "utf-8";
      }
      setBuffer(offset, buffer) {
        this.offset = offset;
        this.buffer = buffer;
      }
      int16() {
        const result = this.buffer.readInt16BE(this.offset);
        this.offset += 2;
        return result;
      }
      byte() {
        const result = this.buffer[this.offset];
        this.offset++;
        return result;
      }
      int32() {
        const result = this.buffer.readInt32BE(this.offset);
        this.offset += 4;
        return result;
      }
      uint32() {
        const result = this.buffer.readUInt32BE(this.offset);
        this.offset += 4;
        return result;
      }
      string(length) {
        const result = this.buffer.toString(this.encoding, this.offset, this.offset + length);
        this.offset += length;
        return result;
      }
      cstring() {
        const start = this.offset;
        let end = start;
        while (this.buffer[end++]) {
        }
        this.offset = end;
        return this.buffer.toString(this.encoding, start, end - 1);
      }
      bytes(length) {
        const result = this.buffer.slice(this.offset, this.offset + length);
        this.offset += length;
        return result;
      }
    };
    exports2.BufferReader = BufferReader;
  }
});

// node_modules/pg-protocol/dist/parser.js
var require_parser = __commonJS({
  "node_modules/pg-protocol/dist/parser.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.Parser = void 0;
    var messages_1 = require_messages();
    var buffer_reader_1 = require_buffer_reader();
    var CODE_LENGTH = 1;
    var LEN_LENGTH = 4;
    var HEADER_LENGTH = CODE_LENGTH + LEN_LENGTH;
    var LATEINIT_LENGTH = -1;
    var emptyBuffer = Buffer.allocUnsafe(0);
    var Parser = class {
      constructor(opts) {
        this.buffer = emptyBuffer;
        this.bufferLength = 0;
        this.bufferOffset = 0;
        this.reader = new buffer_reader_1.BufferReader();
        if ((opts === null || opts === void 0 ? void 0 : opts.mode) === "binary") {
          throw new Error("Binary mode not supported yet");
        }
        this.mode = (opts === null || opts === void 0 ? void 0 : opts.mode) || "text";
      }
      parse(buffer, callback) {
        this.mergeBuffer(buffer);
        const bufferFullLength = this.bufferOffset + this.bufferLength;
        let offset = this.bufferOffset;
        while (offset + HEADER_LENGTH <= bufferFullLength) {
          const code2 = this.buffer[offset];
          const length = this.buffer.readUInt32BE(offset + CODE_LENGTH);
          const fullMessageLength = CODE_LENGTH + length;
          if (fullMessageLength + offset <= bufferFullLength) {
            const message = this.handlePacket(offset + HEADER_LENGTH, code2, length, this.buffer);
            callback(message);
            offset += fullMessageLength;
          } else {
            break;
          }
        }
        if (offset === bufferFullLength) {
          this.buffer = emptyBuffer;
          this.bufferLength = 0;
          this.bufferOffset = 0;
        } else {
          this.bufferLength = bufferFullLength - offset;
          this.bufferOffset = offset;
        }
      }
      mergeBuffer(buffer) {
        if (this.bufferLength > 0) {
          const newLength = this.bufferLength + buffer.byteLength;
          const newFullLength = newLength + this.bufferOffset;
          if (newFullLength > this.buffer.byteLength) {
            let newBuffer;
            if (newLength <= this.buffer.byteLength && this.bufferOffset >= this.bufferLength) {
              newBuffer = this.buffer;
            } else {
              let newBufferLength = this.buffer.byteLength * 2;
              while (newLength >= newBufferLength) {
                newBufferLength *= 2;
              }
              newBuffer = Buffer.allocUnsafe(newBufferLength);
            }
            this.buffer.copy(newBuffer, 0, this.bufferOffset, this.bufferOffset + this.bufferLength);
            this.buffer = newBuffer;
            this.bufferOffset = 0;
          }
          buffer.copy(this.buffer, this.bufferOffset + this.bufferLength);
          this.bufferLength = newLength;
        } else {
          this.buffer = buffer;
          this.bufferOffset = 0;
          this.bufferLength = buffer.byteLength;
        }
      }
      handlePacket(offset, code2, length, bytes) {
        const { reader } = this;
        reader.setBuffer(offset, bytes);
        let message;
        switch (code2) {
          case 50:
            message = messages_1.bindComplete;
            break;
          case 49:
            message = messages_1.parseComplete;
            break;
          case 51:
            message = messages_1.closeComplete;
            break;
          case 110:
            message = messages_1.noData;
            break;
          case 115:
            message = messages_1.portalSuspended;
            break;
          case 99:
            message = messages_1.copyDone;
            break;
          case 87:
            message = messages_1.replicationStart;
            break;
          case 73:
            message = messages_1.emptyQuery;
            break;
          case 68:
            message = parseDataRowMessage(reader);
            break;
          case 67:
            message = parseCommandCompleteMessage(reader);
            break;
          case 90:
            message = parseReadyForQueryMessage(reader);
            break;
          case 65:
            message = parseNotificationMessage(reader);
            break;
          case 82:
            message = parseAuthenticationResponse(reader, length);
            break;
          case 83:
            message = parseParameterStatusMessage(reader);
            break;
          case 75:
            message = parseBackendKeyData(reader);
            break;
          case 69:
            message = parseErrorMessage(reader, "error");
            break;
          case 78:
            message = parseErrorMessage(reader, "notice");
            break;
          case 84:
            message = parseRowDescriptionMessage(reader);
            break;
          case 116:
            message = parseParameterDescriptionMessage(reader);
            break;
          case 71:
            message = parseCopyInMessage(reader);
            break;
          case 72:
            message = parseCopyOutMessage(reader);
            break;
          case 100:
            message = parseCopyData(reader, length);
            break;
          default:
            return new messages_1.DatabaseError("received invalid response: " + code2.toString(16), length, "error");
        }
        reader.setBuffer(0, emptyBuffer);
        message.length = length;
        return message;
      }
    };
    exports2.Parser = Parser;
    var parseReadyForQueryMessage = (reader) => {
      const status = reader.string(1);
      return new messages_1.ReadyForQueryMessage(LATEINIT_LENGTH, status);
    };
    var parseCommandCompleteMessage = (reader) => {
      const text = reader.cstring();
      return new messages_1.CommandCompleteMessage(LATEINIT_LENGTH, text);
    };
    var parseCopyData = (reader, length) => {
      const chunk = reader.bytes(length - 4);
      return new messages_1.CopyDataMessage(LATEINIT_LENGTH, chunk);
    };
    var parseCopyInMessage = (reader) => parseCopyMessage(reader, "copyInResponse");
    var parseCopyOutMessage = (reader) => parseCopyMessage(reader, "copyOutResponse");
    var parseCopyMessage = (reader, messageName) => {
      const isBinary = reader.byte() !== 0;
      const columnCount = reader.int16();
      const message = new messages_1.CopyResponse(LATEINIT_LENGTH, messageName, isBinary, columnCount);
      for (let i = 0; i < columnCount; i++) {
        message.columnTypes[i] = reader.int16();
      }
      return message;
    };
    var parseNotificationMessage = (reader) => {
      const processId = reader.int32();
      const channel = reader.cstring();
      const payload = reader.cstring();
      return new messages_1.NotificationResponseMessage(LATEINIT_LENGTH, processId, channel, payload);
    };
    var parseRowDescriptionMessage = (reader) => {
      const fieldCount = reader.int16();
      const message = new messages_1.RowDescriptionMessage(LATEINIT_LENGTH, fieldCount);
      for (let i = 0; i < fieldCount; i++) {
        message.fields[i] = parseField(reader);
      }
      return message;
    };
    var parseField = (reader) => {
      const name = reader.cstring();
      const tableID = reader.uint32();
      const columnID = reader.int16();
      const dataTypeID = reader.uint32();
      const dataTypeSize = reader.int16();
      const dataTypeModifier = reader.int32();
      const mode = reader.int16() === 0 ? "text" : "binary";
      return new messages_1.Field(name, tableID, columnID, dataTypeID, dataTypeSize, dataTypeModifier, mode);
    };
    var parseParameterDescriptionMessage = (reader) => {
      const parameterCount = reader.int16();
      const message = new messages_1.ParameterDescriptionMessage(LATEINIT_LENGTH, parameterCount);
      for (let i = 0; i < parameterCount; i++) {
        message.dataTypeIDs[i] = reader.uint32();
      }
      return message;
    };
    var parseDataRowMessage = (reader) => {
      const fieldCount = reader.int16();
      const fields = new Array(fieldCount);
      for (let i = 0; i < fieldCount; i++) {
        const len = reader.int32();
        fields[i] = len === -1 ? null : reader.string(len);
      }
      return new messages_1.DataRowMessage(LATEINIT_LENGTH, fields);
    };
    var parseParameterStatusMessage = (reader) => {
      const name = reader.cstring();
      const value = reader.cstring();
      return new messages_1.ParameterStatusMessage(LATEINIT_LENGTH, name, value);
    };
    var parseBackendKeyData = (reader) => {
      const processID = reader.int32();
      const secretKey = reader.int32();
      return new messages_1.BackendKeyDataMessage(LATEINIT_LENGTH, processID, secretKey);
    };
    var parseAuthenticationResponse = (reader, length) => {
      const code2 = reader.int32();
      const message = {
        name: "authenticationOk",
        length
      };
      switch (code2) {
        case 0:
          break;
        case 3:
          if (message.length === 8) {
            message.name = "authenticationCleartextPassword";
          }
          break;
        case 5:
          if (message.length === 12) {
            message.name = "authenticationMD5Password";
            const salt = reader.bytes(4);
            return new messages_1.AuthenticationMD5Password(LATEINIT_LENGTH, salt);
          }
          break;
        case 10:
          {
            message.name = "authenticationSASL";
            message.mechanisms = [];
            let mechanism;
            do {
              mechanism = reader.cstring();
              if (mechanism) {
                message.mechanisms.push(mechanism);
              }
            } while (mechanism);
          }
          break;
        case 11:
          message.name = "authenticationSASLContinue";
          message.data = reader.string(length - 8);
          break;
        case 12:
          message.name = "authenticationSASLFinal";
          message.data = reader.string(length - 8);
          break;
        default:
          throw new Error("Unknown authenticationOk message type " + code2);
      }
      return message;
    };
    var parseErrorMessage = (reader, name) => {
      const fields = {};
      let fieldType = reader.string(1);
      while (fieldType !== "\0") {
        fields[fieldType] = reader.cstring();
        fieldType = reader.string(1);
      }
      const messageValue = fields.M;
      const message = name === "notice" ? new messages_1.NoticeMessage(LATEINIT_LENGTH, messageValue) : new messages_1.DatabaseError(messageValue, LATEINIT_LENGTH, name);
      message.severity = fields.S;
      message.code = fields.C;
      message.detail = fields.D;
      message.hint = fields.H;
      message.position = fields.P;
      message.internalPosition = fields.p;
      message.internalQuery = fields.q;
      message.where = fields.W;
      message.schema = fields.s;
      message.table = fields.t;
      message.column = fields.c;
      message.dataType = fields.d;
      message.constraint = fields.n;
      message.file = fields.F;
      message.line = fields.L;
      message.routine = fields.R;
      return message;
    };
  }
});

// node_modules/pg-protocol/dist/index.js
var require_dist = __commonJS({
  "node_modules/pg-protocol/dist/index.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.DatabaseError = exports2.serialize = void 0;
    exports2.parse = parse;
    var messages_1 = require_messages();
    Object.defineProperty(exports2, "DatabaseError", { enumerable: true, get: function() {
      return messages_1.DatabaseError;
    } });
    var serializer_1 = require_serializer();
    Object.defineProperty(exports2, "serialize", { enumerable: true, get: function() {
      return serializer_1.serialize;
    } });
    var parser_1 = require_parser();
    function parse(stream, callback) {
      const parser = new parser_1.Parser();
      stream.on("data", (buffer) => parser.parse(buffer, callback));
      return new Promise((resolve) => stream.on("end", () => resolve()));
    }
  }
});

// node_modules/pg-cloudflare/dist/empty.js
var require_empty = __commonJS({
  "node_modules/pg-cloudflare/dist/empty.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.default = {};
  }
});

// node_modules/pg/lib/stream.js
var require_stream2 = __commonJS({
  "node_modules/pg/lib/stream.js"(exports2, module2) {
    var { getStream, getSecureStream } = getStreamFuncs();
    module2.exports = {
      /**
       * Get a socket stream compatible with the current runtime environment.
       * @returns {Duplex}
       */
      getStream,
      /**
       * Get a TLS secured socket, compatible with the current environment,
       * using the socket and other settings given in `options`.
       * @returns {Duplex}
       */
      getSecureStream
    };
    function getNodejsStreamFuncs() {
      function getStream2(ssl) {
        const net = require("net");
        return new net.Socket();
      }
      function getSecureStream2(options) {
        const tls = require("tls");
        return tls.connect(options);
      }
      return {
        getStream: getStream2,
        getSecureStream: getSecureStream2
      };
    }
    function getCloudflareStreamFuncs() {
      function getStream2(ssl) {
        const { CloudflareSocket } = require_empty();
        return new CloudflareSocket(ssl);
      }
      function getSecureStream2(options) {
        options.socket.startTls(options);
        return options.socket;
      }
      return {
        getStream: getStream2,
        getSecureStream: getSecureStream2
      };
    }
    function isCloudflareRuntime() {
      if (typeof navigator === "object" && navigator !== null && typeof navigator.userAgent === "string") {
        return navigator.userAgent === "Cloudflare-Workers";
      }
      if (typeof Response === "function") {
        const resp = new Response(null, { cf: { thing: true } });
        if (typeof resp.cf === "object" && resp.cf !== null && resp.cf.thing) {
          return true;
        }
      }
      return false;
    }
    function getStreamFuncs() {
      if (isCloudflareRuntime()) {
        return getCloudflareStreamFuncs();
      }
      return getNodejsStreamFuncs();
    }
  }
});

// node_modules/pg/lib/connection.js
var require_connection = __commonJS({
  "node_modules/pg/lib/connection.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events").EventEmitter;
    var { parse, serialize } = require_dist();
    var stream = require_stream2();
    var { getStream } = stream;
    var flushBuffer = serialize.flush();
    var syncBuffer = serialize.sync();
    var endBuffer = serialize.end();
    var Connection2 = class extends EventEmitter {
      constructor(config) {
        super();
        config = config || {};
        this.stream = config.stream || getStream(config.ssl);
        if (typeof this.stream === "function") {
          this.stream = this.stream(config);
        }
        this._keepAlive = config.keepAlive;
        this._keepAliveInitialDelayMillis = config.keepAliveInitialDelayMillis;
        this.parsedStatements = {};
        this.submittedNamedStatements = {};
        this.ssl = config.ssl || false;
        this.sslNegotiation = config.sslNegotiation || "postgres";
        this._ending = false;
        this._emitMessage = false;
        const self = this;
        this.on("newListener", function(eventName) {
          if (eventName === "message") {
            self._emitMessage = true;
          }
        });
      }
      connect(port, host) {
        const self = this;
        this._connecting = true;
        this.stream.setNoDelay(true);
        this.stream.connect(port, host);
        this.stream.once("connect", function() {
          if (self._keepAlive) {
            self.stream.setKeepAlive(true, self._keepAliveInitialDelayMillis);
          }
          self.emit("connect");
        });
        const reportStreamError = function(error) {
          if (self._ending && (error.code === "ECONNRESET" || error.code === "EPIPE")) {
            return;
          }
          self.emit("error", error);
        };
        this.stream.on("error", reportStreamError);
        this.stream.on("close", function() {
          self.emit("end");
        });
        if (!this.ssl) {
          return this.attachListeners(this.stream);
        }
        if (this.sslNegotiation === "direct") {
          return this.stream.once("connect", function() {
            self.upgradeToSSL(host, reportStreamError);
          });
        }
        this.stream.once("data", function(buffer) {
          const responseCode = buffer.toString("utf8");
          switch (responseCode) {
            case "S":
              break;
            case "N":
              self.stream.end();
              return self.emit("error", new Error("The server does not support SSL connections"));
            default:
              self.stream.end();
              return self.emit("error", new Error("There was an error establishing an SSL connection"));
          }
          self.upgradeToSSL(host, reportStreamError);
        });
      }
      upgradeToSSL(host, reportStreamError) {
        const self = this;
        const options = {
          socket: self.stream,
          // tls.connect checks the server identity against `servername`, falling
          // back to `host` and then to 'localhost'. `servername` must stay unset
          // for IP addresses (see below), so `host` is needed to keep certificate
          // validation working when connecting to an IP address.
          host
        };
        if (self.ssl !== true) {
          Object.assign(options, self.ssl);
          if ("key" in self.ssl) {
            options.key = self.ssl.key;
          }
        }
        if (self.sslNegotiation === "direct") {
          options.ALPNProtocols = ["postgresql"];
        }
        const net = require("net");
        if (net.isIP && net.isIP(host) === 0) {
          options.servername = host;
        }
        try {
          self.stream = stream.getSecureStream(options);
        } catch (err) {
          return self.emit("error", err);
        }
        self.attachListeners(self.stream);
        self.stream.on("error", reportStreamError);
        self.emit("sslconnect");
      }
      attachListeners(stream2) {
        parse(stream2, (msg) => {
          const eventName = msg.name === "error" ? "errorMessage" : msg.name;
          if (this._emitMessage) {
            this.emit("message", msg);
          }
          this.emit(eventName, msg);
        });
      }
      requestSsl() {
        this.stream.write(serialize.requestSsl());
      }
      startup(config) {
        this.stream.write(serialize.startup(config));
      }
      cancel(processID, secretKey) {
        this._send(serialize.cancel(processID, secretKey));
      }
      password(password) {
        this._send(serialize.password(password));
      }
      sendSASLInitialResponseMessage(mechanism, initialResponse) {
        this._send(serialize.sendSASLInitialResponseMessage(mechanism, initialResponse));
      }
      sendSCRAMClientFinalMessage(additionalData) {
        this._send(serialize.sendSCRAMClientFinalMessage(additionalData));
      }
      _send(buffer) {
        if (!this.stream.writable) {
          return false;
        }
        return this.stream.write(buffer);
      }
      query(text) {
        this._send(serialize.query(text));
      }
      // send parse message
      parse(query) {
        this._send(serialize.parse(query));
      }
      // send bind message
      bind(config) {
        this._send(serialize.bind(config));
      }
      // send execute message
      execute(config) {
        this._send(serialize.execute(config));
      }
      flush() {
        if (this.stream.writable) {
          this.stream.write(flushBuffer);
        }
      }
      sync() {
        this._send(syncBuffer);
      }
      ref() {
        this.stream.ref();
      }
      unref() {
        this.stream.unref();
      }
      end() {
        this._ending = true;
        if (!this._connecting || !this.stream.writable) {
          this.stream.end();
          return;
        }
        return this.stream.write(endBuffer, () => {
          this.stream.end();
        });
      }
      close(msg) {
        this._send(serialize.close(msg));
      }
      describe(msg) {
        this._send(serialize.describe(msg));
      }
      sendCopyFromChunk(chunk) {
        this._send(serialize.copyData(chunk));
      }
      endCopyFrom() {
        this._send(serialize.copyDone());
      }
      sendCopyFail(msg) {
        this._send(serialize.copyFail(msg));
      }
    };
    module2.exports = Connection2;
  }
});

// node_modules/split2/index.js
var require_split2 = __commonJS({
  "node_modules/split2/index.js"(exports2, module2) {
    "use strict";
    var { Transform } = require("stream");
    var { StringDecoder } = require("string_decoder");
    var kLast = /* @__PURE__ */ Symbol("last");
    var kDecoder = /* @__PURE__ */ Symbol("decoder");
    function transform(chunk, enc, cb) {
      let list;
      if (this.overflow) {
        const buf = this[kDecoder].write(chunk);
        list = buf.split(this.matcher);
        if (list.length === 1) return cb();
        list.shift();
        this.overflow = false;
      } else {
        this[kLast] += this[kDecoder].write(chunk);
        list = this[kLast].split(this.matcher);
      }
      this[kLast] = list.pop();
      for (let i = 0; i < list.length; i++) {
        try {
          push(this, this.mapper(list[i]));
        } catch (error) {
          return cb(error);
        }
      }
      this.overflow = this[kLast].length > this.maxLength;
      if (this.overflow && !this.skipOverflow) {
        cb(new Error("maximum buffer reached"));
        return;
      }
      cb();
    }
    function flush(cb) {
      this[kLast] += this[kDecoder].end();
      if (this[kLast]) {
        try {
          push(this, this.mapper(this[kLast]));
        } catch (error) {
          return cb(error);
        }
      }
      cb();
    }
    function push(self, val) {
      if (val !== void 0) {
        self.push(val);
      }
    }
    function noop(incoming) {
      return incoming;
    }
    function split(matcher, mapper, options) {
      matcher = matcher || /\r?\n/;
      mapper = mapper || noop;
      options = options || {};
      switch (arguments.length) {
        case 1:
          if (typeof matcher === "function") {
            mapper = matcher;
            matcher = /\r?\n/;
          } else if (typeof matcher === "object" && !(matcher instanceof RegExp) && !matcher[Symbol.split]) {
            options = matcher;
            matcher = /\r?\n/;
          }
          break;
        case 2:
          if (typeof matcher === "function") {
            options = mapper;
            mapper = matcher;
            matcher = /\r?\n/;
          } else if (typeof mapper === "object") {
            options = mapper;
            mapper = noop;
          }
      }
      options = Object.assign({}, options);
      options.autoDestroy = true;
      options.transform = transform;
      options.flush = flush;
      options.readableObjectMode = true;
      const stream = new Transform(options);
      stream[kLast] = "";
      stream[kDecoder] = new StringDecoder("utf8");
      stream.matcher = matcher;
      stream.mapper = mapper;
      stream.maxLength = options.maxLength;
      stream.skipOverflow = options.skipOverflow || false;
      stream.overflow = false;
      stream._destroy = function(err, cb) {
        this._writableState.errorEmitted = false;
        cb(err);
      };
      return stream;
    }
    module2.exports = split;
  }
});

// node_modules/pgpass/lib/helper.js
var require_helper = __commonJS({
  "node_modules/pgpass/lib/helper.js"(exports2, module2) {
    "use strict";
    var path2 = require("path");
    var Stream = require("stream").Stream;
    var split = require_split2();
    var util = require("util");
    var defaultPort = 5432;
    var isWin = process.platform === "win32";
    var warnStream = process.stderr;
    var S_IRWXG = 56;
    var S_IRWXO = 7;
    var S_IFMT = 61440;
    var S_IFREG = 32768;
    function isRegFile(mode) {
      return (mode & S_IFMT) == S_IFREG;
    }
    var fieldNames = ["host", "port", "database", "user", "password"];
    var nrOfFields = fieldNames.length;
    var passKey = fieldNames[nrOfFields - 1];
    function warn() {
      var isWritable = warnStream instanceof Stream && true === warnStream.writable;
      if (isWritable) {
        var args = Array.prototype.slice.call(arguments).concat("\n");
        warnStream.write(util.format.apply(util, args));
      }
    }
    Object.defineProperty(module2.exports, "isWin", {
      get: function() {
        return isWin;
      },
      set: function(val) {
        isWin = val;
      }
    });
    module2.exports.warnTo = function(stream) {
      var old = warnStream;
      warnStream = stream;
      return old;
    };
    module2.exports.getFileName = function(rawEnv) {
      var env = rawEnv || process.env;
      var file = env.PGPASSFILE || (isWin ? path2.join(env.APPDATA || "./", "postgresql", "pgpass.conf") : path2.join(env.HOME || "./", ".pgpass"));
      return file;
    };
    module2.exports.usePgPass = function(stats, fname) {
      if (Object.prototype.hasOwnProperty.call(process.env, "PGPASSWORD")) {
        return false;
      }
      if (isWin) {
        return true;
      }
      fname = fname || "<unkn>";
      if (!isRegFile(stats.mode)) {
        warn('WARNING: password file "%s" is not a plain file', fname);
        return false;
      }
      if (stats.mode & (S_IRWXG | S_IRWXO)) {
        warn('WARNING: password file "%s" has group or world access; permissions should be u=rw (0600) or less', fname);
        return false;
      }
      return true;
    };
    var matcher = module2.exports.match = function(connInfo, entry) {
      return fieldNames.slice(0, -1).reduce(function(prev, field, idx) {
        if (idx == 1) {
          if (Number(connInfo[field] || defaultPort) === Number(entry[field])) {
            return prev && true;
          }
        }
        return prev && (entry[field] === "*" || entry[field] === connInfo[field]);
      }, true);
    };
    module2.exports.getPassword = function(connInfo, stream, cb) {
      var pass;
      var lineStream = stream.pipe(split());
      function onLine(line) {
        var entry = parseLine(line);
        if (entry && isValidEntry(entry) && matcher(connInfo, entry)) {
          pass = entry[passKey];
          lineStream.end();
        }
      }
      var onEnd = function() {
        stream.destroy();
        cb(pass);
      };
      var onErr = function(err) {
        stream.destroy();
        warn("WARNING: error on reading file: %s", err);
        cb(void 0);
      };
      stream.on("error", onErr);
      lineStream.on("data", onLine).on("end", onEnd).on("error", onErr);
    };
    var parseLine = module2.exports.parseLine = function(line) {
      if (line.length < 11 || line.match(/^\s+#/)) {
        return null;
      }
      var curChar = "";
      var prevChar = "";
      var fieldIdx = 0;
      var startIdx = 0;
      var endIdx = 0;
      var obj = {};
      var isLastField = false;
      var addToObj = function(idx, i0, i1) {
        var field = line.substring(i0, i1);
        if (!Object.hasOwnProperty.call(process.env, "PGPASS_NO_DEESCAPE")) {
          field = field.replace(/\\([:\\])/g, "$1");
        }
        obj[fieldNames[idx]] = field;
      };
      for (var i = 0; i < line.length - 1; i += 1) {
        curChar = line.charAt(i + 1);
        prevChar = line.charAt(i);
        isLastField = fieldIdx == nrOfFields - 1;
        if (isLastField) {
          addToObj(fieldIdx, startIdx);
          break;
        }
        if (i >= 0 && curChar == ":" && prevChar !== "\\") {
          addToObj(fieldIdx, startIdx, i + 1);
          startIdx = i + 2;
          fieldIdx += 1;
        }
      }
      obj = Object.keys(obj).length === nrOfFields ? obj : null;
      return obj;
    };
    var isValidEntry = module2.exports.isValidEntry = function(entry) {
      var rules = {
        // host
        0: function(x) {
          return x.length > 0;
        },
        // port
        1: function(x) {
          if (x === "*") {
            return true;
          }
          x = Number(x);
          return isFinite(x) && x > 0 && x < 9007199254740992 && Math.floor(x) === x;
        },
        // database
        2: function(x) {
          return x.length > 0;
        },
        // username
        3: function(x) {
          return x.length > 0;
        },
        // password
        4: function(x) {
          return x.length > 0;
        }
      };
      for (var idx = 0; idx < fieldNames.length; idx += 1) {
        var rule = rules[idx];
        var value = entry[fieldNames[idx]] || "";
        var res = rule(value);
        if (!res) {
          return false;
        }
      }
      return true;
    };
  }
});

// node_modules/pgpass/lib/index.js
var require_lib = __commonJS({
  "node_modules/pgpass/lib/index.js"(exports2, module2) {
    "use strict";
    var path2 = require("path");
    var fs3 = require("fs");
    var helper = require_helper();
    module2.exports = function(connInfo, cb) {
      var file = helper.getFileName();
      fs3.stat(file, function(err, stat) {
        if (err || !helper.usePgPass(stat, file)) {
          return cb(void 0);
        }
        var st = fs3.createReadStream(file);
        helper.getPassword(connInfo, st, cb);
      });
    };
    module2.exports.warnTo = helper.warnTo;
  }
});

// node_modules/pg/lib/client.js
var require_client = __commonJS({
  "node_modules/pg/lib/client.js"(exports2, module2) {
    var EventEmitter = require("events").EventEmitter;
    var utils = require_utils();
    var nodeUtils = require("util");
    var sasl = require_sasl();
    var TypeOverrides2 = require_type_overrides();
    var ConnectionParameters = require_connection_parameters();
    var Query2 = require_query();
    var defaults2 = require_defaults();
    var Connection2 = require_connection();
    var crypto2 = require_utils2();
    var activeQueryDeprecationNotice = nodeUtils.deprecate(
      () => {
      },
      "Client.activeQuery is deprecated and will be removed in pg@9.0"
    );
    var queryQueueDeprecationNotice = nodeUtils.deprecate(
      () => {
      },
      "Client.queryQueue is deprecated and will be removed in pg@9.0."
    );
    var pgPassDeprecationNotice = nodeUtils.deprecate(
      () => {
      },
      "pgpass support is deprecated and will be removed in pg@9.0. You can provide an async function as the password property to the Client/Pool constructor that returns a password instead. Within this function you can call the pgpass module in your own code."
    );
    var byoPromiseDeprecationNotice = nodeUtils.deprecate(
      () => {
      },
      "Passing a custom Promise implementation to the Client/Pool constructor is deprecated and will be removed in pg@9.0."
    );
    var queryQueueLengthDeprecationNotice = nodeUtils.deprecate(
      () => {
      },
      "Calling client.query() when the client is already executing a query is deprecated and will be removed in pg@9.0. Use async/await or an external async flow control mechanism instead."
    );
    function coerceNumberOrDefault(value, defaultValue) {
      if (typeof value === "number") {
        return Number.isFinite(value) ? value : defaultValue;
      }
      if (typeof value === "string" && value.trim() !== "") {
        const n2 = Number(value);
        return Number.isFinite(n2) ? n2 : defaultValue;
      }
      return defaultValue;
    }
    var Client2 = class extends EventEmitter {
      constructor(config) {
        super();
        this.connectionParameters = new ConnectionParameters(config);
        this.user = this.connectionParameters.user;
        this.database = this.connectionParameters.database;
        this.port = this.connectionParameters.port;
        this.host = this.connectionParameters.host;
        Object.defineProperty(this, "password", {
          configurable: true,
          enumerable: false,
          writable: true,
          value: this.connectionParameters.password
        });
        this.replication = this.connectionParameters.replication;
        const c = config || {};
        if (c.Promise) {
          byoPromiseDeprecationNotice();
        }
        this._Promise = c.Promise || global.Promise;
        this._types = new TypeOverrides2(c.types);
        this._ending = false;
        this._ended = false;
        this._connecting = false;
        this._connected = false;
        this._connectionError = false;
        this._queryable = true;
        this._activeQuery = null;
        this._txStatus = null;
        this.enableChannelBinding = Boolean(c.enableChannelBinding);
        this.scramMaxIterations = coerceNumberOrDefault(c.scramMaxIterations, sasl.DEFAULT_MAX_SCRAM_ITERATIONS);
        this.connection = c.connection || new Connection2({
          stream: c.stream,
          ssl: this.connectionParameters.ssl,
          sslNegotiation: this.connectionParameters.sslnegotiation,
          keepAlive: c.keepAlive || false,
          keepAliveInitialDelayMillis: c.keepAliveInitialDelayMillis || 0,
          encoding: this.connectionParameters.client_encoding || "utf8"
        });
        this._queryQueue = [];
        this._sentQueryQueue = [];
        this.pipeline = Boolean(c.pipeline);
        this.binary = c.binary || defaults2.binary;
        this.processID = null;
        this.secretKey = null;
        this.ssl = this.connectionParameters.ssl || false;
        this.sslNegotiation = this.connectionParameters.sslnegotiation || "postgres";
        if (this.ssl && this.ssl.key) {
          Object.defineProperty(this.ssl, "key", {
            enumerable: false
          });
        }
        this._connectionTimeoutMillis = c.connectionTimeoutMillis || 0;
      }
      get activeQuery() {
        activeQueryDeprecationNotice();
        return this._activeQuery;
      }
      set activeQuery(val) {
        activeQueryDeprecationNotice();
        this._activeQuery = val;
      }
      _getActiveQuery() {
        return this._activeQuery;
      }
      _errorAllQueries(err) {
        const enqueueError = (query) => {
          process.nextTick(() => {
            query.handleError(err, this.connection);
          });
        };
        const activeQuery = this._getActiveQuery();
        if (activeQuery) {
          enqueueError(activeQuery);
          this._activeQuery = null;
        }
        this._sentQueryQueue.forEach(enqueueError);
        this._sentQueryQueue.length = 0;
        this._queryQueue.forEach(enqueueError);
        this._queryQueue.length = 0;
      }
      _connect(callback) {
        const self = this;
        const con = this.connection;
        this._connectionCallback = callback;
        if (this._connecting || this._connected) {
          const err = new Error("Client has already been connected. You cannot reuse a client.");
          process.nextTick(() => {
            callback(err);
          });
          return;
        }
        this._connecting = true;
        if (this._connectionTimeoutMillis > 0) {
          this.connectionTimeoutHandle = setTimeout(() => {
            con._ending = true;
            con.stream.destroy(new Error("timeout expired"));
          }, this._connectionTimeoutMillis);
          if (this.connectionTimeoutHandle.unref) {
            this.connectionTimeoutHandle.unref();
          }
        }
        if (this.host && this.host.indexOf("/") === 0) {
          con.connect(this.host + "/.s.PGSQL." + this.port);
        } else {
          con.connect(this.port, this.host);
        }
        con.on("connect", function() {
          if (self.ssl) {
            if (self.sslNegotiation !== "direct") {
              con.requestSsl();
            }
          } else {
            con.startup(self.getStartupConf());
          }
        });
        con.on("sslconnect", function() {
          con.startup(self.getStartupConf());
        });
        this._attachListeners(con);
        con.once("end", () => {
          const error = this._ending ? new Error("Connection terminated") : new Error("Connection terminated unexpectedly");
          clearTimeout(this.connectionTimeoutHandle);
          this._errorAllQueries(error);
          this._ended = true;
          if (!this._ending) {
            if (this._connecting && !this._connectionError) {
              if (this._connectionCallback) {
                this._connectionCallback(error);
              } else {
                this._handleErrorEvent(error);
              }
            } else if (!this._connectionError) {
              this._handleErrorEvent(error);
            }
          }
          process.nextTick(() => {
            this.emit("end");
          });
        });
      }
      connect(callback) {
        if (callback) {
          this._connect(callback);
          return;
        }
        return new this._Promise((resolve, reject) => {
          this._connect((error) => {
            if (error) {
              reject(error);
            } else {
              resolve(this);
            }
          });
        });
      }
      _attachListeners(con) {
        con.on("authenticationCleartextPassword", this._handleAuthCleartextPassword.bind(this));
        con.on("authenticationMD5Password", this._handleAuthMD5Password.bind(this));
        con.on("authenticationSASL", this._handleAuthSASL.bind(this));
        con.on("authenticationSASLContinue", this._handleAuthSASLContinue.bind(this));
        con.on("authenticationSASLFinal", this._handleAuthSASLFinal.bind(this));
        con.on("backendKeyData", this._handleBackendKeyData.bind(this));
        con.on("error", this._handleErrorEvent.bind(this));
        con.on("errorMessage", this._handleErrorMessage.bind(this));
        con.on("readyForQuery", this._handleReadyForQuery.bind(this));
        con.on("notice", this._handleNotice.bind(this));
        con.on("rowDescription", this._handleRowDescription.bind(this));
        con.on("dataRow", this._handleDataRow.bind(this));
        con.on("portalSuspended", this._handlePortalSuspended.bind(this));
        con.on("emptyQuery", this._handleEmptyQuery.bind(this));
        con.on("commandComplete", this._handleCommandComplete.bind(this));
        con.on("parseComplete", this._handleParseComplete.bind(this));
        con.on("copyInResponse", this._handleCopyInResponse.bind(this));
        con.on("copyData", this._handleCopyData.bind(this));
        con.on("notification", this._handleNotification.bind(this));
      }
      _getPassword(cb) {
        const con = this.connection;
        if (typeof this.password === "function") {
          this._Promise.resolve().then(() => this.password(this.connectionParameters)).then((pass) => {
            if (pass !== void 0) {
              if (typeof pass !== "string") {
                con.emit("error", new TypeError("Password must be a string"));
                return;
              }
              this.connectionParameters.password = this.password = pass;
            } else {
              this.connectionParameters.password = this.password = null;
            }
            cb();
          }).catch((err) => {
            con.emit("error", err);
          });
        } else if (this.password !== null) {
          cb();
        } else {
          try {
            const pgPass = require_lib();
            pgPass(this.connectionParameters, (pass) => {
              if (void 0 !== pass) {
                pgPassDeprecationNotice();
                this.connectionParameters.password = this.password = pass;
              }
              cb();
            });
          } catch (e) {
            this.emit("error", e);
          }
        }
      }
      _handleAuthCleartextPassword(msg) {
        this._getPassword(() => {
          this.connection.password(this.password);
        });
      }
      _handleAuthMD5Password(msg) {
        this._getPassword(async () => {
          try {
            const hashedPassword = await crypto2.postgresMd5PasswordHash(this.user, this.password, msg.salt);
            this.connection.password(hashedPassword);
          } catch (e) {
            this.emit("error", e);
          }
        });
      }
      _handleAuthSASL(msg) {
        this._getPassword(() => {
          try {
            this.saslSession = sasl.startSession(
              msg.mechanisms,
              this.enableChannelBinding && this.connection.stream,
              this.scramMaxIterations
            );
            this.connection.sendSASLInitialResponseMessage(this.saslSession.mechanism, this.saslSession.response);
          } catch (err) {
            this.connection.emit("error", err);
          }
        });
      }
      async _handleAuthSASLContinue(msg) {
        try {
          await sasl.continueSession(
            this.saslSession,
            this.password,
            msg.data,
            this.enableChannelBinding && this.connection.stream
          );
          this.connection.sendSCRAMClientFinalMessage(this.saslSession.response);
        } catch (err) {
          this.connection.emit("error", err);
        }
      }
      _handleAuthSASLFinal(msg) {
        try {
          sasl.finalizeSession(this.saslSession, msg.data);
          this.saslSession = null;
        } catch (err) {
          this.connection.emit("error", err);
        }
      }
      _handleBackendKeyData(msg) {
        this.processID = msg.processID;
        this.secretKey = msg.secretKey;
      }
      _handleReadyForQuery(msg) {
        if (this._connecting) {
          this._connecting = false;
          this._connected = true;
          clearTimeout(this.connectionTimeoutHandle);
          if (this._connectionCallback) {
            this._connectionCallback(null, this);
            this._connectionCallback = null;
          }
          this.emit("connect");
        }
        const activeQuery = this._getActiveQuery();
        this._activeQuery = null;
        this._txStatus = msg?.status ?? null;
        this.readyForQuery = true;
        if (activeQuery) {
          activeQuery.handleReadyForQuery(this.connection);
        }
        this._pulseQueryQueue();
      }
      // if we receive an error event or error message
      // during the connection process we handle it here
      _handleErrorWhileConnecting(err) {
        if (this._connectionError) {
          return;
        }
        this._connectionError = true;
        clearTimeout(this.connectionTimeoutHandle);
        if (this._connectionCallback) {
          return this._connectionCallback(err);
        }
        this.emit("error", err);
      }
      // if we're connected and we receive an error event from the connection
      // this means the socket is dead - do a hard abort of all queries and emit
      // the socket error on the client as well
      _handleErrorEvent(err) {
        if (this._connecting) {
          return this._handleErrorWhileConnecting(err);
        }
        this._queryable = false;
        this._errorAllQueries(err);
        this.emit("error", err);
      }
      // handle error messages from the postgres backend
      _handleErrorMessage(msg) {
        if (this._connecting) {
          return this._handleErrorWhileConnecting(msg);
        }
        const activeQuery = this._getActiveQuery();
        if (!activeQuery) {
          this._handleErrorEvent(msg);
          return;
        }
        this._activeQuery = null;
        if (activeQuery.name) {
          delete this.connection.submittedNamedStatements[activeQuery.name];
        }
        activeQuery.handleError(msg, this.connection);
      }
      _handleRowDescription(msg) {
        const activeQuery = this._getActiveQuery();
        if (activeQuery == null) {
          const error = new Error("Received unexpected rowDescription message from backend.");
          this._handleErrorEvent(error);
          return;
        }
        activeQuery.handleRowDescription(msg);
      }
      _handleDataRow(msg) {
        const activeQuery = this._getActiveQuery();
        if (activeQuery == null) {
          const error = new Error("Received unexpected dataRow message from backend.");
          this._handleErrorEvent(error);
          return;
        }
        activeQuery.handleDataRow(msg);
      }
      _handlePortalSuspended(msg) {
        const activeQuery = this._getActiveQuery();
        if (activeQuery == null) {
          const error = new Error("Received unexpected portalSuspended message from backend.");
          this._handleErrorEvent(error);
          return;
        }
        activeQuery.handlePortalSuspended(this.connection);
      }
      _handleEmptyQuery(msg) {
        const activeQuery = this._getActiveQuery();
        if (activeQuery == null) {
          const error = new Error("Received unexpected emptyQuery message from backend.");
          this._handleErrorEvent(error);
          return;
        }
        activeQuery.handleEmptyQuery(this.connection);
      }
      _handleCommandComplete(msg) {
        const activeQuery = this._getActiveQuery();
        if (activeQuery == null) {
          const error = new Error("Received unexpected commandComplete message from backend.");
          this._handleErrorEvent(error);
          return;
        }
        activeQuery.handleCommandComplete(msg, this.connection);
      }
      _handleParseComplete() {
        const activeQuery = this._getActiveQuery();
        if (activeQuery == null) {
          const error = new Error("Received unexpected parseComplete message from backend.");
          this._handleErrorEvent(error);
          return;
        }
        if (activeQuery.name) {
          this.connection.parsedStatements[activeQuery.name] = activeQuery.text;
          delete this.connection.submittedNamedStatements[activeQuery.name];
        }
      }
      _handleCopyInResponse(msg) {
        const activeQuery = this._getActiveQuery();
        if (activeQuery == null) {
          const error = new Error("Received unexpected copyInResponse message from backend.");
          this._handleErrorEvent(error);
          return;
        }
        activeQuery.handleCopyInResponse(this.connection);
      }
      _handleCopyData(msg) {
        const activeQuery = this._getActiveQuery();
        if (activeQuery == null) {
          const error = new Error("Received unexpected copyData message from backend.");
          this._handleErrorEvent(error);
          return;
        }
        activeQuery.handleCopyData(msg, this.connection);
      }
      _handleNotification(msg) {
        this.emit("notification", msg);
      }
      _handleNotice(msg) {
        this.emit("notice", msg);
      }
      getStartupConf() {
        const params = this.connectionParameters;
        const data = {
          user: params.user,
          database: params.database
        };
        const appName = params.application_name || params.fallback_application_name;
        if (appName) {
          data.application_name = appName;
        }
        if (params.replication) {
          data.replication = "" + params.replication;
        }
        if (params.statement_timeout) {
          data.statement_timeout = String(parseInt(params.statement_timeout, 10));
        }
        if (params.lock_timeout) {
          data.lock_timeout = String(parseInt(params.lock_timeout, 10));
        }
        if (params.idle_in_transaction_session_timeout) {
          data.idle_in_transaction_session_timeout = String(parseInt(params.idle_in_transaction_session_timeout, 10));
        }
        if (params.options) {
          data.options = params.options;
        }
        return data;
      }
      cancel(client, query) {
        if (client.activeQuery === query) {
          const con = this.connection;
          if (this.host && this.host.indexOf("/") === 0) {
            con.connect(this.host + "/.s.PGSQL." + this.port);
          } else {
            con.connect(this.port, this.host);
          }
          con.on("connect", function() {
            con.cancel(client.processID, client.secretKey);
          });
        } else if (client._queryQueue.indexOf(query) !== -1) {
          client._queryQueue.splice(client._queryQueue.indexOf(query), 1);
        } else if (client._sentQueryQueue.indexOf(query) !== -1) {
          query.callback = () => {
          };
        }
      }
      setTypeParser(oid, format, parseFn) {
        return this._types.setTypeParser(oid, format, parseFn);
      }
      getTypeParser(oid, format) {
        return this._types.getTypeParser(oid, format);
      }
      // escapeIdentifier and escapeLiteral moved to utility functions & exported
      // on PG
      // re-exported here for backwards compatibility
      escapeIdentifier(str) {
        return utils.escapeIdentifier(str);
      }
      escapeLiteral(str) {
        return utils.escapeLiteral(str);
      }
      _pulseQueryQueue() {
        if (this.pipeline) {
          this._pulsePipelinedQueryQueue();
          return;
        }
        if (this.readyForQuery === true) {
          this._activeQuery = this._queryQueue.shift();
          const activeQuery = this._getActiveQuery();
          if (activeQuery) {
            this.readyForQuery = false;
            this.hasExecuted = true;
            const queryError = activeQuery.submit(this.connection);
            if (queryError) {
              process.nextTick(() => {
                activeQuery.handleError(queryError, this.connection);
                this.readyForQuery = true;
                this._pulseQueryQueue();
              });
            }
          } else if (this.hasExecuted) {
            this._activeQuery = null;
            this.emit("drain");
          }
        }
      }
      _pulsePipelinedQueryQueue() {
        if (!this._connected || !this._queryable) {
          return;
        }
        while (this._queryQueue.length > 0) {
          const query = this._queryQueue.shift();
          this.hasExecuted = true;
          const queryError = query.submit(this.connection);
          if (queryError) {
            process.nextTick(() => {
              query.handleError(queryError, this.connection);
            });
            continue;
          }
          this._sentQueryQueue.push(query);
        }
        if (this.readyForQuery && !this._activeQuery && this._sentQueryQueue.length > 0) {
          this._activeQuery = this._sentQueryQueue.shift();
          this.readyForQuery = false;
        }
        if (!this._activeQuery && this._sentQueryQueue.length === 0 && this._queryQueue.length === 0 && this.hasExecuted) {
          this.emit("drain");
        }
      }
      query(config, values, callback) {
        let query;
        let result;
        if (config == null) {
          throw new TypeError("Client was passed a null or undefined query");
        }
        if (typeof config.submit === "function") {
          result = query = config;
          if (!query.callback) {
            if (typeof values === "function") {
              query.callback = values;
            } else if (callback) {
              query.callback = callback;
            }
          }
        } else {
          query = new Query2(config, values, callback);
          if (!query.callback) {
            result = new this._Promise((resolve, reject) => {
              query.callback = (err, res) => err ? reject(err) : resolve(res);
            }).catch((err) => {
              Error.captureStackTrace(err);
              throw err;
            });
          } else if (typeof query.callback !== "function") {
            throw new TypeError("callback is not a function");
          }
        }
        const readTimeout = config.query_timeout || this.connectionParameters.query_timeout;
        if (readTimeout) {
          const queryCallback = query.callback || (() => {
          });
          const readTimeoutTimer = setTimeout(() => {
            const error = new Error("Query read timeout");
            process.nextTick(() => {
              query.handleError(error, this.connection);
            });
            queryCallback(error);
            query.callback = () => {
            };
            const index = this._queryQueue.indexOf(query);
            if (index > -1) {
              this._queryQueue.splice(index, 1);
            } else if (this.pipeline) {
              this.connection.stream.destroy();
              return;
            }
            this._pulseQueryQueue();
          }, readTimeout);
          query.callback = (err, res) => {
            clearTimeout(readTimeoutTimer);
            queryCallback(err, res);
          };
        }
        if (this.binary && !query.binary) {
          query.binary = true;
        }
        if (query._result && !query._result._types) {
          query._result._types = this._types;
        }
        if (this.pipeline) {
          const portalQuery = typeof config.submit === "function" && !(query instanceof Query2) ? "Custom query classes such as pg-cursor and pg-query-stream are" : query.rows ? "The `rows` option is" : null;
          if (portalQuery) {
            process.nextTick(() => {
              query.handleError(new Error(`${portalQuery} not supported in pipeline mode`), this.connection);
            });
            return result;
          }
        }
        if (!this._queryable) {
          process.nextTick(() => {
            query.handleError(new Error("Client has encountered a connection error and is not queryable"), this.connection);
          });
          return result;
        }
        if (this._ending) {
          process.nextTick(() => {
            query.handleError(new Error("Client was closed and is not queryable"), this.connection);
          });
          return result;
        }
        if (this._queryQueue.length > 0 && !this.pipeline) {
          queryQueueLengthDeprecationNotice();
        }
        this._queryQueue.push(query);
        this._pulseQueryQueue();
        return result;
      }
      ref() {
        this.connection.ref();
      }
      unref() {
        this.connection.unref();
      }
      getTransactionStatus() {
        return this._txStatus;
      }
      end(cb) {
        this._ending = true;
        if (!this.connection._connecting || this._ended) {
          if (cb) {
            cb();
            return;
          } else {
            return this._Promise.resolve();
          }
        }
        if (!this._queryable) {
          this.connection.stream.destroy();
        } else if (this.pipeline && (this._getActiveQuery() || this._sentQueryQueue.length > 0 || this._queryQueue.length > 0)) {
          this.once("drain", () => this.connection.end());
        } else if (this._getActiveQuery()) {
          this.connection.stream.destroy();
        } else {
          this.connection.end();
        }
        if (cb) {
          this.connection.once("end", cb);
        } else {
          return new this._Promise((resolve) => {
            this.connection.once("end", resolve);
          });
        }
      }
      get queryQueue() {
        queryQueueDeprecationNotice();
        return this._queryQueue;
      }
    };
    Client2.Query = Query2;
    module2.exports = Client2;
  }
});

// node_modules/pg-pool/index.js
var require_pg_pool = __commonJS({
  "node_modules/pg-pool/index.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events").EventEmitter;
    var NOOP = function() {
    };
    var removeWhere = (list, predicate) => {
      const i = list.findIndex(predicate);
      return i === -1 ? void 0 : list.splice(i, 1)[0];
    };
    var IdleItem = class {
      constructor(client, idleListener, timeoutId) {
        this.client = client;
        this.idleListener = idleListener;
        this.timeoutId = timeoutId;
      }
    };
    var PendingItem = class {
      constructor(callback) {
        this.callback = callback;
      }
    };
    function throwOnDoubleRelease() {
      throw new Error("Release called on client which has already been released to the pool.");
    }
    function promisify2(Promise2, callback) {
      if (callback) {
        return { callback, result: void 0 };
      }
      let rej;
      let res;
      const cb = function(err, client) {
        err ? rej(err) : res(client);
      };
      const result = new Promise2(function(resolve, reject) {
        res = resolve;
        rej = reject;
      }).catch((err) => {
        Error.captureStackTrace(err);
        throw err;
      });
      return { callback: cb, result };
    }
    function makeIdleListener(pool, client) {
      return function idleListener(err) {
        err.client = client;
        client.removeListener("error", idleListener);
        client.on("error", () => {
          pool.log("additional client error after disconnection due to error", err);
        });
        pool._remove(client);
        pool.emit("error", err, client);
      };
    }
    var Pool2 = class extends EventEmitter {
      constructor(options, Client2) {
        super();
        this.options = Object.assign({}, options);
        if (options != null && "password" in options) {
          Object.defineProperty(this.options, "password", {
            configurable: true,
            enumerable: false,
            writable: true,
            value: options.password
          });
        }
        if (options != null && options.ssl && options.ssl.key) {
          Object.defineProperty(this.options.ssl, "key", {
            enumerable: false
          });
        }
        this.options.max = this.options.max || this.options.poolSize || 10;
        this.options.min = this.options.min || 0;
        this.options.maxUses = this.options.maxUses || Infinity;
        this.options.allowExitOnIdle = this.options.allowExitOnIdle || false;
        this.options.maxLifetimeSeconds = this.options.maxLifetimeSeconds || 0;
        this.log = this.options.log || function() {
        };
        this.Client = this.options.Client || Client2 || require_lib2().Client;
        this.Promise = this.options.Promise || global.Promise;
        if (typeof this.options.idleTimeoutMillis === "undefined") {
          this.options.idleTimeoutMillis = 1e4;
        }
        this._clients = [];
        this._idle = [];
        this._expired = /* @__PURE__ */ new WeakSet();
        this._pendingQueue = [];
        this._endCallback = void 0;
        this.ending = false;
        this.ended = false;
      }
      _promiseTry(f) {
        const Promise2 = this.Promise;
        if (typeof Promise2.try === "function") {
          return Promise2.try(f);
        }
        return new Promise2((resolve) => resolve(f()));
      }
      _isFull() {
        return this._clients.length >= this.options.max;
      }
      _isAboveMin() {
        return this._clients.length > this.options.min;
      }
      _pulseQueue() {
        this.log("pulse queue");
        if (this.ended) {
          this.log("pulse queue ended");
          return;
        }
        if (this.ending) {
          this.log("pulse queue on ending");
          if (this._idle.length) {
            this._idle.slice().map((item) => {
              this._remove(item.client);
            });
          }
          if (!this._clients.length) {
            this.ended = true;
            this._endCallback();
          }
          return;
        }
        if (!this._pendingQueue.length) {
          this.log("no queued requests");
          return;
        }
        if (!this._idle.length && this._isFull()) {
          return;
        }
        const pendingItem = this._pendingQueue.shift();
        if (this._idle.length) {
          const idleItem = this._idle.pop();
          clearTimeout(idleItem.timeoutId);
          const client = idleItem.client;
          client.ref && client.ref();
          const idleListener = idleItem.idleListener;
          return this._acquireClient(client, pendingItem, idleListener, false);
        }
        if (!this._isFull()) {
          return this.newClient(pendingItem);
        }
        throw new Error("unexpected condition");
      }
      _remove(client, callback) {
        const removed = removeWhere(this._idle, (item) => item.client === client);
        if (removed !== void 0) {
          clearTimeout(removed.timeoutId);
        }
        this._clients = this._clients.filter((c) => c !== client);
        const context = this;
        client.end(() => {
          context.emit("remove", client);
          if (typeof callback === "function") {
            callback();
          }
        });
      }
      connect(cb) {
        if (this.ending) {
          const err = new Error("Cannot use a pool after calling end on the pool");
          return cb ? cb(err) : this.Promise.reject(err);
        }
        const response = promisify2(this.Promise, cb);
        const result = response.result;
        if (this._isFull() || this._idle.length) {
          if (this._idle.length) {
            process.nextTick(() => this._pulseQueue());
          }
          if (!this.options.connectionTimeoutMillis) {
            this._pendingQueue.push(new PendingItem(response.callback));
            return result;
          }
          const queueCallback = (err, res, done) => {
            clearTimeout(tid);
            response.callback(err, res, done);
          };
          const pendingItem = new PendingItem(queueCallback);
          const tid = setTimeout(() => {
            removeWhere(this._pendingQueue, (i) => i.callback === queueCallback);
            pendingItem.timedOut = true;
            response.callback(new Error("timeout exceeded when trying to connect"));
          }, this.options.connectionTimeoutMillis);
          if (tid.unref) {
            tid.unref();
          }
          this._pendingQueue.push(pendingItem);
          return result;
        }
        this.newClient(new PendingItem(response.callback));
        return result;
      }
      newClient(pendingItem) {
        const client = new this.Client(this.options);
        this._clients.push(client);
        const idleListener = makeIdleListener(this, client);
        this.log("checking client timeout");
        let tid;
        let timeoutHit = false;
        if (this.options.connectionTimeoutMillis) {
          tid = setTimeout(() => {
            if (client.connection) {
              this.log("ending client due to timeout");
              timeoutHit = true;
              client.connection.stream.destroy();
            } else if (!client.isConnected()) {
              this.log("ending client due to timeout");
              timeoutHit = true;
              client.end();
            }
          }, this.options.connectionTimeoutMillis);
        }
        this.log("connecting new client");
        client.connect((err) => {
          if (tid) {
            clearTimeout(tid);
          }
          client.on("error", idleListener);
          if (err) {
            this.log("client failed to connect", err);
            this._clients = this._clients.filter((c) => c !== client);
            if (timeoutHit) {
              err = new Error("Connection terminated due to connection timeout", { cause: err });
            }
            this._pulseQueue();
            if (!pendingItem.timedOut) {
              pendingItem.callback(err, void 0, NOOP);
            }
          } else {
            this.log("new client connected");
            if (this.options.onConnect) {
              this._promiseTry(() => this.options.onConnect(client)).then(
                () => {
                  this._afterConnect(client, pendingItem, idleListener);
                },
                (hookErr) => {
                  this._clients = this._clients.filter((c) => c !== client);
                  client.end(() => {
                    this._pulseQueue();
                    if (!pendingItem.timedOut) {
                      pendingItem.callback(hookErr, void 0, NOOP);
                    }
                  });
                }
              );
              return;
            }
            return this._afterConnect(client, pendingItem, idleListener);
          }
        });
      }
      _afterConnect(client, pendingItem, idleListener) {
        if (this.options.maxLifetimeSeconds !== 0) {
          const maxLifetimeTimeout = setTimeout(() => {
            this.log("ending client due to expired lifetime");
            this._expired.add(client);
            const idleIndex = this._idle.findIndex((idleItem) => idleItem.client === client);
            if (idleIndex !== -1) {
              this._acquireClient(
                client,
                new PendingItem((err, client2, clientRelease) => clientRelease()),
                idleListener,
                false
              );
            }
          }, this.options.maxLifetimeSeconds * 1e3);
          maxLifetimeTimeout.unref();
          client.once("end", () => clearTimeout(maxLifetimeTimeout));
        }
        return this._acquireClient(client, pendingItem, idleListener, true);
      }
      // acquire a client for a pending work item
      _acquireClient(client, pendingItem, idleListener, isNew) {
        if (isNew) {
          this.emit("connect", client);
        }
        this.emit("acquire", client);
        client.release = this._releaseOnce(client, idleListener);
        client.removeListener("error", idleListener);
        if (!pendingItem.timedOut) {
          if (isNew && this.options.verify) {
            this.options.verify(client, (err) => {
              if (err) {
                client.release(err);
                return pendingItem.callback(err, void 0, NOOP);
              }
              pendingItem.callback(void 0, client, client.release);
            });
          } else {
            pendingItem.callback(void 0, client, client.release);
          }
        } else {
          if (isNew && this.options.verify) {
            this.options.verify(client, client.release);
          } else {
            client.release();
          }
        }
      }
      // returns a function that wraps _release and throws if called more than once
      _releaseOnce(client, idleListener) {
        let released = false;
        return (err) => {
          if (released) {
            throwOnDoubleRelease();
          }
          released = true;
          this._release(client, idleListener, err);
        };
      }
      // release a client back to the poll, include an error
      // to remove it from the pool
      _release(client, idleListener, err) {
        client.on("error", idleListener);
        client._poolUseCount = (client._poolUseCount || 0) + 1;
        this.emit("release", err, client);
        if (err || this.ending || !client._queryable || client._ending || client._poolUseCount >= this.options.maxUses) {
          if (client._poolUseCount >= this.options.maxUses) {
            this.log("remove expended client");
          }
          return this._remove(client, this._pulseQueue.bind(this));
        }
        const isExpired = this._expired.has(client);
        if (isExpired) {
          this.log("remove expired client");
          this._expired.delete(client);
          return this._remove(client, this._pulseQueue.bind(this));
        }
        let tid;
        if (this.options.idleTimeoutMillis && this._isAboveMin()) {
          tid = setTimeout(() => {
            if (this._isAboveMin()) {
              this.log("remove idle client");
              this._remove(client, this._pulseQueue.bind(this));
            }
          }, this.options.idleTimeoutMillis);
          if (this.options.allowExitOnIdle) {
            tid.unref();
          }
        }
        if (this.options.allowExitOnIdle) {
          client.unref();
        }
        this._idle.push(new IdleItem(client, idleListener, tid));
        this._pulseQueue();
      }
      query(text, values, cb) {
        if (typeof text === "function") {
          const response2 = promisify2(this.Promise, text);
          setImmediate(function() {
            return response2.callback(new Error("Passing a function as the first parameter to pool.query is not supported"));
          });
          return response2.result;
        }
        if (typeof values === "function") {
          cb = values;
          values = void 0;
        }
        const response = promisify2(this.Promise, cb);
        cb = response.callback;
        this.connect((err, client) => {
          if (err) {
            return cb(err);
          }
          let clientReleased = false;
          const onError = (err2) => {
            if (clientReleased) {
              return;
            }
            clientReleased = true;
            client.release(err2);
            cb(err2);
          };
          client.once("error", onError);
          this.log("dispatching query");
          try {
            client.query(text, values, (err2, res) => {
              this.log("query dispatched");
              client.removeListener("error", onError);
              if (clientReleased) {
                return;
              }
              clientReleased = true;
              client.release(err2);
              if (err2) {
                return cb(err2);
              }
              return cb(void 0, res);
            });
          } catch (err2) {
            client.release(err2);
            return cb(err2);
          }
        });
        return response.result;
      }
      end(cb) {
        this.log("ending");
        if (this.ending) {
          const err = new Error("Called end on pool more than once");
          return cb ? cb(err) : this.Promise.reject(err);
        }
        this.ending = true;
        const promised = promisify2(this.Promise, cb);
        this._endCallback = promised.callback;
        this._pulseQueue();
        return promised.result;
      }
      get waitingCount() {
        return this._pendingQueue.length;
      }
      get idleCount() {
        return this._idle.length;
      }
      get expiredCount() {
        return this._clients.reduce((acc, client) => acc + (this._expired.has(client) ? 1 : 0), 0);
      }
      get totalCount() {
        return this._clients.length;
      }
    };
    module2.exports = Pool2;
  }
});

// node_modules/pg/lib/native/query.js
var require_query2 = __commonJS({
  "node_modules/pg/lib/native/query.js"(exports2, module2) {
    "use strict";
    var EventEmitter = require("events").EventEmitter;
    var util = require("util");
    var utils = require_utils();
    var NativeQuery = module2.exports = function(config, values, callback) {
      EventEmitter.call(this);
      config = utils.normalizeQueryConfig(config, values, callback);
      this.text = config.text;
      this.values = config.values;
      this.name = config.name;
      this.queryMode = config.queryMode;
      this.callback = config.callback;
      this.state = "new";
      this._arrayMode = config.rowMode === "array";
      this._emitRowEvents = false;
      this.on(
        "newListener",
        function(event) {
          if (event === "row") this._emitRowEvents = true;
        }.bind(this)
      );
    };
    util.inherits(NativeQuery, EventEmitter);
    var errorFieldMap = {
      sqlState: "code",
      statementPosition: "position",
      messagePrimary: "message",
      messageDetail: "detail",
      messageHint: "hint",
      context: "where",
      schemaName: "schema",
      tableName: "table",
      columnName: "column",
      dataTypeName: "dataType",
      constraintName: "constraint",
      sourceFile: "file",
      sourceLine: "line",
      sourceFunction: "routine"
    };
    NativeQuery.prototype.handleError = function(err) {
      const fields = this.native && this.native.pq.resultErrorFields();
      if (fields) {
        for (const key2 in fields) {
          const normalizedFieldName = errorFieldMap[key2] || key2;
          err[normalizedFieldName] = fields[key2];
        }
      }
      if (this.callback) {
        this.callback(err);
      } else {
        this.emit("error", err);
      }
      this.state = "error";
    };
    NativeQuery.prototype.then = function(onSuccess, onFailure) {
      return this._getPromise().then(onSuccess, onFailure);
    };
    NativeQuery.prototype.catch = function(callback) {
      return this._getPromise().catch(callback);
    };
    NativeQuery.prototype._getPromise = function() {
      if (this._promise) return this._promise;
      this._promise = new Promise(
        function(resolve, reject) {
          this._once("end", resolve);
          this._once("error", reject);
        }.bind(this)
      );
      return this._promise;
    };
    NativeQuery.prototype.submit = function(client) {
      this.state = "running";
      const self = this;
      this.native = client.native;
      client.native.arrayMode = this._arrayMode;
      let after = function(err, rows, results) {
        client.native.arrayMode = false;
        setImmediate(function() {
          self.emit("_done");
        });
        if (err) {
          return self.handleError(err);
        }
        if (self._emitRowEvents) {
          if (results.length > 1) {
            rows.forEach((rowOfRows, i) => {
              rowOfRows.forEach((row) => {
                self.emit("row", row, results[i]);
              });
            });
          } else {
            rows.forEach(function(row) {
              self.emit("row", row, results);
            });
          }
        }
        self.state = "end";
        self.emit("end", results);
        if (self.callback) {
          self.callback(null, results);
        }
      };
      if (process.domain) {
        after = process.domain.bind(after);
      }
      if (this.name) {
        if (this.name.length > 63) {
          console.error("Warning! Postgres only supports 63 characters for query names.");
          console.error("You supplied %s (%s)", this.name, this.name.length);
          console.error("This can cause conflicts and silent errors executing queries");
        }
        const values = (this.values || []).map(utils.prepareValue);
        if (client.namedQueries[this.name] !== void 0) {
          if (this.text && client.namedQueries[this.name] !== this.text) {
            const err = new Error(`Prepared statements must be unique - '${this.name}' was used for a different statement`);
            return after(err);
          }
          return client.native.execute(this.name, values, after);
        }
        return client.native.prepare(this.name, this.text, values.length, function(err) {
          if (err) return after(err);
          client.namedQueries[self.name] = self.text;
          return self.native.execute(self.name, values, after);
        });
      } else if (this.values) {
        if (!Array.isArray(this.values)) {
          const err = new Error("Query values must be an array");
          return after(err);
        }
        const vals = this.values.map(utils.prepareValue);
        client.native.query(this.text, vals, after);
      } else if (this.queryMode === "extended") {
        client.native.query(this.text, [], after);
      } else {
        client.native.query(this.text, after);
      }
    };
  }
});

// node_modules/pg/lib/native/client.js
var require_client2 = __commonJS({
  "node_modules/pg/lib/native/client.js"(exports2, module2) {
    var nodeUtils = require("util");
    var Native;
    try {
      Native = require("pg-native");
    } catch (e) {
      throw e;
    }
    var TypeOverrides2 = require_type_overrides();
    var EventEmitter = require("events").EventEmitter;
    var util = require("util");
    var ConnectionParameters = require_connection_parameters();
    var NativeQuery = require_query2();
    var queryQueueLengthDeprecationNotice = nodeUtils.deprecate(
      () => {
      },
      "Calling client.query() when the client is already executing a query is deprecated and will be removed in pg@9.0. Use async/await or an external async flow control mechanism instead."
    );
    var Client2 = module2.exports = function(config) {
      EventEmitter.call(this);
      config = config || {};
      this._Promise = config.Promise || global.Promise;
      this._types = new TypeOverrides2(config.types);
      this.native = new Native({
        types: this._types
      });
      this._queryQueue = [];
      this._ending = false;
      this._connecting = false;
      this._connected = false;
      this._queryable = true;
      this.pipeline = Boolean(config.pipeline);
      this._pipelineInFlight = false;
      const cp = this.connectionParameters = new ConnectionParameters(config);
      if (config.nativeConnectionString) cp.nativeConnectionString = config.nativeConnectionString;
      this.user = cp.user;
      Object.defineProperty(this, "password", {
        configurable: true,
        enumerable: false,
        writable: true,
        value: cp.password
      });
      this.database = cp.database;
      this.host = cp.host;
      this.port = cp.port;
      this.namedQueries = {};
    };
    Client2.Query = NativeQuery;
    util.inherits(Client2, EventEmitter);
    Client2.prototype._errorAllQueries = function(err) {
      const enqueueError = (query) => {
        process.nextTick(() => {
          query.native = this.native;
          query.handleError(err);
        });
      };
      if (this._hasActiveQuery()) {
        enqueueError(this._activeQuery);
        this._activeQuery = null;
      }
      this._queryQueue.forEach(enqueueError);
      this._queryQueue.length = 0;
    };
    Client2.prototype._connect = function(cb) {
      const self = this;
      if (this._connecting) {
        process.nextTick(() => cb(new Error("Client has already been connected. You cannot reuse a client.")));
        return;
      }
      this._connecting = true;
      this.connectionParameters.getLibpqConnectionString(function(err, conString) {
        if (self.connectionParameters.nativeConnectionString) conString = self.connectionParameters.nativeConnectionString;
        if (err) return cb(err);
        self.native.connect(conString, function(err2) {
          if (err2) {
            self.native.end();
            return cb(err2);
          }
          self._connected = true;
          self.native.on("error", function(err3) {
            self._queryable = false;
            self._errorAllQueries(err3);
            self.emit("error", err3);
          });
          self.native.on("notification", function(msg) {
            self.emit("notification", {
              channel: msg.relname,
              payload: msg.extra
            });
          });
          self.emit("connect");
          self._pulseQueryQueue(true);
          cb(null, this);
        });
      });
    };
    Client2.prototype.connect = function(callback) {
      if (callback) {
        this._connect(callback);
        return;
      }
      return new this._Promise((resolve, reject) => {
        this._connect((error) => {
          if (error) {
            reject(error);
          } else {
            resolve(this);
          }
        });
      });
    };
    Client2.prototype.query = function(config, values, callback) {
      let query;
      let result;
      let readTimeout;
      let readTimeoutTimer;
      let queryCallback;
      if (config === null || config === void 0) {
        throw new TypeError("Client was passed a null or undefined query");
      } else if (typeof config.submit === "function") {
        readTimeout = config.query_timeout || this.connectionParameters.query_timeout;
        result = query = config;
        if (typeof values === "function") {
          config.callback = values;
        }
      } else {
        readTimeout = config.query_timeout || this.connectionParameters.query_timeout;
        query = new NativeQuery(config, values, callback);
        if (!query.callback) {
          let resolveOut, rejectOut;
          result = new this._Promise((resolve, reject) => {
            resolveOut = resolve;
            rejectOut = reject;
          }).catch((err) => {
            Error.captureStackTrace(err);
            throw err;
          });
          query.callback = (err, res) => err ? rejectOut(err) : resolveOut(res);
        }
      }
      if (readTimeout) {
        queryCallback = query.callback || (() => {
        });
        readTimeoutTimer = setTimeout(() => {
          const error = new Error("Query read timeout");
          process.nextTick(() => {
            query.handleError(error, this.connection);
          });
          queryCallback(error);
          query.callback = () => {
          };
          const index = this._queryQueue.indexOf(query);
          if (index > -1) {
            this._queryQueue.splice(index, 1);
          }
          this._pulseQueryQueue();
        }, readTimeout);
        query.callback = (err, res) => {
          clearTimeout(readTimeoutTimer);
          queryCallback(err, res);
        };
      }
      if (!this._queryable) {
        query.native = this.native;
        process.nextTick(() => {
          query.handleError(new Error("Client has encountered a connection error and is not queryable"));
        });
        return result;
      }
      if (this._ending) {
        query.native = this.native;
        process.nextTick(() => {
          query.handleError(new Error("Client was closed and is not queryable"));
        });
        return result;
      }
      if (this._queryQueue.length > 0 && !this.pipeline) {
        queryQueueLengthDeprecationNotice();
      }
      this._queryQueue.push(query);
      this._pulseQueryQueue();
      return result;
    };
    Client2.prototype.end = function(cb) {
      const self = this;
      this._ending = true;
      if (this._connecting && !this._connected) {
        this.once("connect", () => {
          this.end(() => {
          });
        });
      }
      let result;
      if (!cb) {
        result = new this._Promise(function(resolve, reject) {
          cb = (err) => err ? reject(err) : resolve();
        });
      }
      const doEnd = function() {
        self.native.end(function() {
          self._connected = false;
          self._errorAllQueries(new Error("Connection terminated"));
          process.nextTick(() => {
            self.emit("end");
            if (cb) cb();
          });
        });
      };
      if (this.pipeline && (this._pipelineInFlight || this._queryQueue.length > 0)) {
        this.once("drain", doEnd);
      } else {
        doEnd();
      }
      return result;
    };
    Client2.prototype._hasActiveQuery = function() {
      return this._activeQuery && this._activeQuery.state !== "error" && this._activeQuery.state !== "end";
    };
    Client2.prototype._pulseQueryQueue = function(initialConnection) {
      if (!this._connected) {
        return;
      }
      if (this.pipeline && !initialConnection) {
        return this._pulsePipelinedQueryQueue();
      }
      if (this._hasActiveQuery()) {
        return;
      }
      const query = this._queryQueue.shift();
      if (!query) {
        if (!initialConnection) {
          this.emit("drain");
        }
        return;
      }
      this._activeQuery = query;
      query.submit(this);
      const self = this;
      query.once("_done", function() {
        self._pulseQueryQueue();
      });
    };
    Client2.prototype._pulsePipelinedQueryQueue = function() {
      if (!this._connected || this._pipelineInFlight) {
        return;
      }
      if (this._queryQueue.length === 0) {
        if (this.hasExecuted) {
          this.emit("drain");
        }
        return;
      }
      this._pipelineInFlight = true;
      const self = this;
      const queries = [];
      const nativeQueries = [];
      const utils = require_utils();
      while (this._queryQueue.length > 0) {
        const query = this._queryQueue.shift();
        this.hasExecuted = true;
        nativeQueries.push(query);
        const values = query.values ? query.values.map(utils.prepareValue) : null;
        const pipelineEntry = { text: query.text, name: query.name, arrayMode: query._arrayMode };
        if (values) {
          pipelineEntry.values = values;
        }
        if (query.name && this.namedQueries[query.name]) {
          pipelineEntry._alreadyPrepared = true;
        }
        queries.push(pipelineEntry);
      }
      this.native.pipeline(queries, function(err, results) {
        self._pipelineInFlight = false;
        if (err) {
          self._connected = false;
          self._queryable = false;
          for (let i = 0; i < nativeQueries.length; i++) {
            const q = nativeQueries[i];
            q.native = self.native;
            q.handleError(err);
          }
          self._errorAllQueries(err);
          self.emit("error", err);
          self.emit("end");
          return;
        }
        for (let i = 0; i < nativeQueries.length; i++) {
          const q = nativeQueries[i];
          const r = results[i];
          q.native = self.native;
          if (r.err) {
            q.handleError(r.err);
          } else {
            if (q.name) {
              self.namedQueries[q.name] = q.text;
            }
            q.state = "end";
            q.emit("end", r.result);
            if (q.callback) {
              q.callback(null, r.result);
            }
          }
          setImmediate(function() {
            q.emit("_done");
          });
        }
        self._pulsePipelinedQueryQueue();
      });
    };
    Client2.prototype.cancel = function(query) {
      if (this._activeQuery === query) {
        this.native.cancel(function() {
        });
      } else if (this._queryQueue.indexOf(query) !== -1) {
        this._queryQueue.splice(this._queryQueue.indexOf(query), 1);
      }
    };
    Client2.prototype.ref = function() {
    };
    Client2.prototype.unref = function() {
    };
    Client2.prototype.setTypeParser = function(oid, format, parseFn) {
      return this._types.setTypeParser(oid, format, parseFn);
    };
    Client2.prototype.getTypeParser = function(oid, format) {
      return this._types.getTypeParser(oid, format);
    };
    Client2.prototype.isConnected = function() {
      return this._connected;
    };
    Client2.prototype.getTransactionStatus = function() {
      return this.native.getTransactionStatus();
    };
  }
});

// node_modules/pg/lib/native/index.js
var require_native = __commonJS({
  "node_modules/pg/lib/native/index.js"(exports2, module2) {
    "use strict";
    module2.exports = require_client2();
  }
});

// node_modules/pg/lib/index.js
var require_lib2 = __commonJS({
  "node_modules/pg/lib/index.js"(exports2, module2) {
    "use strict";
    var Client2 = require_client();
    var defaults2 = require_defaults();
    var Connection2 = require_connection();
    var Result2 = require_result();
    var utils = require_utils();
    var Pool2 = require_pg_pool();
    var TypeOverrides2 = require_type_overrides();
    var { DatabaseError: DatabaseError2 } = require_dist();
    var { escapeIdentifier: escapeIdentifier2, escapeLiteral: escapeLiteral2 } = require_utils();
    var poolFactory = (Client3) => {
      return class BoundPool extends Pool2 {
        constructor(options) {
          super(options, Client3);
        }
      };
    };
    var PG = function(clientConstructor2) {
      this.defaults = defaults2;
      this.Client = clientConstructor2;
      this.Query = this.Client.Query;
      this.Pool = poolFactory(this.Client);
      this._pools = [];
      this.Connection = Connection2;
      this.types = require_pg_types();
      this.DatabaseError = DatabaseError2;
      this.TypeOverrides = TypeOverrides2;
      this.escapeIdentifier = escapeIdentifier2;
      this.escapeLiteral = escapeLiteral2;
      this.Result = Result2;
      this.utils = utils;
    };
    var clientConstructor = Client2;
    var forceNative = false;
    try {
      forceNative = !!process.env.NODE_PG_FORCE_NATIVE;
    } catch {
    }
    if (forceNative) {
      clientConstructor = require_native();
    }
    module2.exports = new PG(clientConstructor);
    Object.defineProperty(module2.exports, "native", {
      configurable: true,
      enumerable: false,
      get() {
        let native = null;
        try {
          native = new PG(require_native());
        } catch (err) {
          if (err.code !== "MODULE_NOT_FOUND") {
            throw err;
          }
        }
        Object.defineProperty(module2.exports, "native", {
          value: native
        });
        return native;
      }
    });
  }
});

// src/papo.js
var RUIM = ["porra", "caralho", "merda", "bosta", "puta", "puto", "putaria", "buceta", "boceta", "pinto", "piroca", "rola", "cu", "c\xFA", "foder", "foda", "fodase", "fudido", "fdp", "vsf", "vtnc", "tnc", "pqp", "arrombado", "arrombada", "viado", "viadinho", "bicha", "sapat\xE3o", "corno", "cacete", "desgra\xE7a", "desgracado", "desgra\xE7ado", "otario", "ot\xE1rio", "idiota", "imbecil", "retardado", "retardada", "vagabundo", "vagabunda", "piranha", "vadia", "safado", "safada", "macaco", "nazista", "hitler", "sexo", "sexy", "pelado", "pelada", "nude", "nudes", "penis", "p\xEAnis", "vagina", "peito", "bunda", "fuck", "shit", "bitch", "dick", "pussy", "nigga", "nigger", "gay", "lixo humano", "se mata", "se matar", "morre", "suicidio", "suic\xEDdio"];
var sem = (s) => s.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase();
var RX = RUIM.map((w) => new RegExp("(^|[^a-z0-9])(" + sem(w).replace(/[.*+?^${}()|[\]\\]/g, "\\$&").split("").join("[\\s._*-]*") + ")(?=$|[^a-z0-9])", "g"));
function limpaPapo(t) {
  let s = String(t ?? "").replace(/[\u0000-\u001f\u200b-\u200f\u202a-\u202e\u2066-\u2069<>]/g, "").replace(/\s+/g, " ").trim().slice(0, 120);
  if (!s) return "";
  s = s.replace(/(https?:\/\/|www\.)\S+|\S+\.(com|net|org|gg|io|br|me|xyz|ly)(\/\S*)?/gi, "***").replace(/(\+?\d[\d\s().-]{7,}\d)/g, "***").replace(/@\w+/g, "***");
  let n2 = sem(s);
  const ch = [...s];
  if (ch.length !== n2.length) return s;
  for (const r of RX) {
    r.lastIndex = 0;
    let m;
    while (m = r.exec(n2)) {
      const i = m.index + m[1].length;
      for (let k = i; k < i + m[2].length; k++) if (ch[k] !== " ") ch[k] = "*";
    }
  }
  s = ch.join("");
  return /^[*\s]*$/.test(s) ? "" : s;
}

// src/mercado.js
var import_crypto = require("crypto");
var RL = { MIN: 200, MAX: 2e4, MES: 2e4, ATE: 30 * 6e4, RES: 45 * 6e4, DIAS: 7, MAXA: 5, PC: 10 };
var sha = (t) => (0, import_crypto.createHash)("sha256").update(t);
var EMC = "doacao@flocorios.onrender.com";
var rlCfg = (c) => ({ on: c?.on ? 1 : 0, pc: Number.isInteger(c?.pc) && c.pc >= 0 && c.pc <= 30 ? c.pc : RL.PC });
var taxa = (v, pc) => Math.floor(v * pc / 100);
function mercado({ CT: CT2, cfg, loja, idade = null, temIdade = () => typeof idade === "function", banco = () => true, env = {}, site, api = "https://api.mercadopago.com", aut = "https://auth.mercadopago.com.br/authorization", avisa = () => {
}, log = console }) {
  const id = String(env.MP_APP_ID || "").trim(), seg = String(env.MP_APP_SECRET || "").trim(), chv2 = String(env.MP_CHAVE_CONTAS || "").trim(), K = chv2.length >= 24 ? sha(chv2).digest() : null;
  const falta = () => [.../^\d{4,24}$/.test(id) && seg.length >= 16 ? [] : ["app"], ...K ? [] : ["chave"], ...banco() ? [] : ["banco"], ...temIdade() ? [] : ["idade"]], lig = () => rlCfg(cfg()).on && !falta().length;
  const adulto = async (n2) => {
    try {
      return typeof idade === "function" && await idade(n2) === true;
    } catch (e) {
      log.error("Idade:", e.message);
      return false;
    }
  };
  const fecha3 = (n2, o) => {
    const iv = (0, import_crypto.randomBytes)(12), c = (0, import_crypto.createCipheriv)("aes-256-gcm", K, iv);
    c.setAAD(Buffer.from(n2));
    const x = Buffer.concat([c.update(JSON.stringify(o)), c.final()]);
    return [iv, c.getAuthTag(), x].map((b) => b.toString("base64")).join(".");
  };
  const abre2 = (n2, s) => {
    const [iv, t, x] = String(s).split(".").map((b) => Buffer.from(b, "base64")), d = (0, import_crypto.createDecipheriv)("aes-256-gcm", K, iv);
    d.setAAD(Buffer.from(n2));
    d.setAuthTag(t);
    return JSON.parse(Buffer.concat([d.update(x), d.final()]));
  };
  const chama = async (cam, tk, o = {}) => {
    const r = await fetch(api + cam, { ...o, signal: AbortSignal.timeout(12e3), headers: { ...tk ? { authorization: "Bearer " + tk } : {}, "content-type": "application/json", ...o.headers } });
    let d = null;
    try {
      d = await r.json();
    } catch {
    }
    if (!r.ok) {
      const e = Error("Mercado Pago " + r.status);
      e.st = r.status;
      throw e;
    }
    if (!d) throw Error("Mercado Pago sem resposta");
    return d;
  };
  const pedeTok = async (o) => {
    const d = await chama("/oauth/token", null, { method: "POST", body: JSON.stringify({ client_id: id, client_secret: seg, ...o }) });
    if (typeof d.access_token !== "string" || typeof d.refresh_token !== "string") throw Error("Mercado Pago n\xE3o deu o acesso");
    return { a: d.access_token, r: d.refresh_token, u: String(d.user_id || ""), x: Date.now() + (+d.expires_in || 15552e3) * 1e3 };
  };
  const est = /* @__PURE__ */ new Map();
  function liga2(n2) {
    const ag = Date.now();
    for (const [k, e] of est) if (ag - e.t > 6e5 || e.n === n2) est.delete(k);
    if (est.size > 2e3) return null;
    const s = (0, import_crypto.randomBytes)(24).toString("hex"), ver2 = (0, import_crypto.randomBytes)(40).toString("base64url");
    est.set(s, { n: n2, ver: ver2, t: ag });
    return aut + "?" + new URLSearchParams({ client_id: id, response_type: "code", platform_id: "mp", state: s, redirect_uri: site + "/mpvolta", code_challenge: sha(ver2).digest("base64url"), code_challenge_method: "S256" });
  }
  async function volta2(code2, s) {
    const e = est.get(String(s));
    est.delete(String(s));
    if (!lig() || !e || Date.now() - e.t > 6e5 || typeof code2 !== "string" || !/^[\w.-]{6,200}$/.test(code2)) return null;
    const t = await pedeTok({ grant_type: "authorization_code", code: code2, redirect_uri: site + "/mpvolta", code_verifier: e.ver }), c = await CT2();
    const r = await c.mpMarca(e.n, 1);
    if (!r.ok) return null;
    await loja.pk("rt:" + e.n, { s: fecha3(e.n, t) });
    return e.n;
  }
  const uso = /* @__PURE__ */ new Map(), token = (n2) => {
    if (uso.has(n2)) return uso.get(n2);
    const p = (async () => {
      const o = await loja.lk("rt:" + n2);
      if (!o || !K) return null;
      let t = abre2(n2, o.s);
      if (t.x - Date.now() < 30 * 864e5) {
        try {
          t = await pedeTok({ grant_type: "refresh_token", refresh_token: t.r });
          await loja.pk("rt:" + n2, { s: fecha3(n2, t) });
        } catch (e) {
          if (t.x < Date.now()) throw e;
        }
      }
      return t.a;
    })().finally(() => uso.delete(n2));
    uso.set(n2, p);
    return p;
  };
  const titular = async (n2) => {
    const tk = await token(n2);
    if (!tk) return null;
    const d = await chama("/users/me", tk), i = d.identification || {};
    return /cpf/i.test(i.type || "") ? String(i.number || "").replace(/\D/g, "") : "";
  };
  const todos = async () => (await loja.lp("ra:")).map((x) => x.v), pend = async () => (await loja.lp("rp:")).map((x) => x.v);
  async function desliga(n2) {
    if ((await todos()).some((a) => a.ct === n2) || (await pend()).some((p) => p.ct === n2)) return { erro: "Retire seus an\xFAncios em dinheiro antes de desligar." };
    await loja.dk("rt:" + n2);
    await (await CT2()).mpMarca(n2, 0);
    return { ok: 1 };
  }
  const pub = (a, n2) => ({ id: a.id, k: a.k, n: a.nk, da: a.da, f: a.f, v: a.v, t: a.t, ...n2 && (a.ct === n2 || a.n === n2) ? { eu: 1, cn: a.k === "ct" ? a.n : void 0 } : {} });
  async function ver(n2) {
    const l = lig() && !!n2 && await adulto(n2), A = n2 || l ? await todos() : [], c = rlCfg(cfg());
    return { on: l ? 1 : 0, pc: c.pc, liga: n2 && K && await loja.lk("rt:" + n2) ? 1 : 0, l: l ? A.sort((a, b) => b.t - a.t).slice(0, 60).map((a) => pub(a, n2)) : [], m: n2 ? A.filter((a) => a.ct === n2 || a.n === n2).map((a) => pub(a, n2)) : [] };
  }
  const preco = (v) => Number.isInteger(v) && v >= RL.MIN && v <= RL.MAX;
  async function anuncia({ ct, nk, k, da, n: n2, v }) {
    if (!lig()) return { erro: "A venda em dinheiro est\xE1 desligada." };
    if (!preco(v)) return { erro: "O pre\xE7o vai de R$ " + RL.MIN / 100 + " a R$ " + RL.MAX / 100 + "." };
    if (!await adulto(ct)) return { erro: "Confirme a sua idade antes de vender em dinheiro." };
    if (!await loja.lk("rt:" + ct)) return { erro: "Ligue a sua conta do Mercado Pago em Config antes de vender." };
    if ((await todos()).filter((a2) => a2.ct === ct).length >= RL.MAXA) return { erro: "Voc\xEA j\xE1 tem " + RL.MAXA + " an\xFAncios em dinheiro." };
    const c = await CT2(), a = { id: (0, import_crypto.randomUUID)(), k, ct, nk, n: k === "ct" ? n2 : ct, da: k === "sk" ? da : null, v, t: Date.now() };
    if (k === "sk") {
      await loja.pk("ra:" + a.id, a);
      const r2 = await c.guarda(ct, a.id, da);
      if (!r2.ok) {
        await loja.dk("ra:" + a.id);
        return r2;
      }
      return { ok: 1, a, tv: r2.tv };
    }
    const r = await c.anuncia(n2, a.id);
    if (!r.ok) return r;
    a.f = r.foto;
    await loja.pk("ra:" + a.id, a).catch(async (e) => {
      await c.anuncia(n2, null);
      throw e;
    });
    return { ok: 1, a };
  }
  async function tira(ct, aid) {
    const a = await loja.lk("ra:" + aid);
    if (!a || a.ct !== ct && a.n !== ct) return { erro: "Esse an\xFAncio j\xE1 acabou." };
    const r = await (await CT2()).solta(a.n, a.id, a.k);
    if (r.erro === "uso") return { erro: "Algu\xE9m est\xE1 pagando agora. Tente de novo daqui a pouco." };
    if (!r.ok && r.erro !== "feita") return r;
    await loja.dk("ra:" + a.id);
    return { ok: 1, a, L: r.L, tv: r.tv };
  }
  const lim2 = /* @__PURE__ */ new Map();
  async function compra({ ct, aid, sh: sh2, uid }) {
    if (!lig()) return { erro: "A venda em dinheiro est\xE1 desligada." };
    const ag = Date.now(), q = (lim2.get(ct) || []).filter((t) => ag - t < 36e5);
    if (q.length >= 6) return { erro: "Muitos Pix gerados. Tente de novo daqui a pouco." };
    if (lim2.size > 5e3) lim2.clear();
    lim2.set(ct, [...q, ag]);
    if (!await adulto(ct)) return { erro: "Confirme a sua idade antes de comprar em dinheiro." };
    const a = await loja.lk("ra:" + aid);
    if (!a) return { erro: "Esse an\xFAncio j\xE1 acabou." };
    if (a.ct === ct || a.n === ct) return { erro: "Esse an\xFAncio \xE9 seu." };
    if (!await adulto(a.ct)) return { erro: "Esse vendedor n\xE3o pode receber agora." };
    if (a.k === "ct" && !sh2) return { erro: "Crie a senha nova da conta." };
    const P = await pend();
    if (P.some((p2) => p2.b === ct && p2.st !== "dev" && ag - p2.t < RL.ATE)) return { erro: "Voc\xEA j\xE1 tem um Pix esperando. Pague ou espere ele vencer." };
    const M2 = (await loja.lp("rv:")).filter((x2) => x2.v.b === ct && ag - x2.v.t < 30 * 864e5).reduce((s, x2) => s + x2.v.v, 0);
    if (M2 + a.v > RL.MES) return { erro: "O limite \xE9 de R$ " + RL.MES / 100 + " por m\xEAs em cada conta." };
    const tk = await token(a.ct).catch(() => null);
    if (!tk) return { erro: "Esse vendedor precisa ligar o Mercado Pago de novo." };
    const ref = "fl-" + (0, import_crypto.randomUUID)(), c = await CT2(), r = await c.reserva(a.n, a.id, ct, ref, ag + RL.RES, a.k === "ct" ? a.f : null);
    if (!r.ok) {
      if (["feita", "mudou"].includes(r.erro)) {
        if (r.erro === "mudou") await c.solta(a.n, a.id, a.k);
        await loja.dk("ra:" + a.id);
      }
      return { erro: { uso: "Outra pessoa est\xE1 pagando agora. Tente daqui a pouco.", feita: "Esse an\xFAncio j\xE1 acabou.", mudou: "A conta mudou depois do an\xFAncio. Ela saiu da lista.", ja: "Voc\xEA j\xE1 tem um desses visuais.", nova: "Jogue 10 partidas para comprar.", venda: "A sua conta est\xE1 \xE0 venda. Retire o an\xFAncio antes." }[r.erro] || "N\xE3o deu para comprar agora." };
    }
    const p = { ref, a, b: ct, uid, v: a.v, ct: a.ct, tx: taxa(a.v, rlCfg(cfg()).pc), t: ag, st: "cria", ...a.k === "ct" ? { sh: sh2 } : {} }, ach = "rp:" + ref;
    await loja.pk(ach, p).catch(async (e) => {
      await c.livra(a.n, a.id, ref, a.k);
      throw e;
    });
    let d;
    try {
      d = await chama("/v1/payments", tk, { method: "POST", headers: { "x-idempotency-key": ref }, body: JSON.stringify({ transaction_amount: a.v / 100, ...p.tx ? { application_fee: p.tx / 100 } : {}, description: a.k === "ct" ? "Flocorios: conta de jogo" : "Flocorios: visual de personagem", payment_method_id: "pix", external_reference: ref, date_of_expiration: new Date(ag + RL.ATE).toISOString().replace("Z", "+00:00"), payer: { email: EMC }, .../^https:/.test(site || "") ? { notification_url: site + "/pixaviso" } : {} }) });
    } catch (e) {
      log.error("Venda em reais:", e.message);
      if (e.st >= 400 && e.st < 500) {
        await c.livra(a.n, a.id, ref, a.k);
        await loja.dk(ach);
      }
      return { erro: "N\xE3o deu para gerar o Pix agora. Tente de novo daqui a pouco." };
    }
    const x = d.point_of_interaction?.transaction_data, pid = String(d.id || "");
    if (!/^\d{1,24}$/.test(pid) || typeof x?.qr_code !== "string") return { erro: "O Mercado Pago n\xE3o devolveu o Pix. Tente de novo." };
    p.pid = pid;
    p.st = "pend";
    pids.set(pid, ref);
    await loja.pk(ach, p);
    return { ok: 1, v: a.v / 100, cod: x.qr_code.slice(0, 1200), img: /^[A-Za-z0-9+/=]+$/.test(x.qr_code_base64 || "") ? x.qr_code_base64 : "", ate: ag + RL.ATE, rl: 1 };
  }
  const pids = /* @__PURE__ */ new Map(), indo = /* @__PURE__ */ new Map();
  const confere2 = (ref) => {
    if (indo.has(ref)) return indo.get(ref);
    const f = (async () => {
      const p = await loja.lk("rp:" + ref);
      if (!p) return null;
      const a = p.a, c = await CT2(), k = "rp:" + ref, tk = await token(p.ct);
      if (!tk) return null;
      if (!p.pid) {
        const l = (await chama("/v1/payments/search?external_reference=" + encodeURIComponent(ref), tk)).results || [], x = l.find((x2) => x2.external_reference === ref);
        if (!x) {
          if (Date.now() - p.t > RL.RES) {
            await c.livra(a.n, a.id, ref, a.k);
            await loja.dk(k);
          }
          return null;
        }
        p.pid = String(x.id);
        p.st = "pend";
        pids.set(p.pid, ref);
        await loja.pk(k, p);
      }
      const d = await chama("/v1/payments/" + p.pid, tk);
      if (d.external_reference !== ref || String(d.id) !== p.pid) return null;
      const fim = async (st) => {
        const { sh: sh2, ...o } = p;
        await loja.pk("rv:" + ref, { ...o, st, f: Date.now() });
        await loja.dk(k);
        pids.delete(p.pid);
      };
      if (d.status === "approved") {
        if (p.st !== "dev") {
          const certo = Math.round(d.transaction_amount * 100) === p.v && (d.currency_id || "BRL") === "BRL", r = !certo ? { erro: "valor" } : a.k === "sk" ? await c.entregaVis(a.n, p.b, a.id, ref) : await c.vendeReal(a.n, p.b, a.id, ref, a.f, p.sh);
          if (r.ok) {
            await loja.dk("ra:" + a.id);
            await fim("ok");
            avisa("ok", p, r);
            return "ok";
          }
          p.st = "dev";
          p.pq = r.erro;
          await loja.pk(k, p);
          await c.livra(a.n, a.id, ref, a.k);
        }
        try {
          await chama("/v1/payments/" + p.pid + "/refunds", tk, { method: "POST", headers: { "x-idempotency-key": "dev-" + ref }, body: "{}" });
        } catch (e) {
          log.error("Devolu\xE7\xE3o pendente:", ref, e.message);
          if (!p.av) {
            p.av = 1;
            await loja.pk(k, p);
            avisa("falhou", p);
          }
          return "dev";
        }
        await fim("devolvido");
        avisa("devolvido", p);
        return "devolvido";
      }
      if (["refunded", "charged_back"].includes(d.status) && p.st === "dev") {
        await fim("devolvido");
        avisa("devolvido", p);
        return "devolvido";
      }
      if (["cancelled", "rejected", "refunded", "charged_back"].includes(d.status)) {
        await c.livra(a.n, a.id, ref, a.k);
        await loja.dk(k);
        pids.delete(p.pid);
        return "fim";
      }
      return d.status;
    })().catch((e) => {
      log.error("Venda em reais:", e.message);
      return null;
    }).finally(() => indo.delete(ref));
    indo.set(ref, f);
    return f;
  };
  let vez = 0, rod = false;
  const ronda = async (tudo) => {
    if (rod || !K) return;
    rod = true;
    try {
      vez++;
      for (const p of await pend()) {
        if (p.pid) pids.set(p.pid, p.ref);
        const i = Date.now() - p.t;
        if (tudo || (i < RL.RES ? p.st !== "dev" || vez % 12 === 0 : vez % 60 === 0)) await confere2(p.ref);
      }
      if (tudo || vez % 60 === 0) {
        const c = await CT2();
        for (const a of await todos()) if (Date.now() - a.t > RL.DIAS * 864e5) await tira(a.ct, a.id).then((r) => {
          if (r.ok) avisa("venceu", { a, ct: a.ct }, r);
        });
      }
    } catch (e) {
      log.error("Ronda:", e.message);
    } finally {
      rod = false;
    }
  };
  const tm = setInterval(() => ronda(), 5e3);
  tm.unref?.();
  return { falta, lig, liga: liga2, titular, volta: volta2, desliga, ver, anuncia, tira, compra, confere: confere2, ronda, adulto, pid: (x) => pids.get(String(x)), vendas: async () => (await loja.lp("rv:")).map((x) => x.v).sort((a, b) => b.f - a.f).slice(0, 60).map((p) => ({ st: p.st, v: p.v, tx: p.tx, k: p.a.k, t: p.f, ct: p.ct, b: p.b, pid: p.pid })) };
}

// src/idade.js
var cpfOk = (c) => {
  if (!/^\d{11}$/.test(c) || /^(\d)\1+$/.test(c)) return false;
  for (const n2 of [9, 10]) {
    let s = 0;
    for (let i = 0; i < n2; i++) s += +c[i] * (n2 + 1 - i);
    if (s * 10 % 11 % 10 !== +c[n2]) return false;
  }
  return true;
};
var nascOk = (d) => {
  const m = /^(\d{4})-(\d\d)-(\d\d)$/.exec(d || "");
  if (!m) return false;
  const x = /* @__PURE__ */ new Date(d + "T12:00:00Z");
  return !Number.isNaN(+x) && x.toISOString().slice(0, 10) === d && +m[1] >= 1900;
};
var maior = (d, ag = Date.now()) => {
  const h = new Date(ag - 108e5).toISOString().slice(0, 10);
  return nascOk(d) && +d.slice(0, 4) + 18 + d.slice(4) <= h;
};
async function confereCpf({ cpf, nasc, chave, api = "https://naturalperson.api.nfe.io" }) {
  const r = await fetch(`${api}/v1/naturalperson/status/${cpf}/${nasc}`, { signal: AbortSignal.timeout(2e4), headers: { "X-NFEIO-APIKEY": chave, accept: "application/json" } });
  if (r.status === 404 || r.status === 400) return false;
  if (!r.ok) throw Error("servi\xE7o " + r.status);
  const d = await r.json();
  return String(d?.status || "").toLowerCase() === "regular" && (!d.birthOn || String(d.birthOn).slice(0, 10) === nasc);
}

// src/pix.js
var import_crypto2 = require("crypto");
var PIX_MIN = 1;
var PIX_MAX = 1e3;
var PIX_META = 150;
var DUR = 60 * 6e4;
var VDK = { esm: "gemas", sem: "de ouro", ped: "almas" };
var VD_MES = 100;
var VD0 = () => ({ on: 0, pk: [{ k: "esm", q: 80, p: 5 }, { k: "esm", q: 180, p: 10 }, { k: "esm", q: 400, p: 20 }], l: [], tot: 0, n: 0 });
var pkOk = (l) => Array.isArray(l) && l.length > 0 && l.length <= 8 && l.every((x) => x && Object.hasOwn(VDK, x.k) && Number.isInteger(x.q) && x.q >= 1 && x.q <= 1e5 && Number.isFinite(x.p) && x.p >= 1 && x.p <= 200);
var zero = () => ({ meta: PIX_META, tot: 0, n: 0, l: [], pd: {}, ok: [] });
var poeRk = (q, k, n2, v, pn) => {
  if (!pn || !k) return;
  const r = q.rk || (q.rk = {}), o = r[k] || (r[k] = { v: 0, c: 0 });
  o.n = n2;
  o.v += v;
  o.c++;
  const ks = Object.keys(r);
  if (ks.length > 600) {
    const top = new Set(Object.entries(r).sort((a, b) => b[1].v - a[1].v).slice(0, 500).map(([x]) => x));
    for (const x of ks) if (!top.has(x)) delete r[x];
  }
};
function somaVq(a, b) {
  if (!b) return a;
  if (!a) return b;
  const ja = new Set(b.ok), nv = (a.l || []).filter((x) => !ja.has(x.id)), r = { ...b, l: [...nv, ...b.l].slice(0, 300), ok: [...nv.map((x) => x.id), ...b.ok].slice(0, 3e3), tot: b.tot + nv.reduce((s, x) => s + Math.round(x.v * 100), 0), n: b.n + nv.length, pd: { ...b.pd, ...a.pd } };
  r.rk = { ...b.rk || {} };
  for (const x of nv) poeRk(r, x.k, x.n, Math.round(x.v * 100), x.pn);
  for (const id of r.ok) delete r.pd[id];
  return r;
}
function vaquinha({ vendeu = () => {
}, S: S2, salvo, persist: persist2, limpa: limpa2, token, site, api = "https://api.mercadopago.com", avisa = () => {
}, log = console }) {
  token = String(token || "").trim();
  const Q = () => S2.vq || (S2.vq = zero()), cent = (v) => Math.round(v * 100);
  const ativo = () => !!token && salvo();
  const chama = async (cam, o = {}) => {
    const r = await fetch(api + cam, { ...o, signal: AbortSignal.timeout(12e3), headers: { authorization: "Bearer " + token, "content-type": "application/json", ...o.headers } });
    let d = null;
    try {
      d = await r.json();
    } catch {
    }
    if (!r.ok) {
      const e = Error("Mercado Pago " + r.status + " " + String(d?.message || "").slice(0, 160));
      e.st = r.status;
      throw e;
    }
    return d;
  };
  const lista = (q) => q.l.filter((x) => x.it && x.it.k !== "af" || x.pn || x.pm && x.tx).slice(0, 40).map((x) => [x.pn ? x.n : "", x.v, x.t, x.pm ? x.tx : "", ...x.it ? [x.it] : []]);
  const rank = (q) => Object.values(q.rk || {}).sort((a, b) => b.v - a.v).slice(0, 50).map((x) => [x.n, x.v / 100, x.c]);
  const pub = (dono) => {
    const q = S2.vq || zero();
    return { t: "vaq", on: ativo() ? 1 : 0, meta: q.meta, tot: q.tot / 100, n: q.n, dd: lista(q), rk: rank(q), ...dono ? { l: q.l.slice(0, 100).map(({ k, ...x }) => x), tk: token ? 1 : 0 } : {} };
  };
  const lim2 = /* @__PURE__ */ new Map();
  let gl = [];
  async function cria({ quem, quemIp, v, tx, nome, k, pn, pm, it, ct, card, af }) {
    const ag = Date.now();
    if (!ativo()) return { erro: "As doa\xE7\xF5es ainda n\xE3o est\xE3o abertas." };
    v = Math.round(Number(v) * 100) / 100;
    if (!Number.isFinite(v) || v < PIX_MIN || v > PIX_MAX) return { erro: `Escolha um valor de R$ ${PIX_MIN} a R$ ${PIX_MAX}.` };
    for (const [k2, l] of lim2) if (!l.some((t) => ag - t < 36e5)) lim2.delete(k2);
    gl = gl.filter((t) => ag - t < 36e5);
    const A = (lim2.get(quem) || []).filter((t) => ag - t < 36e5), B = (lim2.get("i" + quemIp) || []).filter((t) => ag - t < 36e5);
    if (A.length && ag - A[A.length - 1] < 5e3) return { erro: "Espere alguns segundos e tente de novo." };
    if (A.length >= 10 || B.length >= 20 || gl.length >= 200) return { erro: "Muitos Pix gerados. Tente de novo daqui a pouco." };
    A.push(ag);
    B.push(ag);
    gl.push(ag);
    lim2.set(quem, A);
    lim2.set("i" + quemIp, B);
    const ref = "flocorios-" + (0, import_crypto2.randomUUID)();
    const desc = it ? it.k === "per" ? `Flocorios: personagem ${it.nome}` : it.k === "pro" ? "Flocorios: Pro Pass da temporada" : it.k === "af" ? "Flocorios: entrada de afiliado" : `Flocorios: ${it.q} ${VDK[it.k]}` : "Doa\xE7\xE3o para o Flocorios";
    const guarda = (chave) => {
      Q().pd[chave] = { ref, v: cent(v), tx: limpa2(String(tx || "")).slice(0, 200), n: nome, q: quem, t: ag, k, pn: pn ? 1 : 0, pm: pm ? 1 : 0, ...it ? { it, ct } : {}, ...af ? { af } : {}, ...card ? { card: 1 } : {} };
      persist2();
    };
    if (card) {
      let c;
      try {
        c = await chama("/checkout/preferences", { method: "POST", body: JSON.stringify({ items: [{ title: desc, quantity: 1, currency_id: "BRL", unit_price: v }], external_reference: ref, expires: true, expiration_date_to: new Date(ag + DUR).toISOString().replace("Z", "+00:00"), payment_methods: { excluded_payment_types: [{ id: "ticket" }, { id: "atm" }, { id: "bank_transfer" }], installments: 1 }, .../^https:/.test(site || "") ? { back_urls: { success: site + "/pago", pending: site + "/pago", failure: site + "/pago" } } : {} }) });
      } catch (e) {
        log.error("Cart\xE3o:", e.message);
        return { erro: "N\xE3o deu para abrir o pagamento com cart\xE3o agora. Tente de novo ou use o Pix." };
      }
      if (!/^https:\/\//.test(c?.init_point || "")) return { erro: "O Mercado Pago n\xE3o devolveu a p\xE1gina de pagamento. Tente de novo." };
      guarda(ref);
      return { ok: 1, v, url: String(c.init_point).slice(0, 600), ate: ag + DUR };
    }
    let d;
    try {
      d = await chama("/v1/payments", { method: "POST", headers: { "x-idempotency-key": ref }, body: JSON.stringify({ transaction_amount: v, description: desc, payment_method_id: "pix", external_reference: ref, date_of_expiration: new Date(ag + DUR).toISOString().replace("Z", "+00:00"), payer: { email: "doacao@flocorios.onrender.com" }, .../^https:/.test(site || "") ? { notification_url: site + "/pixaviso" } : {} }) });
    } catch (e) {
      log.error("Pix:", e.message);
      return { erro: "N\xE3o deu para gerar o Pix agora. Tente de novo daqui a pouco." };
    }
    const p = d?.point_of_interaction?.transaction_data, id = String(d?.id || "");
    if (!/^\d{1,24}$/.test(id) || typeof p?.qr_code !== "string") return { erro: "O Mercado Pago n\xE3o devolveu o Pix. Tente de novo." };
    guarda(id);
    return { ok: 1, id, v, cod: p.qr_code.slice(0, 1200), img: /^[A-Za-z0-9+/=]+$/.test(p.qr_code_base64 || "") ? p.qr_code_base64 : "", ate: ag + DUR };
  }
  const indo = /* @__PURE__ */ new Map();
  const confere2 = (chave) => {
    chave = String(chave);
    if (indo.has(chave)) return indo.get(chave);
    const p = (async () => {
      const q = Q(), x = q.pd[chave];
      if (!x) return q.ok.includes(chave) ? "approved" : null;
      let d;
      if (x.card) {
        const r = await chama("/v1/payments/search?sort=date_created&criteria=desc&external_reference=" + encodeURIComponent(x.ref));
        d = (r?.results || []).find((y) => y.external_reference === x.ref && y.status === "approved");
        if (!d) return "pending";
      } else {
        d = await chama("/v1/payments/" + chave);
        if (d.external_reference !== x.ref || String(d.id) !== chave) return null;
      }
      if (d.status === "approved") {
        if (!q.pd[chave]) return "approved";
        delete q.pd[chave];
        const id = String(d.id), v = cent(d.transaction_amount);
        if (q.ok.includes(id)) {
          persist2();
          return "approved";
        }
        q.ok = [.../* @__PURE__ */ new Set([id, chave, ...q.ok])].slice(0, 3e3);
        if (x.it) {
          if (v < x.v) {
            log.error("Venda com valor menor: " + id);
            persist2();
            return "approved";
          }
          q.tot += v;
          q.n++;
          q.l = [{ id, v: v / 100, tx: "", n: x.n, t: Date.now(), k: x.k, pn: x.pn || 0, pm: 0, it: x.it }, ...q.l].slice(0, 300);
          poeRk(q, x.k, x.n, v, x.pn);
          vendeu(id, x, v / 100);
          persist2();
          return "approved";
        }
        q.tot += v;
        q.n++;
        q.l = [{ id, v: v / 100, tx: x.tx, n: x.n, t: Date.now(), k: x.k, pn: x.pn || 0, pm: x.pm || 0 }, ...q.l].slice(0, 300);
        poeRk(q, x.k, x.n, v, x.pn);
        persist2();
        avisa(x, { v: v / 100 });
        return "approved";
      }
      if (["cancelled", "rejected", "refunded", "charged_back"].includes(d.status)) {
        delete q.pd[chave];
        persist2();
      }
      return d.status;
    })().catch((e) => {
      if (e.st === 404 && !Q().pd[chave]?.card) {
        delete Q().pd[chave];
        persist2();
      } else log.error("Pagamento:", e.message);
      return null;
    }).finally(() => indo.delete(chave));
    indo.set(chave, p);
    return p;
  };
  let vez = 0, rod = false;
  const ronda = async () => {
    if (rod || !ativo()) return;
    rod = true;
    try {
      vez++;
      const ag = Date.now();
      for (const [id, x] of Object.entries(Q().pd)) {
        const i = ag - x.t;
        if (i < 10 * 6e4 || vez % 12 === 0) await confere2(id);
        if (i > DUR + (x.card ? 72 : 24) * 36e5 && Q().pd[id]) {
          delete Q().pd[id];
          persist2();
        }
      }
    } finally {
      rod = false;
    }
  };
  const tm = setInterval(ronda, 5e3);
  tm.unref?.();
  return { pub, cria, confere: confere2, ronda, ativo, meta(v) {
    v = Math.floor(+v);
    if (!(v >= 1 && v <= 1e6)) return false;
    Q().meta = v;
    persist2();
    return true;
  }, tem: (id) => !!Q().pd[String(id)] };
}

// src/server.js
var import_http = __toESM(require("http"), 1);
var import_zlib = require("zlib");
var import_util = require("util");
var import_fs2 = __toESM(require("fs"), 1);
var import_path = __toESM(require("path"), 1);
var import_crypto5 = require("crypto");

// node_modules/ws/wrapper.mjs
var import_stream = __toESM(require_stream(), 1);
var import_extension = __toESM(require_extension(), 1);
var import_permessage_deflate = __toESM(require_permessage_deflate(), 1);
var import_receiver = __toESM(require_receiver(), 1);
var import_sender = __toESM(require_sender(), 1);
var import_subprotocol = __toESM(require_subprotocol(), 1);
var import_websocket = __toESM(require_websocket(), 1);
var import_websocket_server = __toESM(require_websocket_server(), 1);

// src/data.js
var HEROES = {
  avesso: {
    name: "Avesso",
    title: "O do outro lado",
    role: "Assassino",
    hp: 2960,
    speed: 4.05,
    reload: 1.58,
    w: 1,
    mec: ["Sangramento", "Todo golpe dele deixa o rival lento e sangrando: perde metade do golpe, depois metade da metade, at\xE9 acabar."],
    pro: "Some no espelho e volta com um corte forte, que faz sangrar.",
    con: "S\xF3 bate de perto.",
    superCost: 9e3,
    ideal: 1.9,
    desc: "Vive atr\xE1s dos espelhos quebrados, com uma m\xE1scara que nunca muda. Corta com uma faca de espelho e entra no vidro quando quer sumir.",
    atk: { name: "Faca de Espelho", kind: "melee", range: 2.6, arc: 1.9, dmg: 1105, wind: 0.09, kb: 0.8, art: "claw", txt: "Corta quem est\xE1 na frente, s\xF3 de perto. Todo corte deixa lento e faz sangrar." },
    sup: { name: "Mundo do Avesso", kind: "mundo", range: 0, r: 5.4, T: 5.5, dmg: 110, txt: "Puxa todos os rivais da \xE1rea para o mundo de espelho. Eles n\xE3o conseguem sair, ficam lentos, batem mais fraco e perdem vida sem parar. Voc\xEA entra e sai da \xE1rea quando quiser, mais forte e mais r\xE1pido. Quem ficou de fora n\xE3o v\xEA nada." },
    h2: { ac: 1, name: "Dimens\xE3o Espelhada", txt: "Acess\xF3rio: sem limite de usos, recarrega em 40 segundos. S\xF3 voc\xEA entra no espelho por 4 segundos e some para todo mundo. Ningu\xE9m acerta voc\xEA, e voc\xEA n\xE3o ataca nem pega nada l\xE1 dentro. Aperte de novo para voltar antes. O primeiro corte na volta sai mais forte." },
    pal: { body: "#3b3848", dark: "#2a2733", light: "#f6ecd2", accent: "#e0302c", eye: "#bff0ff" },
    alt: { body: "#b3292c", dark: "#5a1a20", light: "#dfeaf2", accent: "#2f2c3a", eye: "#ff6a5c" }
  },
  saci: {
    name: "Saci",
    title: "P\xE9-de-vento",
    role: "Assassino",
    hp: 2815,
    speed: 4.4,
    reload: 1.2,
    w: 1,
    mec: ["Travessura", "A cada 6 acertos, ganha uma carga de muni\xE7\xE3o de gra\xE7a."],
    pro: "O mais r\xE1pido do jogo e recarrega muni\xE7\xE3o acertando.",
    con: "Pouqu\xEDssima vida: dois golpes fortes e ele cai.",
    superCost: 6e3,
    ideal: 4,
    desc: "Pula numa perna s\xF3 e nunca fica parado. Espeta o inimigo com rajadas e some num redemoinho.",
    atk: { name: "Rajadas", kind: "seq", n: 3, gap: 0.085, speed: 13.5, range: 6.12, dmg: 607, r: 0.24, art: "gust", txt: "Tr\xEAs rajadas r\xE1pidas em linha." },
    sup: { name: "Redemoinho", kind: "whirl", T: 2.6, dmg: 300, r: 2.1, steal: 0, range: 0, txt: "Vira um redemoinho por pouco tempo: puxa os rivais de perto e atravessa \xE1gua." },
    pal: { body: "#5a3726", dark: "#2a7d63", light: "#dff5e6", accent: "#dc2a20", eye: "#2a1608" },
    alt: { body: "#5a3726", dark: "#3a2f8f", light: "#e0dcff", accent: "#4a5cf0", eye: "#2a1608" }
  },
  iara: {
    name: "Iara",
    title: "Voz do rio",
    role: "Controle",
    hp: 2665,
    speed: 3.75,
    reload: 1.45,
    w: 2,
    swim: true,
    mec: ["Filha do rio", "Dentro da \xE1gua ela anda mais r\xE1pido."],
    pro: "Anda por cima da \xE1gua e tira um rival da briga com um verso.",
    con: "Lenta em terra firme e fr\xE1gil quando chegam perto.",
    superCost: 6e3,
    ideal: 6,
    desc: "As bolhas dela quicam nas pedras. Quem ouve o canto dela esquece a luta e vai at\xE9 ela.",
    atk: { name: "Bolha d'\xE1gua", kind: "shot", speed: 11, range: 7.74, dmg: 1380, r: 0.4, bounce: 3, art: "bubble", txt: "Bolha que quica at\xE9 tr\xEAs vezes nas paredes." },
    sup: { name: "Verso da Iara", kind: "verso", range: 8.5, speed: 9.5, r: 0.8, T: 2.3, dmg: 700, heal: 420, txt: "Canta um verso para onde voc\xEA mirar. O primeiro rival que ouvir larga tudo e anda at\xE9 ela, sem atacar. Se o verso passar por um aliado, ele recupera um pouco de vida." },
    pal: { body: "#b8764c", dark: "#1b1a26", light: "#7fe3d0", accent: "#f2b632", eye: "#1f6b4a", tail: "#1f9a86" },
    alt: { body: "#b8764c", dark: "#2a1230", light: "#ffb3d9", accent: "#dfe9ff", eye: "#5a2f8f", tail: "#b0468f" }
  },
  mula: {
    name: "Mula",
    title: "Fogo no lugar da cabe\xE7a",
    role: "Tanque",
    hp: 4150,
    speed: 3.6,
    reload: 1.7,
    w: 3,
    gallop: 0.42,
    mec: ["Embalo", "Correndo em linha reta, ganha velocidade."],
    pro: "Pega embalo correndo reto e derrete quem est\xE1 perto.",
    con: "Arranca devagar, alcance curto e recarga lenta.",
    superCost: 8600,
    ideal: 2.2,
    desc: "No lugar da cabe\xE7a, s\xF3 fogo. Quando dispara, leva quem estiver na frente.",
    atk: { name: "Cuspe de fogo", kind: "spread", n: 5, arc: 0.52, speed: 12.5, range: 5.04, dmg: 350, r: 0.2, art: "spark", txt: "Cinco bolas de fogo saem do pesco\xE7o, fort\xEDssimas de perto." },
    sup: { name: "Disparada", kind: "dispara", range: 7.5, speed: 12.5, dmg: 480, fall: 520, up: 0.7, stun: 0.1, tr: 80, txt: "Dispara em linha reta soltando fogo e arrasta quem estiver na frente. No fim d\xE1 um coice, e quem foi arrastado voa e cai tonto." },
    pal: { body: "#5c3524", dark: "#2c1812", light: "#d9a56b", accent: "#ff6a14", eye: "#ffd84a" },
    alt: { body: "#e9e3d4", dark: "#6d6458", light: "#ffffff", accent: "#34c6ff", eye: "#d4f7ff" }
  },
  curupira: {
    name: "Curupira",
    title: "P\xE9 virado",
    role: "Atirador",
    hp: 2295,
    speed: 3.95,
    reload: 1.8,
    w: 1,
    mec: ["Tocaia", "Depois de um instante parado no capim, a pr\xF3xima lan\xE7a d\xF3i 40% mais."],
    pro: "Quanto mais longe, mais forte. O maior alcance da mata.",
    con: "De perto o dano cai pela metade.",
    superCost: 5800,
    ideal: 6.5,
    desc: "Quanto mais longe a lan\xE7a voa, mais d\xF3i. Quem segue o rastro dele vai para o lado errado.",
    atk: { name: "Lan\xE7a de bambu", kind: "shot", speed: 18, range: 9.72, dmg: 1048, far: 2.3, r: 0.2, art: "spear", txt: "Tiro longo que fica mais forte com a dist\xE2ncia." },
    sup: { name: "Rastro trocado", kind: "rastro", range: 0, T: 4.5, haste: 4.5, zone: { kind: "pisada", r: 0.95, t: 4.5, dmg: 210, conf: 0.9, slow: 0.2 }, txt: "Corre deixando pegadas ao contr\xE1rio atr\xE1s dele. Quem pisa na trilha fica confuso e anda para o lado errado." },
    pal: { body: "#a9673f", dark: "#2f6a2c", light: "#8fc24a", accent: "#f0401a", eye: "#2f8f2f" },
    alt: { body: "#a9673f", dark: "#1b4a66", light: "#a6dcf0", accent: "#f5d23b", eye: "#2f6f8f" }
  },
  boitata: {
    name: "Boitat\xE1",
    title: "Cobra de fogo",
    role: "Dano",
    hp: 3700,
    speed: 3.8,
    reload: 1.5,
    w: 2,
    mec: ["Brasa viva", "Acertar quem j\xE1 est\xE1 queimando d\xF3i 25% mais."],
    pro: "Queima v\xE1rios de uma vez, atravessando todo mundo.",
    con: "De perto o bafo \xE9 fraco: ele depende da queimadura.",
    superCost: 7700,
    ideal: 4.6,
    desc: "O bafo atravessa todo mundo e deixa queimando. Guarda a mata contra quem p\xF5e fogo nela.",
    atk: { name: "Bafo quente", kind: "spread", n: 6, arc: 0.46, speed: 11, range: 4.8, dmg: 215, r: 0.34, pierce: true, burn: 300, art: "flame", txt: "Leque de chamas que atravessa e queima." },
    sup: { name: "Serpente de fogo", kind: "cobra", range: 7.5, speed: 8.5, r: 0.62, dmg: 850, burn: 340, tr: 190, txt: "Solta uma cobra de fogo que corre pelo ch\xE3o para onde voc\xEA mirar. Ela atravessa os rivais, quica nas pedras e deixa o caminho queimando." },
    pal: { body: "#f06a16", dark: "#a82a10", light: "#ffd23a", accent: "#ff9a1f", eye: "#fffbe0" },
    alt: { body: "#2f7fe0", dark: "#173a86", light: "#9fe8ff", accent: "#5fd0ff", eye: "#f4ffff" }
  },
  mapinguari: {
    name: "Mapinguari",
    title: "Gigante de um olho",
    role: "Tanque",
    hp: 5925,
    speed: 2.95,
    reload: 2,
    w: 3,
    mec: ["Couro grosso", "Quanto menos vida tem, menos dano leva."],
    pro: "A maior vida e a patada mais forte. Quase n\xE3o \xE9 empurrado.",
    con: "Muito lento, ataque demorado e alvo grande.",
    superCost: 8200,
    ideal: 1.4,
    desc: "Enorme, peludo e com uma boca na barriga. Quem chega perto demais vai parar dentro dela.",
    atk: { name: "Patada", kind: "melee", range: 3.1, arc: 2, dmg: 1520, wind: 0.36, art: "claw", txt: "Golpe largo e pesado. Ele arma a patada antes de bater." },
    sup: { name: "Boca da barriga", kind: "engole", range: 3.5, arc: 1.5, T: 1.5, dmg: 330, fall: 1150, far: 6, r: 2, stun: 1, txt: "A boca da barriga engole um rival, mastiga e cospe longe, para onde voc\xEA mirar. Enquanto mastiga, ele anda devagar. Quem estiver na queda tamb\xE9m se machuca. Se errar, metade do especial volta." },
    pal: { body: "#8c3f2b", dark: "#4c1f1a", light: "#e8b98a", accent: "#f7e27a", eye: "#f7fbe0" },
    alt: { body: "#5d6f86", dark: "#2b3647", light: "#c9d8e6", accent: "#ff8a5c", eye: "#fff" }
  },
  // Adaptador: se acostuma com o golpe que leva e se refaz na lama
  adapta: {
    name: "Adaptador",
    title: "Gigante de barro",
    role: "Tanque",
    hp: 5480,
    speed: 3.2,
    reload: 1.95,
    w: 3,
    mec: ["Roda da Adapta\xE7\xE3o", "A roda na cabe\xE7a gira sozinha. A cada 20 golpes levados, ele se adapta a tudo que o feriu: 20%, 40%, 60% e, no quarto n\xEDvel, 75% a menos de dano, que fica mesmo depois de cair. A zona s\xF3 chega ao segundo n\xEDvel. Refazer (tecla Tab): sacrifica a adapta\xE7\xE3o mais fraca e cura 30% da vida."],
    pro: "Quanto mais a luta dura, mais dif\xEDcil \xE9 feri-lo.",
    con: "Lento. Come\xE7a sem defesa nenhuma e, ao cair, s\xF3 guarda as adapta\xE7\xF5es do quarto n\xEDvel.",
    superCost: 1e4,
    ideal: 1.5,
    desc: "Uma urna de barro que acordou no fundo do rio. Quanto mais batem nele do mesmo jeito, menos ele sente.",
    atk: { name: "Soco de Barro", kind: "melee", range: 2.75, arc: 1.6, dmg: 1300, wind: 0.26, kb: 1.6, art: "claw", txt: "Um soco pesado, de perto, que empurra o rival." },
    sup: { name: "Adapta\xE7\xE3o Total", kind: "total", range: 0, r: 2.4, T: 4, txt: "Por 4 segundos ele se adapta a tudo de uma vez: leva 75% menos dano e nenhum efeito negativo pega nele." },
    h3: { name: "Estouro", txt: "Gasta todas as adapta\xE7\xF5es numa carga e estoura: cada rival leva de volta 100% do dano que causou nele desde o \xFAltimo estouro." },
    pal: { body: "#b8623a", dark: "#4a2018", light: "#f3e2c0", accent: "#8f2a1c", eye: "#ffb52e" },
    alt: { body: "#5a6f8f", dark: "#1c2638", light: "#e6f0f5", accent: "#2f8fa8", eye: "#7ff0ff" }
  },
  caipora: {
    name: "Caipora",
    title: "A Comadre Florzinha",
    role: "Controle",
    hp: 2890,
    speed: 4,
    reload: 1.05,
    w: 1,
    mec: ["Surra de cip\xF3", "Cada lapada renova o veneno e empilha at\xE9 3 vezes. Quem est\xE1 envenenado anda mais devagar."],
    pro: "Envenena de longe e prende quem tenta fugir.",
    con: "O dano vem aos poucos: rival que bate forte e r\xE1pido ganha a troca.",
    superCost: 6900,
    ideal: 3.6,
    desc: "Dona da mata e amiga dos bichos. Quem ca\xE7a sem pedir licen\xE7a apanha de cip\xF3 e nem v\xEA de onde veio.",
    atk: { name: "Lapada de cip\xF3", kind: "melee", vine: true, range: 4.7, arc: 0.6, dmg: 470, ven: 620, stack: 3, wind: 0.15, kb: 0.6, art: "cipo", txt: "Um tapa comprido de cip\xF3 que envenena. Quanto mais lapadas seguidas, mais forte o veneno." },
    sup: { name: "Casulo", kind: "prende", range: 7.6, w: 0.9, r: 2.7, dmg: 350, hp: 100, gasta: 15, kz: 20, tot: 2600, txt: "Fecha um rival num casulo de cip\xF3. O casulo \xE9 fr\xE1gil: qualquer golpe estoura, ou ele se gasta sozinho em uns 7 segundos. Ao estourar, envenena quem estava dentro e os rivais em volta por 20 segundos." },
    pal: { body: "#a35d3a", dark: "#5f7a1f", light: "#f3c98b", accent: "#b7d433", eye: "#2a1420" },
    alt: { body: "#a35d3a", dark: "#0f5f7a", light: "#dff3ff", accent: "#4ad0e0", eye: "#102a28" }
  },
  boto: {
    name: "Boto",
    title: "Gal\xE3 do rio",
    role: "Controle",
    hp: 2890,
    speed: 3.9,
    reload: 1.5,
    w: 2,
    swim: true,
    mec: ["Tanque de \xE1gua", "Segure para jogar \xE1gua sem parar. A \xE1gua acaba em 2,5 segundos e enche de novo em 5. Em cima da \xE1gua, enche em pouco mais de 1 segundo."],
    pro: "Controla a \xE1rea: deixa lento, arrasta e puxa todo mundo para o meio.",
    con: "Dano baixo. Sozinho, n\xE3o derruba ningu\xE9m r\xE1pido.",
    superCost: 7600,
    ideal: 4,
    desc: "O gal\xE3 do rio. Some na \xE1gua, aparece onde ningu\xE9m espera e leva os rivais com a correnteza.",
    atk: { name: "Rajada de \xE1gua", kind: "agua", range: 5, arc: 0.5, dmg: 200, txt: "Segure para jogar um jato de \xE1gua cont\xEDnuo. Cada gota empurra um pouco e deixa o rival mais lento. Tem uma barra de \xE1gua: solte para ela encher de novo." },
    sup: { name: "Mergulho do Boto", kind: "mergulho", range: 6, T: 10, dmg: 80, r: 3.2, wT: 3, wd: 150, txt: "Mergulha e dispara por baixo da terra na dire\xE7\xE3o da mira. Quem ele tocar \xE9 arrastado junto e leva dano. Fica at\xE9 10 segundos embaixo da terra: ningu\xE9m acerta ele, e ele passa por parede e \xE1gua. No fim, ou se apertar de novo, sobe numa onda que solta os pegos e puxa todo mundo para o meio de um redemoinho." },
    pal: { body: "#f58fb2", dark: "#c22a5e", light: "#ffdfe9", accent: "#fff8ea", eye: "#5a2440" },
    alt: { body: "#c98a5f", dark: "#e0b23a", light: "#f79abb", accent: "#2c3658", eye: "#3a2418" }
  },
  lobis: {
    name: "Lobisomem",
    title: "O s\xE9timo filho",
    role: "Lutador",
    hp: 4740,
    speed: 4.3,
    reload: 0.95,
    w: 2,
    mec: ["Maldi\xE7\xE3o da lua", "Na lua cheia vira fera de vez, at\xE9 o fim da partida, mesmo se cair: triplo de for\xE7a, mas tamb\xE9m acerta os amigos."],
    pro: "Na lua cheia \xE9 o mais forte do jogo.",
    con: "Transformado, sofre muito com tiro. E a lua pode demorar.",
    superCost: 5400,
    ideal: 1.7,
    desc: "De dia \xE9 s\xF3 um homem cansado. Quando a lua enche, nem os amigos ficam por perto.",
    atk: { name: "Unhada", kind: "melee", range: 2.7, arc: 1.7, dmg: 900, wind: 0.12, art: "claw", txt: "Golpe curto e r\xE1pido com as m\xE3os." },
    sup: { name: "S\xF3 o Canino", kind: "form", to: "lobo", T: 14, range: 0, r: 2.8, dmg: 600, heal: 0.4, txt: "Vira lobo por 14 segundos: mais r\xE1pido e mais forte, mas tiro de rival d\xF3i o dobro. Na lua cheia a ult vira Raiva Sangrenta." },
    forms: [["Lua cheia", "O dano triplica e tiro d\xF3i 1,5 vez em vez de 2. Cuidado: ele fere os aliados, e derrubar um amigo cura 40% da vida dele, mas d\xE1 ponto para o outro time."], ["Raiva Sangrenta", "Cura para cada aliado ca\xEDdo. Para cada aliado de p\xE9, fica mais resistente e bate um pouco mais fraco, por 9 segundos."]],
    pal: { body: "#6b5140", dark: "#2c211d", light: "#e8cfa8", accent: "#b8452c", eye: "#ffc62e" },
    alt: { body: "#8f96a8", dark: "#343a4c", light: "#eef2ff", accent: "#3f6fd8", eye: "#7ff0ff" }
  },
  lobo: {
    name: "Lobo",
    title: "Meia transforma\xE7\xE3o",
    role: "Forma",
    form: "lobis",
    hp: 6600,
    speed: 5.4,
    tough: 0.85,
    reload: 0.95,
    w: 2,
    proj: 2,
    mec: ["", ""],
    pro: "",
    con: "",
    superCost: 5500,
    ideal: 1.6,
    desc: "",
    atk: { name: "Garras", kind: "melee", range: 2.6, arc: 1.7, dmg: 1400, wind: 0.1, art: "claw", txt: "" },
    sup: { name: "Uivo", kind: "uivo", range: 0, r: 4.6, stun: 0.5, txt: "" },
    pal: { body: "#6b5140", dark: "#2c211d", light: "#e8cfa8", accent: "#b8452c", eye: "#ffc62e" },
    alt: { body: "#8f96a8", dark: "#343a4c", light: "#eef2ff", accent: "#3f6fd8", eye: "#7ff0ff" }
  },
  lobocheia: {
    name: "Lobisomem da Lua Cheia",
    title: "A fera",
    role: "Forma",
    form: "lobis",
    perm: true,
    hp: 6600,
    speed: 5.4,
    tough: 0.95,
    reload: 1.08,
    w: 2,
    proj: 1.5,
    fera: true,
    mec: ["", ""],
    pro: "",
    con: "",
    superCost: 9e3,
    ideal: 1.6,
    desc: "",
    atk: { name: "Garras da lua cheia", kind: "melee", range: 3.1, arc: 1.8, dmg: 2800, wind: 0.12, art: "claw", txt: "" },
    sup: { name: "Raiva Sangrenta", kind: "raiva", range: 0, r: 4, T: 9, heal: 0.35, txt: "" },
    pal: { body: "#3d2f33", dark: "#17100f", light: "#e8cfa8", accent: "#b8452c", eye: "#ff2a2a" },
    alt: { body: "#8f96a8", dark: "#343a4c", light: "#eef2ff", accent: "#3f6fd8", eye: "#7ff0ff" }
  },
  eclipse: {
    name: "Eclipse",
    title: "O guerreiro do sol apagado",
    role: "Dano",
    hp: 3185,
    speed: 4.1,
    reload: 1.65,
    w: 2,
    swim: true,
    mec: ["Ca\xE7ada do c\xE9u", "Derrubar algu\xE9m transformado aumenta o tempo da forma. Quem usa tr\xEAs formas diferentes na partida libera o Le\xE3o do Eclipse."],
    pro: "Seis corpos em um: escolhe a forma certa para cada briga.",
    con: "Nenhuma.",
    superCost: 10300,
    ideal: 4.5,
    desc: "Ningu\xE9m sabe de onde veio. Um rapaz de armadura preta e ouro: quando ele aparece, o sol apaga e as formas do eclipse descem no corpo dele.",
    forms: [["Drag\xE3o Celeste", "Para cima. Voa por cima das paredes, cospe fogo e mergulha do c\xE9u."], ["Tatu de Pedra-Lua", "Para a direita. Aguenta muito, cura os aliados por perto e gira como meteoro."], ["On\xE7a Celeste", "Para a esquerda. Garras r\xE1pidas e uma ult sorteada a cada vez."], ["Guariba Rei", "Para baixo. Macaco de borduna com quatro truques \xE0 escolha: ficar gigante, se multiplicar, dar uma pancada do alto ou sumir."], ["Eclipse Pleno", "Depois de tr\xEAs bichos: cinco luas por ataque e as ults da on\xE7a, mais fortes."], ["Divindade do C\xE9u", "Quando a lua enche numa partida com a Eclipse, o sol some e aparece um bot\xE3o novo: virar um deus gigante, uma vez. Com Lobisomem na partida \xE9 o Eclipse Total; sem ele, o Eclipse Solar, um pouco mais fraco."]],
    atk: { name: "Luas do eclipse", kind: "spread", n: 3, arc: 0.5, speed: 13, range: 6.66, dmg: 419, r: 0.42, pierce: true, boomer: true, burn: 180, ven: 220, art: "lua", txt: "Tr\xEAs luas que se espalham e voltam para ela. Cada uma bate, queima e envenena, na ida e na volta." },
    sup: { name: "C\xE9u em f\xFAria", kind: "form", T: 15, range: 5, r: 3.2, dmg: 450, heal: 0.35, txt: "Explode em luas que v\xE3o e voltam, e ela vira um bicho do c\xE9u. Mire para escolher qual; s\xF3 tocar pega um que ainda n\xE3o usou. Transformada, o especial vira outro." },
    pal: { body: "#3a3448", dark: "#0e0b14", light: "#efc6a2", accent: "#ffc62e", eye: "#ffd23a" },
    alt: { body: "#f1ecff", dark: "#8a7fc0", light: "#1b1436", accent: "#ff5d8f", eye: "#5ff0ff" }
  },
  onca: {
    name: "Cavaleiro do Eclipse",
    title: "A espada do sol apagado",
    role: "Forma",
    form: "eclipse",
    hp: 4400,
    speed: 4.6,
    reload: 0.95,
    w: 2,
    swim: true,
    mec: ["", ""],
    pro: "",
    con: "",
    superCost: 5e3,
    ideal: 1.6,
    desc: "",
    atk: { name: "Garras da lua", kind: "melee", range: 2.5, arc: 1.7, dmg: 900, wind: 0.12, art: "claw", txt: "" },
    sup: { name: "Ult da on\xE7a", kind: "caos", range: 7, r: 3, dmg: 900, txt: "" },
    pal: { body: "#1e1a26", dark: "#0e0b14", light: "#f6edff", accent: "#ffc62e", eye: "#ffd23a" },
    alt: { body: "#f1ecff", dark: "#8a7fc0", light: "#1b1436", accent: "#ff5d8f", eye: "#5ff0ff" }
  },
  dragao: {
    name: "Drag\xE3o do Eclipse",
    title: "O que puxa a noite",
    role: "Forma",
    form: "eclipse",
    hp: 4400,
    speed: 4.7,
    reload: 1.15,
    w: 2,
    swim: true,
    fly: true,
    mec: ["", ""],
    pro: "",
    con: "",
    superCost: 5300,
    ideal: 5,
    desc: "",
    atk: { name: "Cuspe de estrela", kind: "seq", n: 3, gap: 0.09, speed: 15, range: 6.84, dmg: 330, r: 0.38, burn: 200, art: "flame", txt: "" },
    sup: { name: "Mergulho do c\xE9u", kind: "leap", range: 7.5, T: 0.62, r: 2.9, dmg: 1250, stun: 0.8, moons: 8, txt: "" },
    pal: { body: "#1a171f", dark: "#0b090e", light: "#3a3340", accent: "#ffc62e", eye: "#ffd23a" },
    alt: { body: "#f1ecff", dark: "#8a7fc0", light: "#1b1436", accent: "#ff5d8f", eye: "#5ff0ff" }
  },
  tatu: {
    name: "Gigante de Pedra",
    title: "O que carrega o eclipse",
    role: "Forma",
    form: "eclipse",
    hp: 4400,
    speed: 3.5,
    reload: 1.35,
    w: 3,
    swim: true,
    tough: 0.6,
    aura: 0.022,
    mec: ["", ""],
    pro: "",
    con: "",
    superCost: 5300,
    ideal: 1.8,
    desc: "",
    atk: { name: "Rabada de pedra", kind: "melee", range: 2.8, arc: 2.4, dmg: 1e3, wind: 0.2, art: "claw", txt: "" },
    sup: { name: "Meteoro", kind: "whirl", T: 2.8, dmg: 430, r: 2.2, steal: 0, range: 0, txt: "" },
    pal: { body: "#2a2630", dark: "#16131a", light: "#f6edff", accent: "#ffc62e", eye: "#ffd23a" },
    alt: { body: "#f1ecff", dark: "#8a7fc0", light: "#1b1436", accent: "#ff5d8f", eye: "#5ff0ff" }
  },
  macaco: {
    name: "Macaco Guerreiro",
    title: "O que ri do sol",
    role: "Forma",
    form: "eclipse",
    hp: 4400,
    speed: 4.6,
    reload: 1,
    w: 2,
    swim: true,
    mec: ["", ""],
    pro: "",
    con: "",
    superCost: 9e3,
    ideal: 1.9,
    desc: "",
    atk: { name: "Borduna", kind: "melee", range: 2.9, arc: 1.5, dmg: 930, wind: 0.13, art: "claw", txt: "" },
    sup: { name: "Truques", kind: "truque", range: 5, r: 3, dmg: 1200, txt: "" },
    pal: { body: "#1c1a1f", dark: "#0c0a0e", light: "#8a6a50", accent: "#ffc62e", eye: "#ff9a1f" },
    alt: { body: "#f1ecff", dark: "#8a7fc0", light: "#1b1436", accent: "#ff5d8f", eye: "#5ff0ff" }
  },
  deus: {
    name: "Divindade do C\xE9u",
    title: "O sol e a lua",
    role: "Forma",
    form: "eclipse",
    hp: 4400,
    speed: 4.6,
    reload: 0.95,
    w: 3,
    swim: true,
    tough: 0.42,
    size: 1.75,
    deus: true,
    mec: ["", ""],
    pro: "",
    con: "",
    superCost: 6e3,
    ideal: 4,
    desc: "",
    atk: { name: "Sete luas", kind: "spread", n: 7, arc: 0.75, speed: 14, range: 7.65, dmg: 330, r: 0.5, pierce: true, boomer: true, burn: 220, ven: 260, art: "lua", txt: "" },
    sup: { name: "Ult do c\xE9u", kind: "caos", range: 7, r: 3, dmg: 2e3, txt: "" },
    pal: { body: "#140b33", dark: "#05030f", light: "#fff3c8", accent: "#ffd23a", eye: "#ff5a1f" },
    alt: { body: "#fffaf0", dark: "#b9a6ff", light: "#1b1436", accent: "#ff5d8f", eye: "#5ff0ff" }
  },
  total: {
    name: "Le\xE3o do Eclipse",
    title: "A juba de fogo",
    role: "Forma",
    form: "eclipse",
    hp: 4400,
    speed: 4.5,
    reload: 1.05,
    w: 2,
    swim: true,
    mec: ["", ""],
    pro: "",
    con: "",
    superCost: 5300,
    ideal: 4,
    desc: "",
    atk: { name: "Cinco luas", kind: "spread", n: 5, arc: 0.85, speed: 14, range: 7.2, dmg: 300, r: 0.45, pierce: true, boomer: true, burn: 200, ven: 240, art: "lua", txt: "" },
    sup: { name: "Ult do c\xE9u", kind: "caos", range: 7, r: 3, dmg: 1150, txt: "" },
    pal: { body: "#17141c", dark: "#0b0910", light: "#fff3c8", accent: "#ffc62e", eye: "#ffd23a" },
    alt: { body: "#fffaf0", dark: "#b9a6ff", light: "#1b1436", accent: "#ff5d8f", eye: "#5ff0ff" }
  }
};
var PAT = { sangue: ["Sangue Quente", "Com menos da metade da vida, seu dano sobe 10%."], reza: ["Reza Forte", "Quando a vida fica baixa, cura 10% aos poucos, em 3 segundos. Volta a valer depois de 40 segundos."], ligeiro: ["P\xE9 Ligeiro", "Levou dano? Corre 8% mais por um instante."], cheia: ["M\xE3o Cheia", "Recarrega 7% mais r\xE1pido."], mel: ["Mel de Jata\xED", "Toda cura que voc\xEA recebe rende 10% mais, e a vida volta um pouco mais cedo."], casca: ["Casca Dura", "Com a vida quase cheia, leva 7% menos dano."], olho: ["Olho de Coruja", "Quem voc\xEA acerta fica \xE0 vista por 3 segundos, mesmo no capim."], brava: ["Semente Brava", "Seu especial enche 7% mais r\xE1pido."], epico: ["Engrenagem \xC9pica", "Uma para cada personagem, com dois b\xF4nus de uma vez."] };
var EPI = { saci: ["Gorro de Redemoinho", { s: 1.06, r: 1.06 }], curupira: ["Pegada Torta", { s: 1.08, d: 1.04 }], iara: ["Concha Cantora", { u: 1.1, v: 1.04 }], boto: ["Chap\xE9u Branco", { u: 1.1, s: 1.03 }], caipora: ["Fumo de Rolo", { v: 1.08, r: 1.04 }], boitata: ["Olho de Fogo", { d: 1.07, u: 1.05 }], mula: ["Ferradura de Brasa", { s: 1.06, d: 1.05 }], lobis: ["Uivo Velho", { v: 1.06, d: 1.05 }], mapinguari: ["Coura\xE7a de Casco", { v: 1.1 }], avesso: ["Caco de Espelho", { r: 1.08, u: 1.04 }], adapta: ["Barro Vivo", { v: 1.05, r: 1.05 }], eclipse: ["Lasca de Lua", { d: 1.06, u: 1.06 }] };
var epiK = (f, k) => f && (f.pat === "epico" || f.arm === "epico") && EPI[f.h?.form ? f.key : f.key]?.[1]?.[k] || 1;
var EXC = [800, 1200, 1800];
var TQU = 3;
var TQC = 15;
var SOT = 4;
var S3C = 40;
var S3U = 3;
var TQD = { adapta: [3, 0], avesso: [3, 0], saci: [8, 0], iara: [5, 1], mula: [3.2, 0], curupira: [14, 0], boitata: [6, 0], mapinguari: [3, 0], caipora: [5, 0], boto: [5, 1], lobis: [5, 0], eclipse: [7, 0] };
var VEM = { adapta: ["Barro Cozido", "Com uma adapta\xE7\xE3o no n\xEDvel 3, o soco d\xF3i 15% mais.", "Estouro", "Gasta as adapta\xE7\xF5es e devolve o dano. Este j\xE1 vem com ele.", "Olaria", "A Adapta\xE7\xE3o Total dura mais e enche o Estouro."], avesso: ["Passo de Vidro", "Ao sair do espelho, corre mais por 3 segundos.", "Dimens\xE3o Espelhada", "Entra no espelho e some para todo mundo. Este j\xE1 vem com ele.", "Mundo Maior", "O Mundo do Avesso dura mais."], saci: ["P\xE9 de Vento", "Ao come\xE7ar o Redemoinho, solta uma rajada que machuca e empurra quem est\xE1 perto.", "Gorro Trocado", "Troca de lugar com o rival mais perto.", "Ventania", "O redemoinho puxa de mais longe."], iara: ["\xC1gua Boa", "Dentro da \xE1gua, ela recupera vida sozinha.", "Po\xE7a Funda", "Cria uma po\xE7a que segura os rivais e cura os amigos.", "Mar\xE9 Cheia", "O verso fica enorme e atravessa todo mundo."], mula: ["Ferradura", "A disparada quebra pedras e mato.", "Coice", "Chuta longe quem est\xE1 em volta.", "Fogo Alto", "O rastro de fogo fica maior e d\xF3i mais."], curupira: ["Dono da Mata", "Escondido no capim, recarrega bem mais r\xE1pido.", "Assobio", "Mostra onde est\xE3o todos os rivais por 5 segundos.", "Mata Fechada", "Um c\xEDrculo de pegadas aparece em volta dele."], boitata: ["Couro de Brasa", "Quem bate de perto se queima.", "Olho de Fogo", "Deixa os rivais de perto sem enxergar por um instante.", "Serpente Grande", "A cobra de fogo fica bem maior."], mapinguari: ["P\xE9 no Ch\xE3o", "Golpe nenhum empurra ele.", "Fedor", "Solta uma nuvem que machuca e deixa lento quem chega perto.", "Fome de Le\xE3o", "Cura 25% da vida quando engole algu\xE9m."], caipora: ["Porco Bravo", "Corre mais quando est\xE1 com pouca vida.", "Fumo de Corda", "Cura 20% da vida dela e dos amigos por perto.", "Dona da Ca\xE7a", "O casulo prende dois rivais."], boto: ["\xC1gua Fresca", "A \xE1gua enche 30% mais r\xE1pido.", "Salto do Rio", "Pula at\xE9 onde voc\xEA mirar. Ao cair, molha quem estiver perto (dano e tontura r\xE1pida) e enche toda a barra de \xE1gua.", "Redemoinho Grande", "O redemoinho do fim do mergulho fica maior e dura mais."], lobis: ["Faro", "Enxerga de longe quem est\xE1 com pouca vida.", "Rosnado", "Deixa os rivais de perto bem mais lentos.", "Sangue de Lobo", "Fica lobo por mais tempo e cura 20% ao virar."], eclipse: ["Meia Luz", "Trocar de forma cura um pouco.", "Sombra", "Fica invis\xEDvel por 3 segundos.", "Noite Sem Fim", "A forma dura mais e solta luas em volta."] };
var PATC = 250;
var FORMAS = ["dragao", "tatu", "onca", "macaco"];
var FANG = [-Math.PI / 2, 0, Math.PI, Math.PI / 2];
var cheio = (m) => {
  let n2 = 0;
  for (let i = 0; i < 4; i++) n2 += m >> i & 1;
  return n2 >= 3;
};
var TRUQ = [["Gigante", "gig"], ["Multiplicar", "multi"], ["Pancada", "panc"], ["Sumir", "sumir"]];
var lado = (ang) => {
  let b = 0, q = -9;
  FANG.forEach((a, i) => {
    const c = Math.cos(a - ang);
    if (c > q) {
      q = c;
      b = i;
    }
  });
  return b;
};
var EVP = { cuca: ["Caldeir\xE3o Fervendo", "O time da Cuca enche metade do especial e recupera 15% da vida."], adapta: ["Barro fresco", "O Adaptador recupera 25% da vida e a roda gira na hora."], avesso: ["Espelho quebrado", "O especial do Avesso enche na hora, e ele corre mais por 5 segundos."], saci: ["P\xE9 de moleque", "Os rivais ficam sem muni\xE7\xE3o, o Saci corre mais e a ult dele enche."], iara: ["Canto das \xE1guas", "Os aliados da Iara recuperam 30% da vida, e o time dela ganha um pouco de ult."], mula: ["Noite de quinta", "A Mula dispara, protegida pelo fogo, com meia ult a mais."], curupira: ["Mata enganada", "Os rivais do Curupira ficam confusos por 3 segundos, e ele corre mais."], boitata: ["Fogo-f\xE1tuo", "O ch\xE3o pega fogo embaixo dos rivais do Boitat\xE1. Saia de cima!"], mapinguari: ["Fome antiga", "O Mapinguari fica bem mais duro e mais r\xE1pido por 9 segundos."], caipora: ["Assobio da mata", "A mata se fecha: os rivais da Caipora ficam lentos por 5 segundos e perdem um pouco de vida."], boto: ["Noite de baile", "O time do Boto corre mais, e os aliados recuperam 20% da vida."], lobis: ["Sexta-feira", "O Lobisomem fareja sangue: ult cheia, mais r\xE1pido por 7 segundos e mais duro por 4."], eclipse: ["C\xE9u aberto", "Uma chuva de luas sai da Eclipse para todo lado, e ela ganha meia ult."] };
var LUA = { eclipse: { d: 1.15, s: 1.05 }, mula: { d: 1.15, s: 1.06 }, boto: { s: 1.12, c: 1.25 }, iara: { c: 1.3, s: 1.05 }, boitata: { d: 1.08, c: 1.15 }, saci: { s: 1.06, c: 1.15 }, curupira: { d: 1.1, s: 1.04 }, mapinguari: { d: 1.1, c: 1.2 }, caipora: { s: 1.08, c: 1.2 }, avesso: { d: 1.12 }, adapta: { c: 1.3 }, cuca: { d: 1.1, c: 1.2 } };
var formPick = (f, ang, d) => {
  const m = f.ml || 0;
  if (f.h.sup.to) return f.h.sup.to;
  if (cheio(m)) return "total";
  if (!(d >= 0.3)) {
    for (const k of ["onca", "dragao", "macaco", "tatu"]) if (!(m >> FORMAS.indexOf(k) & 1)) return k;
  }
  return FORMAS[lado(ang)];
};
var CAOS = [["Pux\xE3o da noite", "pull"], ["Bote celeste", "dash"], ["Sopro de eclipse", "jet"], ["Chuva de luas", "rain"], ["Rugido do c\xE9u", "roar"]];
var ORDER = ["saci", "iara", "mula", "curupira", "boitata", "mapinguari", "caipora", "boto", "lobis", "avesso", "adapta"];
var TROF = { avesso: 1e3, adapta: 1500 };
var UNLOCK = { saci: 0, iara: 0, mula: 0, curupira: 16, boitata: 40, mapinguari: 75, caipora: 120, boto: 180, lobis: 240, avesso: 1e9, adapta: 1e9, eclipse: 0 };
var SECRET = "eclipse";
var MODES = {
  vagalumes: { name: "Vagalumes", semTempo: 1, team: true, time: 180, goal: 50, size: "3 contra 3", desc: "Junte vagalumes e leve at\xE9 a lanterna do seu time. Caiu, derrubou tudo.", win: "Primeiro time com 50 na lanterna" },
  fogueira: { name: "Fogueira Errante", team: true, time: 180, goal: 180, size: "3 contra 3", desc: "Fique no c\xEDrculo da fogueira para pontuar. Ela muda de lugar.", win: "Primeiro time com 180 pontos" },
  pelada: { name: "Futebol", team: true, time: 180, goal: 5, size: "3 contra 3", desc: "Encoste na bola e ela gruda no seu p\xE9. Atacar chuta, e o especial vira uma bomba.", win: "Primeiro time com 5 gols" },
  rabo: { name: "Arranca-Rabo", team: true, time: 180, goal: 20, size: "3 contra 3", desc: "S\xF3 porrada. Cada rival derrubado vale um ponto.", win: "Primeiro time com 20 derrubadas" },
  duelo: { name: "Duelo", semTempo: 1, team: true, per: 1, time: 180, goal: 4, size: "1 contra 1", desc: "Voc\xEA e um rival, sem ajuda de ningu\xE9m.", win: "Quem derrubar 4 vezes primeiro" },
  chefe: { name: "Chef\xE3o", team: true, time: 180, size: "3 contra o chefe", desc: "Junte o time contra um gigante que quebra paredes. Especial n\xE3o pega nele, e a cada minuto ele fica mais r\xE1pido e mais forte. Voc\xEAs t\xEAm 12 vidas.", win: "Derrubem o gigante antes do tempo acabar" },
  treino: { name: "Treino", team: true, time: 99999, size: "Sem press\xE3o", desc: "Alvos que n\xE3o revidam e especial carregando r\xE1pido. Bom para aprender cada um.", win: "Teste \xE0 vontade. Saia pelo bot\xE3o de pausa" },
  ultima: { name: "Combate Solo", team: false, sob: 1, time: 215, size: "10 sozinhos", desc: "Quebre caixas, pegue cubos e fuja do g\xE1s. S\xF3 um fica de p\xE9.", win: "Fique entre os 5 \xFAltimos" },
  ultima2: { name: "Combate em Dupla", team: false, sob: 2, time: 225, size: "10 duplas, 20 no mapa", desc: "Caiu? Se a sua dupla aguentar, voc\xEA volta. S\xF3 uma dupla fica de p\xE9.", win: "Fique entre as 5 \xFAltimas duplas" },
  ultima3: { name: "Combate em Trio", team: false, sob: 3, time: 235, size: "10 trios, 30 no mapa", desc: "Tr\xEAs amigos contra nove trios. Enquanto um estiver de p\xE9, os outros voltam.", win: "Fique entre os 5 \xFAltimos trios" }
};
var M = (name, s) => ({ name, half: s.trim().split("\n").map((r) => r.trim()) });
var MAPS = {
  vagalumes: [
    M("Clareira do Lampejo", `
...................
......gg.......gggg
......gg..##...gggg
..........##.......
...TT..........~~..
...T.....gg....~~~.
.........gg......~.
..##...............
..#....T.....##....
.......T.....#.....
................gg.
...................
................gg.
.......#.....T.....
..#....#.....T.....
..##...............
.........~~.....##.
.........~~.....#..
...TT...........#..
...TT..ggg.........
.......ggg...TT.gg.
gg...........TT.gg.
gggg...............`),
    M("Brejo da Coruja", `
gg.................
gg....##....ggg....
......#.....ggg..##
.................#.
...gg....~~........
...gg....~~~~......
...........~~...TT.
..T.............T..
..T....##..........
.......#....gg.....
............gg..~..
................~~.
............gg..~..
.......#....gg.....
..T....##..........
..T.............#..
...........ggg..##.
...##......ggg.....
...##..T...........
.......T.....~~....
gg...........~~~..g
ggg...##.........gg
ggg...##........ggg`)
  ],
  pelada: [M("Campinho de Terra", `
gg.................
gg.....##.......gg.
........#.......gg.
...................
.....gg......TT....
.....gg.......T....
...................
...................
..........#........
..........#........
...................
...................
...................
..........#........
..........#........
...................
...................
.....gg.......#....
.....gg......##....
...................
........#.......gg.
gg.....##.......gg.
gg.................`)],
  rabo: [M("Beco do Cupim", `
gggg...............
gg.....TT....gg....
.......T.....gg..##
.................#.
....##.............
....#....gg....~~..
.........gg....~~..
...................
......TT.....#.....
......T......##....
................gg.
...................
................gg.
......T......##....
......TT.....#.....
...................
.........gg....TT..
....#....gg....T...
....##.............
.................#.
.......#.....gg..##
gg.....##....gg....
gggg...............`)],
  fogueira: [
    M("Terreiro da Lua", `
.................gg
....gg....TT.....gg
....gg....TT.......
..............##...
..T............#...
..T....gg..........
.......gg....gg....
..........#..gg....
....##....#........
...................
.............T.....
.............T.....
.............T.....
...................
....##....#........
..........#..gg....
.......gg....gg....
..T....gg..........
..T............#...
..............##...
....gg....~~.......
....gg...~~~~....gg
..........~~.....gg`),
    M("Pedra Rachada", `
ggg..............~~
gg....TT........~~~
......T.........~~.
..............g....
...gg.......ggg....
...gg..##...gg.....
........#..........
...............##..
..#.............#..
..#....gg..........
.......gg...#......
............#......
.......gg...#......
..#....gg..........
..#.............#..
...............##..
........#..........
...gg..##...gg.....
...gg.......ggg....
..............g....
......T.......TT...
gg....TT......TT..g
ggg..............gg`)
  ]
};
MAPS.simples = [M("Ro\xE7a Aberta", `
...................
...................
...................
......ggg..........
......ggg......#...
...............#...
...................
...................
.........#.........
.........#.........
...................
.................gg
...................
.........T.........
...................
...................
...................
...............#...
.....ggg.......#...
.....ggg...........
...................
...................
...................`)];
var RANKS = [[0, "Semente", "#b98a5a"], [40, "Broto", "#8fbf4a"], [100, "Cip\xF3", "#3fae7a"], [180, "Jatob\xE1", "#c9693f"], [280, "Brasa", "#ff7a1a"], [400, "Lua Cheia", "#ffd23a"]];
var rankOf = (t) => {
  let i = 0;
  while (i + 1 < RANKS.length && t >= RANKS[i + 1][0]) i++;
  return i;
};
var trofs = (t, r) => {
  let d;
  if (r.p) {
    const q = (r.p - 1) / Math.max(1, r.n - 1), w = rankPts(t, true, false, r.k);
    d = r.p === 1 ? w : q < 0.25 ? Math.round(w * 0.6) : q < 0.5 ? Math.round(w * 0.3) : q < 0.7 ? 0 : Math.ceil(rankPts(t, false, false, 0) * (q > 0.9 ? 1 : 0.5));
  } else d = rankPts(t, r.win, r.draw, r.k);
  if (r.bot) d = d > 0 ? Math.max(1, Math.round(d * 0.4)) : Math.ceil(d * 0.5);
  if (r.sq > 0 && vitS(r) > 0) d += sqB(r.sq, r.bot);
  return d || 0;
};
var vitS = (r) => r.p ? r.p === 1 ? 1 : (r.p - 1) / Math.max(1, r.n - 1) >= 0.5 ? -1 : 0 : r.win ? 1 : r.draw ? 0 : -1;
var sqB = (sq, bot) => {
  const b = Math.min(5, sq | 0);
  return bot ? Math.ceil(b / 2) : b;
};
var sqN = (sq, r) => {
  const v = vitS(r);
  return v > 0 ? Math.min(99, (sq | 0) + 1) : v < 0 ? 0 : sq | 0;
};
var rankPts = (t, win, draw, k) => {
  if (draw) return 1;
  const r = rankOf(t);
  return win ? Math.max(6, 12 - r) + Math.min(3, k / 3 | 0) : -Math.min(t, [0, 2, 4, 6, 8, 9][r]);
};
MAPS.duelo = [MAPS.rabo[0], MAPS.fogueira[0]];
MAPS.chefe = [MAPS.fogueira[0], MAPS.fogueira[1]];
MAPS.treino = [MAPS.pelada[0]];
MAPS.rabo.push(MAPS.fogueira[1], MAPS.simples[0]);
var DIFF = [{ name: "F\xE1cil", foe: 0.02, ally: 0.45, dmg: 0.5, lim: 1, boss: 6e4 }, { name: "Normal", foe: 0.35, ally: 0.4, dmg: 0.72, lim: 2, boss: 56e3 }, { name: "Dif\xEDcil", foe: 0.85, ally: 0.5, dmg: 1, lim: 3, boss: 54e3 }];
var BOTNAMES = ["Z\xE9 Trov\xE3o", "Dona On\xE7a", "Tatu Bola", "Capivara", "Quero-Quero", "Mandacaru", "P\xE9 de Moleque", "Jabuti", "Caju\xEDna", "Seu Bento", "Rapadura", "Maritaca", "Tamandu\xE1", "Farofa", "Guar\xE1", "Ticotico", "Pitanga", "Sucuri", "Coruja", "Xaxado", "Caju", "Muri\xE7oca", "Vaga-lume", "Buriti", "Jenipapo", "Tucano", "Siriema", "Angico", "Umbu", "Curi\xF3", "Jacar\xE9", "Pa\xE7oca", "Cuscuz", "Sabi\xE1", "Ip\xEA", "Tapioca"];
var MAXLV = 20;
var lvCost = (l) => 40 + l * 15;
var lvPed = (l) => 1 + (l / 3 | 0);
var AM = { ferro: { d: 1.06, r: 1.08 }, cabo: { g: 1.06, d: 0.94 }, leve: { r: 0.93, d: 0.94 }, brava: { c: 0.93, d: 0.95 } };
var armar = (h, a) => {
  const m = Object.hasOwn(AM, a || "") ? AM[a] : null;
  if (!m) return h;
  const k = { ...h.atk };
  for (const f of ["dmg", "heal", "burn", "ven"]) if (k[f]) k[f] *= m.d;
  if (m.g) k.range *= m.g;
  return { ...h, atk: k, reload: h.reload * (m.r || 1), superCost: h.superCost * (m.c || 1) };
};
var SKN = ["Original", "Noite de Lua", "Gelo", "Brasa", "Ouro"];
var SKP = [0, 80, 130, 220, 400];
var ESK = { saci: ["Saci Noel", 300], boto: ["Boto Presenteiro", 300], curupira: ["Curupira Duende", 300], mapinguari: ["Mapinguari Rena", 300], boitata: ["Boitat\xE1 Pisca-Pisca", 300], iara: ["Iara Estrela", 300], mula: ["Mula de Tren\xF3", 300], caipora: ["Caipora Ajudante", 300], lobis: ["Lobisomem das Neves", 350], eclipse: ["Eclipse Natalina", 0], avesso: ["Espelho", 500] };
var FAR = { saci: "Saci Fara\xF3", iara: "Iara do Nilo", mula: "Mula de Ouro", curupira: "Curupira R\xE1", boitata: "Boitat\xE1 Naja", mapinguari: "Mapinguari Esfinge", caipora: "Caipora Bastet", boto: "Boto do Nilo", lobis: "Lobisomem An\xFAbis", avesso: "Avesso H\xF3rus", adapta: "Colosso de Areia", eclipse: "Eclipse R\xE1" };
var XSK = { magma: { 7: ["Magma de Areia", 500, "Lend\xE1rio"], 8: ["Magma de Metal", 500, "Lend\xE1rio"] }, eclipse: { 7: ["Eclipse Cavaleiro", 500, "Lend\xE1rio"], 8: ["Eclipse Le\xE3o-Rei", 500, "Lend\xE1rio"] } };
var SKE = {};
var SKEP = { 5: 300, 6: 400 };
var skeOk = (k, e, p) => {
  const [h, i] = String(k).split(":");
  return Object.hasOwn(HEROES, h) && !HEROES[h].form && /^[1-9]$/.test(i) && skL(h).includes(+i) && ["l", "n", "x"].includes(e) && Number.isInteger(p) && p >= 1 && p <= 99999;
};
var skE = (h, i) => SKE[h + ":" + i]?.[0] || "n";
function setSke(m) {
  for (const k in SKE) delete SKE[k];
  if (m && typeof m === "object") {
    for (const k in m) if (Array.isArray(m[k]) && skeOk(k, m[k][0], +m[k][1])) SKE[k] = [m[k][0], +m[k][1]];
  }
}
var CSK = {};
var SKB = {};
var HX = /^#[0-9a-f]{6}$/i;
function cskOk(e) {
  return e && typeof e === "object" && typeof e.n === "string" && e.c && ["body", "dark", "light", "accent"].every((k) => HX.test(e.c[k]));
}
function setCsk(m) {
  for (const k in CSK) delete CSK[k];
  if (m && typeof m === "object") {
    for (const k in m) if (Object.hasOwn(HEROES, k) && Array.isArray(m[k])) CSK[k] = m[k].filter(cskOk).slice(0, 10).map((e) => ({ n: String(e.n).slice(0, 24), c: { body: e.c.body, dark: e.c.dark, light: e.c.light, accent: e.c.accent }, t: +e.t || 0 }));
  }
}
var skN = (h, i) => i >= 10 ? CSK[h]?.[i - 10]?.n || "Visual" : XSK[h]?.[i] ? XSK[h][i][0] : i === 6 ? FAR[h] || "Fara\xF3" : i === 5 ? ESK[h]?.[0] || "Original" : SKN[i] || SKN[0];
var skP = (h, i) => i >= 10 ? 0 : SKE[h + ":" + i] ? SKE[h + ":" + i][1] : XSK[h]?.[i] ? XSK[h][i][1] : i === 6 ? SKEP[6] : i === 5 ? ESK[h]?.[1] || SKEP[5] : SKP[i];
var skL = (h) => SKB[h] ? [0, ...Object.keys(XSK[h] || {}).map(Number), ...(CSK[h] || []).map((_, j) => 10 + j)] : [...ESK[h] ? [0, 1, 2, 3, 4, 5] : [0, 1, 2, 3, 4], ...FAR[h] ? [6] : [], ...Object.keys(XSK[h] || {}).map(Number), ...(CSK[h] || []).map((_, j) => 10 + j)];
var CAT = { saci: ["comum", 1], mapinguari: ["comum", 2], boto: ["raro", 2], iara: ["raro", 3], curupira: ["epico", 4], avesso: ["epico", 5], adapta: ["mitico", 3], caipora: ["epico", 4], mula: ["mitico", 3], boitata: ["mitico", 3], lobis: ["lendario", 5], eclipse: ["adm", 5] };
var RITMO = { adapta: [1.95, 0.6], avesso: [1.7, 0.4], saci: [1.22, 0.2], caipora: [1.2, 0.27], iara: [1.45, 0.42], boto: [2.2, 0.45], boitata: [1.65, 0.5], mula: [2, 0.58], curupira: [1.6, 0.48], mapinguari: [2.15, 0.74], lobis: [1.4, 0.36], lobo: [1.05, 0.28], lobocheia: [1.2, 0.36], eclipse: [1.5, 0.4] };
var GOLPE = 0.86;
for (const k in HEROES) {
  const h = HEROES[k], r = RITMO[k];
  if (h.atk) {
    h.atk = { ...h.atk };
    for (const f of ["dmg", "heal", "burn", "ven"]) if (h.atk[f]) h.atk[f] = Math.round(h.atk[f] * GOLPE / 5) * 5;
    h.superCost = Math.round(h.superCost * GOLPE);
  }
  if (r) h.reload = r[0];
  h.cad = r ? r[1] : 0.32;
}
var MAPA_OK = (h) => Array.isArray(h) && h.length === 23 && typeof h[0] === "string" && (h[0].length === 19 || h[0].length === 23) && h.every((r) => typeof r === "string" && r.length === h[0].length && /^[.#T~gcQpAVS]+$/.test(r));
var MAPA_ESC = (v) => typeof v === "string" && /^(r|b\d|c\d{1,2}|s[0-2])$/.test(v);
var CHC0 = { s: [40, 30, 20, 10], m: [4, 8], o: 25, g: 8, e: 8, cu: 4 };
var chcOk = (c) => {
  const n2 = (v, a, b) => Number.isFinite(+v) && +v >= a && +v <= b;
  return !!c && Array.isArray(c.s) && c.s.length === 4 && c.s.every((v) => n2(v, 0, 100)) && c.s.some((v) => +v > 0) && Array.isArray(c.m) && c.m.length === 2 && n2(c.m[0], 1, 50) && n2(c.m[1], c.m[0], 50) && n2(c.o, 0, 100) && n2(c.g, 0, 100) && n2(c.e, 0, 100) && (c.cu == null || n2(c.cu, 0, 100));
};
var MODOS_MAPA = ["rabo", "vagalumes", "fogueira", "pelada", "ultima", "ultima2", "ultima3"];
HEROES.cuca = {
  name: "Cuca",
  title: "Bruxa do p\xE2ntano",
  role: "Dano em \xE1rea",
  hp: 2300,
  speed: 3.85,
  reload: 1.3,
  w: 1,
  mec: ["Po\xE7\xF5es elementais", "As po\xE7\xF5es v\xEAm sempre nesta ordem: veneno vai tirando vida, fogo queima e gelo deixa lento. Depois volta para o veneno."],
  pro: "Joga por cima de paredes e do mato: ningu\xE9m se esconde dela atr\xE1s de pedra.",
  con: "A po\xE7\xE3o demora para cair, e de perto ela \xE9 fr\xE1gil.",
  superCost: 9500,
  ideal: 5,
  desc: "A bruxa jacar\xE9 das hist\xF3rias de dormir. Mexe o caldeir\xE3o e joga po\xE7\xF5es por cima de tudo. Quem n\xE3o dorme cedo, a Cuca vem pegar.",
  atk: { name: "Po\xE7\xE3o elemental", kind: "lob", pocao: 1, range: 6, T: 0.65, r: 1.25, dmg: 650, art: "pocao0", txt: "Joga uma po\xE7\xE3o em arco, por cima de paredes e do mato, sempre nesta ordem: veneno, fogo e gelo, que deixa o rival lento." },
  sup: { name: "Chuva de Po\xE7\xF5es", kind: "caldeirao", range: 8, r: 2.7, T: 4, dmg: 130, txt: "Joga o caldeir\xE3o e mais quatro po\xE7\xF5es em volta. Cada uma vira uma po\xE7a que fica 4 segundos no ch\xE3o: quem pisa leva dano na hora, fica um pouco lento e continua levando dano enquanto estiver em cima.", old: "Joga o caldeir\xE3o do feiti\xE7o. Quem estiver onde ele cai vira pedra por quase 2 segundos: n\xE3o anda, n\xE3o ataca e leva dano. Assim como ela fez com a Narizinho no livro O Saci." },
  pal: { body: "#5f8f3a", dark: "#2e2240", light: "#ffd23a", accent: "#7f3fc8", eye: "#ffd23a" },
  alt: { body: "#3f7f8f", dark: "#1e2a3a", light: "#9fe8ff", accent: "#c8384a", eye: "#ff8a1f" }
};
ORDER.splice(ORDER.indexOf("caipora"), 0, "cuca");
UNLOCK.cuca = 150;
CAT.cuca = ["comum", 3];
ESK.cuca = ["Cuca Noel", 60];
FAR.cuca = "Cuca do Nilo";
TQD.cuca = [3, 0];
VEM.cuca = ["Caldo Grosso", "A po\xE7\xE3o de fogo queima mais forte.", "Gole de Po\xE7\xE3o", "Bebe uma po\xE7\xE3o: recupera 25% da vida e corre mais por 2 segundos.", "Caldeir\xE3o Fundo", "A po\xE7a do Caldeir\xE3o Misturado dura 1,5 segundo a mais."];
EPI.cuca = ["Mestra da Po\xE7\xE3o", { u: 1.02 }, "Veneno e fogo duram 35% mais, e o gelo deixa lento um pouco mais."];
HEROES.rei = {
  name: "Rei Leproso",
  title: "O rei que n\xE3o sentia dor",
  role: "Tanque",
  hp: 5185,
  speed: 2.85,
  reload: 2.25,
  cad: 0.72,
  w: 3,
  mec: ["Rei ferido", "Com metade da vida ou menos, o golpe dele d\xF3i 50% mais. Depois de reviver algu\xE9m, esse b\xF4nus cai para 30%. Se o aliado ligado a ele cair por perto, volta para 50%."],
  pro: "A maior vida do jogo, e uma ult que traz um aliado de volta da queda.",
  con: "O mais lento em campo e s\xF3 bate de perto. Quem mant\xE9m dist\xE2ncia ganha dele.",
  superCost: Math.round(1e4 * GOLPE),
  ideal: 1.5,
  desc: "Inspirado em Baldu\xEDno IV, o rei de Jerusal\xE9m que governou desde menino. Luta com a espada na m\xE3o esquerda, toca o sino do cinto e faz um juramento: quem ele marcar n\xE3o cai sozinho.",
  atk: { name: "Golpe de Esquerda", kind: "melee", range: 2.9, arc: 2.3, dmg: Math.round(1300 * GOLPE / 5) * 5, wind: 0.42, kb: 1.4, art: "claw", txt: "Corte largo e lento com a espada na m\xE3o esquerda. Acerta v\xE1rios rivais de uma vez, s\xF3 de perto." },
  sup: { name: "Juramento", kind: "rei", self: 1, range: 9, speed: 15, r: 0.5, txt: "S\xF3 funciona em aliado, nunca em rival. Toque r\xE1pido: marca voc\xEA mesmo. Mirando: uma espada de luz atravessa os rivais e marca o primeiro aliado. A espada brilha em cima do marcado por 5 segundos. Se ele cair nesse tempo, a espada estoura e ele volta ali mesmo com metade da vida, ligado ao Rei por um fio de ouro at\xE9 um dos dois cair: o Rei leva metade do dano dele, e o dano que o pr\xF3prio Rei leva vem em dobro. Se ningu\xE9m cair, a ult \xE9 perdida. D\xE1 para reviver quantas vezes quiser, \xE9 s\xF3 acertar a ult de novo, e cada aliado revivido fica ligado." },
  h2: { ac: 1, name: "Sino do Rei", txt: "Acess\xF3rio: sem limite de usos, recarrega em 15 segundos. Toca o sino do cinto: os rivais em volta ficam lentos por 2 segundos." },
  pal: { body: "#5e121d", dark: "#262838", light: "#d8ccb4", accent: "#c9973f", eye: "#ffd98a" },
  alt: { body: "#5e121d", dark: "#262838", light: "#d8ccb4", accent: "#c9973f", eye: "#ffd98a" }
};
ORDER.push("rei");
UNLOCK.rei = 1e9;
CAT.rei = ["mitico", 4];
TQD.rei = [3.2, 0];
SKB.rei = 1;
VEM.rei = ["Estandarte Rasgado", "Os aliados perto do Rei andam 10% mais r\xE1pido.", "Sino do Rei", "Toca o sino do cinto: os rivais em volta ficam lentos por 2 segundos. Este j\xE1 vem com ele.", "Ouro na Rachadura", "Com a F\xFAria cheia, o v\xEDnculo da ult n\xE3o dobra o dano que o Rei leva."];
EPI.rei = ["Sino Rachado", { v: 1.02 }, "O Sino do Rei tamb\xE9m interrompe quem est\xE1 armando um golpe. E +2% de vida."];
EVP.rei = ["\xDAltimo juramento", "Por 3 segundos o Rei n\xE3o cai: a vida dele n\xE3o passa de 1. E a ult dele enche pela metade."];
LUA.rei = { d: 1.08, s: 1.06 };
{
  const pal = { body: "#b8141c", dark: "#191619", light: "#fff8f2", accent: "#e8b93a", eye: "#4f9fe0" };
  HEROES.noel = {
    name: "Papai Noel",
    title: "O velho do saco sem fundo",
    role: "Suporte",
    hp: 5185,
    speed: 3.15,
    reload: 1.9,
    cad: 0.7,
    w: 3,
    mec: ["Saco sem fundo", "A cada 2 Sacadas que acertam um rival, cai um presente no ch\xE3o. O aliado que pegar recupera 15% da vida, e o pr\xF3prio Noel recupera 10%. O rival que pisar estoura o presente e leva dano. Dura 14 segundos, e cabem 4 no ch\xE3o."],
    pro: "Aguenta muito, se cura com os pr\xF3prios presentes e mant\xE9m o time de p\xE9.",
    con: "Lento e s\xF3 bate de perto. O rival pode estourar os presentes antes.",
    superCost: Math.round(10800 * GOLPE),
    ideal: 1.4,
    desc: "Barrigudo, risonho e bem mais forte do que parece. Carrega um saco que nunca esvazia e conhece todas as chamin\xE9s da mata.",
    atk: { name: "Sacada", kind: "melee", range: 2.6, arc: 2, dmg: Math.round(1380 * GOLPE / 5) * 5, wind: 0.4, kb: 4.2, art: "claw", txt: "Gira o saco com as duas m\xE3os e empurra quem estiver na frente. A cada 2 acertos, solta um presente." },
    sup: { name: "Tren\xF3", kind: "treno", range: 16, speed: 21, r: 1.9, txt: "Assobia e aponta uma linha. A sombra aparece no ch\xE3o, e meio segundo depois o tren\xF3 passa at\xE9 o fim do mapa: atropela os rivais e joga presentes que explodem neles. Cada aliado embaixo, e o pr\xF3prio Noel, recupera 20% de vida." },
    pal,
    alt: { ...pal }
  };
}
ORDER.push("noel");
UNLOCK.noel = 1e9;
CAT.noel = ["lendario", 4];
TQD.noel = [5.5, 0];
SKB.noel = 1;
VEM.noel = ["Presente Caprichado", "Os presentes do ch\xE3o curam 20% em vez de 15% (13% no pr\xF3prio Noel).", "Chamin\xE9", "Entra numa chamin\xE9, some numa nuvem de fuligem e sai de outra perto dali, empurrando quem estiver em volta.", "Noite de Natal", "Dois tren\xF3s se cruzam em X no lugar mirado, e a neve deixa lento quem for atingido."];
EPI.noel = ["Fivela de Ouro", { v: 1.05, u: 1.04 }];
EVP.noel = ["Noite feliz", "Cai um presente do lado de cada aliado do Papai Noel, e o especial dele enche um pouco."];
LUA.noel = { c: 1.15, s: 1.04 };
var LAN0 = {};
var LAN = {};
var setLan = (m) => {
  for (const k in LAN) delete LAN[k];
  Object.assign(LAN, LAN0);
  if (m && typeof m === "object") {
    for (const k in m) if (Object.hasOwn(HEROES, k) && !HEROES[k].form && LANE[m[k]]) LAN[k] = m[k];
  }
};
var LANE = { g: ["Global", "#7be08a"], e: ["Antecipado", "#7be0ff"], v: ["VIP", "#ffc933"], a: ["S\xF3 admins", "#ff9a5c"] };
var soAdm = (k) => k === SECRET || !!LAN[k] && LAN[k] !== "g";
var ordG = () => ORDER.filter((k) => !soAdm(k));
LAN0.rei = "a";
LAN0.noel = "g";
Object.assign(LAN, LAN0);
{
  const pal = { body: "#121016", dark: "#08070b", light: "#d2a445", accent: "#d0142c", eye: "#ff2a34" }, atk = (n2, o, txt) => ({ name: n2, kind: "corrente", range: 8.2, speed: 21, r: 0.28, art: "corrente", txt, ...o });
  const sup = { name: "Pacto das Correntes", kind: "pacto", range: 0, r: 6, txt: "Precisa de 1 alma. O cajado vira um totem com 10.000 de vida e correntes puxam e prendem os rivais em volta: 500 de dano por segundo por 5 segundos e, no fim, 4.000 em cada preso. Voc\xEA fica com 1 de vida e sem atacar, mas imortal nos 3 primeiros segundos. A vida apostada volta a cada preso que cair. Eles escapam com 3 esquivas seguidas ou quebrando o totem, e a\xED voc\xEA volta com metade da vida." };
  const F = (o, atk2) => ({ role: "Forma", form: "domador", w: 1, mec: ["", ""], pro: "", con: "", superCost: 9900, ideal: 5, desc: "", atk: atk2, sup: { ...sup }, pal, alt: pal, ...o });
  Object.assign(HEROES, {
    domador: {
      name: "Domador das Almas",
      title: "O cavalheiro dos pactos",
      role: "Assassino",
      hp: 1926,
      speed: 3.8,
      reload: 1.75,
      cad: 0.5,
      w: 1,
      mec: ["Almas", "Derrubar um rival vale 1 alma. Quem cai deixa uma alma no ch\xE3o, que vale meia. A esquiva sombria rouba um quarto de alma de cada rival perto (at\xE9 1 por rival). Ele guarda at\xE9 5 e n\xE3o perde quando cai."],
      pro: "Com almas, prende o time todo de uma vez e pode virar o Rei de Todas as Almas.",
      con: "Come\xE7a fraco e com pouqu\xEDssima vida. Na ult fica com 1 de vida, e errar custa caro.",
      superCost: 9900,
      ideal: 5.6,
      desc: "Cartola, casaca e um cajado com um rubi. Ele n\xE3o briga: faz pactos, e sempre cobra. Quanto mais almas junta, pior fica para os outros.",
      forms: [["Forma vazia", "Ultou e ningu\xE9m preso caiu: 5 segundos fraco e meio transparente."], ["Forma completa", "Algum preso caiu: 10 segundos maior, com mais vida e dano cheio. As correntes atravessam e, a cada dois golpes, pulam para mais dois rivais. Nesse tempo basta 1 alma para ultar de novo, e a ult n\xE3o tira a vida dele."], ["Rei de Todas as Almas", "Com 5 almas no fim da ult, ele gasta todas e vira o rei por 25 segundos: 10.000 de vida e mais r\xE1pido. Quem chega perto sente medo e perde 500 de vida em 5 segundos, uma vez. O golpe vira o Devorador de Alma: basta uma das 4 correntes pegar um rival para come\xE7ar um cabo de guerra de 3 segundos, e as outras correntes v\xE3o atr\xE1s de outros rivais. Quem tiver menos vida (em porcentagem) perde: o rival cai, ou o rei fica 10 segundos sem atacar e levando o dobro de dano. A ult dele puxa todos os rivais do mapa, tira 700 por segundo e ningu\xE9m preso pode atacar."]],
      atk: atk("Corrente da Alma", { dmg: 780 }, "Bate o cajado no ch\xE3o e solta uma corrente reta, de longe. Pega o primeiro rival."),
      sup,
      pal,
      alt: pal
    },
    domvazio: F({ name: "Forma Vazia", title: "O pacto quebrado", hp: 1926, speed: 3.5, reload: 2.3, cad: 0.6, pal: { body: "#454b57", dark: "#2c313b", light: "#8b93a0", accent: "#6a4650", eye: "#c0707a" } }, atk("Corrente gasta", { dmg: 350, range: 6.5 }, "")),
    domcheio: F({ name: "Forma Completa", title: "O pacto cumprido", hp: 2965, speed: 3.95, reload: 1.6, cad: 0.45, size: 1.25 }, atk("Correntes punitivas", { dmg: 1e3, range: 8.6, pierce: true, r: 0.34 }, "")),
    domrei: F({ name: "Rei de Todas as Almas", title: "O \xFAltimo pacto", hp: 7410, speed: 4.25, reload: 2, cad: 0.6, ideal: 4, pal: { body: "#0c090c", dark: "#050305", light: "#2a0c12", accent: "#ff1c30", eye: "#ff3a3a" } }, atk("Devorador de Alma", { dmg: 150, n: 4, range: 7.4, speed: 22, r: 0.3, art: "correnteR" }, ""))
  });
  for (const k of ["domvazio", "domcheio", "domrei"]) HEROES[k].alt = HEROES[k].pal;
}
ORDER.push("domador");
UNLOCK.domador = 1e9;
CAT.domador = ["epico", 5];
SKB.domador = 1;
TQD.domador = [6.5, 0];
VEM.domador = ["Faro de Alma", "Puxa para ele as almas do ch\xE3o que estiverem a at\xE9 3 quadrados.", "Grilh\xE3o", "Prende no lugar o rival mais perto por pouco mais de 1 segundo e mostra onde ele est\xE1 por 4 segundos.", "Contrato Selado", "O Pacto das Correntes pega rivais de mais longe, e o totem nasce com 15.000 de vida. Se ele derrubar algu\xE9m com a F\xFAria ligada, a transforma\xE7\xE3o fica permanente at\xE9 ele cair, mesmo com gol ou subindo de forma."];
EPI.domador = ["Rubi Rachado", { v: 1.05, u: 1.05 }];
EVP.domador = ["Colheita de Almas", "Cai uma alma do lado de cada rival do Domador, e ele corre mais por 5 segundos."];
LUA.domador = { d: 1.1, s: 1.05 };
LAN.domador = LAN0.domador = "a";
{
  const pal = { body: "#17151d", dark: "#0c0a10", light: "#e6dcc3", accent: "#b06bff", eye: "#c99bff" };
  HEROES.mago = {
    name: "Mortalha",
    title: "O que se recusa a ficar morto",
    role: "Controle",
    hp: 2300,
    speed: 3.6,
    reload: 1.6,
    cad: 0.45,
    w: 2,
    mec: ["\xDAltima explos\xE3o", "Se ele cair com o especial cheio, estoura em \xE1rea, volta com 30% da vida e ainda cura 20% do dano que a explos\xE3o causou. A explos\xE3o n\xE3o enche o especial."],
    pro: "Guardar o especial cheio \xE9 uma segunda vida.",
    con: "Se gastar o especial, fica fr\xE1gil.",
    superCost: Math.round(1e4 * GOLPE),
    ideal: 6,
    desc: "Uma caveira de manto preto que guarda a pr\xF3pria magia para a hora da queda.",
    atk: { name: "Fogo-f\xE1tuo", kind: "shot", speed: 12, range: 7.5, dmg: 760, r: 0.34, art: "bolaroxa", txt: "Uma bola de magia roxa, reta e de longe." },
    sup: { name: "Estouro das Almas", kind: "nova", range: 0, r: 3.5, dmg: 1500, txt: "Usando vivo: explos\xE3o em \xE1rea em volta dele, s\xF3 o dano. Guardado cheio: se ele cair, estoura sozinho, volta com 30% da vida e cura 20% do dano causado." },
    pal,
    alt: { ...pal }
  };
}
HEROES.mago.h3 = { name: "Retorna\xE7\xE3o Instant\xE2nea", txt: "Toque: os ossos de todos os soldados voltam de uma vez, batendo no caminho. Segure e escolha um soldado: troca de lugar com ele. Soldado destru\xEDdo tamb\xE9m devolve o osso, com metade do dano em quem estiver perto." };
ORDER.push("mago");
UNLOCK.mago = 1e9;
CAT.mago = ["lendario", 4];
TQD.mago = [3, 0];
SKB.mago = 1;
VEM.mago = ["Explos\xE3o Maior", "O estouro alcan\xE7a 20% mais longe.", "Recarnados Mortos", "Arranca partes do corpo e levanta dois soldados magos (at\xE9 seis). A vida se divide entre todos. Voc\xEA n\xE3o perde dano; cada soldado bate com uma parte. Este j\xE1 vem com ele.", "Magia Roxa", "Com a F\xFAria cheia, o estouro fica bem maior."];
EPI.mago = ["Necromancia", {}, "Quando um aliado cai, ele levanta como zumbi: mais fraco que o original, corre atr\xE1s dos inimigos e estoura ao morrer."];
EVP.mago = ["Noite das Almas", "O especial dele enche pela metade."];
LUA.mago = { d: 1.08, c: 1.15 };
LAN.mago = LAN0.mago = "e";
for (const [k, hp, dm4, rl] of [["adapta", 0.95, 0.95, 1.05], ["lobis", 0.74, 0.77, 1], ["caipora", 0.92, 0.85, 1], ["mapinguari", 0.92, 0.97, 1], ["boto", 1.1, 1.3, 0.85], ["mago", 1.14, 1.25, 0.86], ["domador", 1.25, 1.25, 0.9], ["curupira", 1.14, 1.15, 0.92], ["boitata", 1, 1.02, 1], ["cuca", 1.08, 1.08, 0.97], ["avesso", 0.9, 0.9, 1], ["rei", 1.08, 1.07, 1]]) {
  const h = HEROES[k];
  h.hp = Math.round(h.hp * hp);
  h.atk.dmg = Math.round(h.atk.dmg * dm4);
  h.reload = +(h.reload * rl).toFixed(2);
}
var RPR = 12;
var RPT = 30;
var REB = 60;
var PENT = 15;
var PENR = 3;
var PEND = 0.03;
var PENM = 0.1;
var PENU = 1 / 15;
var ceifador = (h) => ({ ...h, fly: true, speed: h.speed * 1.35, atk: { name: "Foice das Almas", kind: "melee", range: 2.1 * (h.tb?.tr || 1), arc: 2, wind: 0.18, dmg: h.atk.dmg * (h.tb?.td || 1), kb: 2, txt: "Golpe de foice de perto." } });
HEROES.mago.atk.txt = "Bola roxa de fogo. Quem \xE9 atingido queima, bate 15% mais fraco, anda mais devagar e enche o especial pela metade por 3 segundos.";
HEROES.mago.sup.txt = "Vira ceifador com foice por 30 segundos: voa e atravessa paredes, enquanto o corpo do mago fica com 3 esqueletos. Guardado cheio: se ele cair, estoura, volta com 30% da vida e cura 20% do dano.";
HEROES.mago.mec = ["Ceifador", "O especial troca entre o mago de longe e o ceifador de perto, com o mesmo dano. Se o ceifador cair, ele volta para o corpo."];
HEROES.mago.h3 = { name: "Voltar ao Corpo", txt: "Como ceifador. Toque: o corpo vem at\xE9 voc\xEA. Segure: voc\xEA volta at\xE9 o corpo." };
VEM.mago[2] = "Pentagrama";
VEM.mago[3] = "Desenha um pentagrama no ch\xE3o por 15 segundos (recarrega em 60). Inimigo em cima leva 1,5x de dano, e quem bate nele enche o especial 1,5x mais r\xE1pido. Ele drena a sua vida e transforma em especial, mesmo como ceifador. Este j\xE1 vem com ele.";
{
  const pal = { body: "#3b1d66", dark: "#24103f", light: "#35c6dc", accent: "#f4579c", eye: "#35c6dc" };
  HEROES.lila = {
    name: "Lila",
    title: "A menina das bolhas",
    role: "Suporte",
    hp: 4300,
    speed: 3.7,
    reload: 1.5,
    cad: 0.42,
    w: 2,
    mec: ["Bolha Gigante", "O especial cria uma bolha que protege quem est\xE1 dentro e empurra os rivais para fora."],
    pro: "Protege e cura o time.",
    con: "Dano baixo se o rival n\xE3o estiver no meio do leque.",
    superCost: 4800,
    ideal: 5.6,
    desc: "Mochila de tanques, lan\xE7ador de sab\xE3o e bolhas para todo lado.",
    atk: { name: "Bolhas de Sab\xE3o", kind: "spread", n: 3, arc: 0.42, speed: 11.5, range: 7.4, dmg: 430, r: 0.32, art: "sabao", txt: "Tr\xEAs bolhas em leque: machucam os rivais e curam os aliados." },
    sup: { name: "Bolhas de Prote\xE7\xE3o", kind: "bolha", range: 0, r: 1.7, T: 3, txt: "Ela e cada amigo ganham uma bolha por 3 segundos, do tamanho do personagem: os tiros estouram nela." },
    pal,
    alt: { ...pal }
  };
}
{
  const pal = { body: "#14141a", dark: "#0a0a0e", light: "#f2f2f4", accent: "#ffc62e", eye: "#2a1a10" };
  HEROES.goleador = {
    name: "Goleador",
    title: "O craque do bicudo",
    role: "Dano",
    hp: 6074,
    speed: 3.75,
    reload: 1.6,
    cad: 0.45,
    w: 2,
    mec: ["Chute Campe\xE3o", "O especial carrega uma bola que cresce. Aperte o ataque para dar o bicudo em linha reta, parado ou andando."],
    pro: "Muita vida e um chute que derruba.",
    con: "Ataque de uma bola s\xF3: errou, fica sem press\xE3o.",
    superCost: 6500,
    ideal: 5.4,
    desc: "Camisa 10, capa do time e uma bola sempre no p\xE9.",
    atk: { name: "Chute Furioso", kind: "shot", speed: 12.5, range: 7.8, dmg: 1400, r: 0.3, pierce: true, art: "bola", txt: "Uma bola de energia que atravessa os rivais." },
    sup: { name: "Chute Campe\xE3o", kind: "bicudo", range: 11, r: 0.62, speed: 15, dmg: 4200, txt: "Carrega a bola, que fica maior. No pr\xF3ximo ataque sai o bicudo: atravessa tudo, empurra e causa muito dano." },
    pal,
    alt: { ...pal }
  };
}
for (const k of ["lila", "goleador"]) {
  ORDER.push(k);
  UNLOCK[k] = 1e9;
  SKB[k] = 1;
  LAN[k] = LAN0[k] = "e";
}
XSK.lila = { 1: ["Preta e Vermelha", 80, "Raro"] };
CAT.lila = ["raro", 2];
CAT.goleador = ["epico", 3];
TQD.lila = [4, 0];
TQD.goleador = [5, 0];
for (const [k, r] of Object.entries({ lila: "mitico", cuca: "epico", mapinguari: "epico", boto: "epico", noel: "mitico", rei: "epico", mula: "epico", boitata: "epico", curupira: "raro" })) CAT[k] = [r, CAT[k][1]];
VEM.lila = ["Sab\xE3o M\xE1gico", "A cura do ataque sobe de 200 para 320 por acerto.", "Estouro R\xE1pido", "Estoura as bolhas perto dela e cura 800 de vida. Recarrega sozinho.", "Bolha Maior", "Com a F\xFAria cheia, as bolhas ficam maiores e duram mais."];
VEM.goleador = ["Defesa de Ouro", "Ganha um escudo por 4 segundos quando usa o especial.", "Velocidade M\xE1xima", "Corre muito mais por alguns segundos.", "Gol Supremo", "Com a F\xFAria cheia, a bola do bicudo fica gigante e pega uma \xE1rea maior."];
EPI.lila = ["Espuma Dobrada", {}, "A cura dela vale o dobro: o ataque cura o dobro e o Estouro R\xE1pido cura 1.600."];
{
  const pal = { body: "#1d1614", dark: "#100b0a", light: "#ffb02e", accent: "#ff5a14", eye: "#ffd257" };
  HEROES.magma = {
    name: "Magma",
    title: "O punho do vulc\xE3o",
    role: "Tanque",
    hp: 5600,
    speed: 3.7,
    reload: 1.35,
    cad: 0.45,
    w: 2,
    mec: ["Sangue de Lava", "Corpo a corpo que deixa queimando. O especial joga uma po\xE7a gigante, ele salta at\xE9 ela, racha o ch\xE3o e atordoa. Quanto mais tempo o rival fica na lava, mais dano toma."],
    pro: "Fogo quase n\xE3o machuca ele, e o salto prende o rival dentro da lava.",
    con: "\xC1gua d\xF3i muito nele e, de longe, n\xE3o alcan\xE7a.",
    superCost: 6e3,
    ideal: 1.8,
    desc: "Um brig\xE3o de touca com o bra\xE7o de magma.",
    atk: { name: "Punho de Magma", kind: "melee", range: 2.15, arc: 1.9, wind: 0.18, dmg: 1500, kb: 3, burn: 240, txt: "Combo de 3: direita, esquerda e uma pancada com as duas m\xE3os que estoura lava. Quem leva fica queimando." },
    sup: { name: "Salto Vulc\xE2nico", kind: "salto", range: 9, r: 2.8, T: 0.95, dmg: 1800, stun: 2.5, zone: { kind: "lava", r: 2.8, t: 5, dmg: 180 }, txt: "Mire por cima: ele salta, racha o ch\xE3o, mergulha na pr\xF3pria po\xE7a de lava e sai 1 segundo depois. Atordoa por 2,5 segundos, e a lava d\xF3i cada vez mais em quem ficar." },
    pal,
    alt: { ...pal }
  };
}
ORDER.push("magma");
UNLOCK.magma = 1e9;
CAT.magma = ["lendario", 3];
TQD.magma = [5, 0];
SKB.magma = 1;
VEM.magma = ["Lava Grossa", "A queimadura do soco fica 50% mais forte.", "Passo de Lava", "Deixa uma po\xE7a de brasa onde est\xE1 e corre mais por 3 segundos.", "Vulc\xE3o Ativo", "Com a F\xFAria cheia, a po\xE7a do salto fica bem maior."];
EPI.magma = ["N\xFAcleo Ardente", {}, "A queimadura dele vale o dobro."];
EVP.magma = ["Chuva de Cinzas", "O especial dele enche pela metade."];
LUA.magma = { d: 1.1, s: 1.05 };
LAN.magma = LAN0.magma = "a";

// src/novos.js
var hyp = (x, y) => Math.sqrt(x * x + y * y);
function bolhaUlt(G, f, fz) {
  const s = f.h.sup, T = s.T * (fz ? 1.4 : 1) * (f.h.tb?.su || 1), L2 = G.bolhas ||= [];
  for (const g of G.fs) {
    if (!g.alive || g.team !== f.team || g.type !== "f") continue;
    const r = g.r * s.r * (fz ? 1.15 : 1), q = L2.find((q2) => q2.de === g.id);
    if (q) {
      q.t = Math.max(q.t, T);
      q.r = r;
    } else L2.push({ de: g.id, x: g.x, y: g.y, r, t: T, team: g.team });
    G.ev.push({ e: "bolha", id: g.id, x: g.x, y: g.y, r, T });
  }
}
function bicCarrega(G, f, fz) {
  f.bic = { t: 0, fz };
  G.ev.push({ e: "bic", id: f.id, x: f.x, y: f.y, fz: fz ? 1 : 0 });
}
function bicudo(G, f, ang) {
  const s = f.h.sup, b = f.bic;
  f.bic = null;
  const gr = b.fz ? 2 : 1;
  f.ang = ang;
  f.face = 0.5;
  f.reveal = 1.2;
  f.combat = 0;
  f.inv = 0;
  f.shootT = 0.4;
  G.shot(f, ang, { speed: s.speed, range: s.range, dmg: s.dmg * (b.fz ? 1.15 : 1), r: s.r * gr, pierce: true, knock: 8, art: "bolao" }, { sup: true, breaks: true });
  G.ev.push({ e: "atk", id: f.id, key: f.key, x: f.x, y: f.y, ang });
  G.ev.push({ e: "bicudo", id: f.id, x: f.x, y: f.y, ang });
  return true;
}
function novosPasso(G, dt) {
  for (const f of G.fs) {
    const b = f.bic;
    if (!b) continue;
    if (!f.alive) {
      f.bic = null;
      continue;
    }
    b.t += dt;
    if (!f.human && b.t > 0.7) {
      const a = G.auto(f, f.h.sup.range);
      if (a && f.stun <= 0 && !f.air) bicudo(G, f, a.ang);
    }
    if (f.bic && b.t > 6 && f.stun <= 0 && !f.air) bicudo(G, f, f.ang);
  }
  const L2 = G.bolhas;
  if (!L2?.length) return;
  for (const q of L2) {
    q.t -= dt;
    const dono = G.fs.find((g) => g.id === q.de);
    if (!dono?.alive) {
      q.t = 0;
      continue;
    }
    q.x = dono.x;
    q.y = dono.y;
    for (const p of G.ps) if (p.team !== q.team && !p.dead && hyp(p.x - q.x, p.y - q.y) < q.r + p.r) {
      p.dead = true;
      G.ev.push({ e: "puff", x: p.x, y: p.y, art: "bubble" });
    }
    for (const l of G.lobs) if (l.team !== q.team && !l.dead && l.T - l.t <= dt * 2 && hyp(l.x1 - q.x, l.y1 - q.y) < q.r) {
      l.dead = true;
      l.t = -1e9;
      G.ev.push({ e: "puff", x: l.x1, y: l.y1, art: "bubble" });
    }
    for (const g of G.fs) {
      if (!g.alive || g.leap) continue;
      const dx = g.x - q.x, dy = g.y - q.y, d = hyp(dx, dy);
      if (g.team === q.team) {
        if (g === dono) g.armor = Math.max(g.armor || 0, 0.15);
      } else if (d < q.r + g.r) {
        const u = d > 0.01 ? dx / d : 1, v = d > 0.01 ? dy / d : 0, n2 = Math.min(q.r + g.r, d + 9 * dt);
        g.x = q.x + u * n2;
        g.y = q.y + v * n2;
        g.dash = null;
        G.push(g, g.h.swim);
      }
    }
  }
  G.lobs = G.lobs.filter((l) => !(l.dead && l.t < -1e8));
  G.bolhas = L2.filter((q) => q.t > 0);
}
function estouroRapido(G, f) {
  let n2 = 0;
  for (const p of G.ps) if (p.src === f && !p.dead && hyp(p.x - f.x, p.y - f.y) < 3.5) {
    p.dead = true;
    n2++;
    G.ev.push({ e: "puff", x: p.x, y: p.y, art: p.art });
  }
  if (!n2 && f.hp > f.maxHp * 0.97) return false;
  const v = Math.round(800 * (f.pat === "epico" || f.arm === "epico" ? 2 : 1) * (f.lm || 1));
  G.heal(f, v, f);
  G.ev.push({ e: "estourou", x: f.x, y: f.y, id: f.id });
  return true;
}

// src/rei.js
var hyp2 = (x, y) => Math.sqrt(x * x + y * y);
var dm = (o) => {
  const q = o?.owner || o;
  return q?.dim ? q.dim.id : 0;
};
var REI = { M: 5, VOLTA: 0.5, REN: 0.9, PERTO: 4.5, B1: 0.5, B2: 0.3, SR: 3.2, ST: 2, SS: 0.4, ER: 4, ES: 1.1, J: 3, AUTO: 0.8 };
var ev = (G, e) => G.ev.push(e);
function reiDano(G, t, d, src, o) {
  if (t.type !== "f") return d;
  const a = src?.owner || src;
  if (a?.key === "rei" && a.type === "f" && a !== t && !o.seco && !o.vinc && a.hp <= a.maxHp * 0.5) d *= 1 + (a.rB ?? REI.B1);
  if (!o.vinc && t.key === "rei" && G.fs.some((g) => g !== t && g.alive && g.rV?.by === t && !g.rV.fz)) d *= 2;
  const v = t.rV;
  if (v && !o.vinc && v.t > 0 && v.by && v.by !== t && v.by.alive && d > 0) {
    const h = d * 0.5;
    d -= h;
    G.hurt(v.by, h, src, { seco: h, vinc: 1, dot: true, sup: o.sup });
  }
  if (t.rJ > 0 && t.hp - d < 1) d = Math.max(0, t.hp - 1);
  return d;
}
function reiQueda(G, t, by) {
  if (t.type !== "f") return false;
  const m = t.rM;
  if (m) {
    t.rM = null;
    const R2 = m.by, eu = R2 === t, dom = t.domFimT != null && t.domFimT === G.time;
    if (R2 && R2.key === "rei" && (eu || R2.alive) && (!dom || eu)) {
      volta(G, t, R2, m.fz);
      return true;
    }
    ev(G, { e: "reiF", id: t.id, x: t.x, y: t.y });
  }
  if (t.rV) {
    const R2 = t.rV.by;
    t.rV = null;
    if (R2) {
      if (R2.rLig === t) R2.rLig = null;
      const p = R2.alive && R2 !== t && hyp2(R2.x - t.x, R2.y - t.y) <= REI.PERTO;
      if (p && R2.rB !== REI.B1) {
        R2.rB = REI.B1;
        ev(G, { e: "reiP", id: R2.id, x: R2.x, y: R2.y });
      }
      ev(G, { e: "reiQ", id: t.id, by: R2.id, p: p ? 1 : 0 });
    }
  }
  if (t.key === "rei") {
    for (const g of G.fs) {
      if (g === t) continue;
      if (g.rM?.by === t) {
        g.rM = null;
        ev(G, { e: "reiF", id: g.id, x: g.x, y: g.y });
      }
      if (g.rV?.by === t) {
        g.rV = null;
        ev(G, { e: "reiQ", id: g.id, by: t.id });
      }
    }
    t.rLig = null;
  }
  t.rR = 0;
  t.rJ = 0;
  return false;
}
function volta(G, t, R2, fz) {
  R2.rB = REI.B2;
  if (t.cas) {
    t.cas.alive = false;
    t.cas.ok = true;
    t.cas = null;
  }
  if (t.eng) {
    const z = t.eng;
    t.eng = null;
    if (z.f?.boca === z) z.f.boca = null;
  }
  if (t.boca) {
    const z = t.boca;
    t.boca = null;
    if (z.v?.eng === z) {
      z.v.eng = null;
      z.v.stun = 0;
    }
  }
  Object.assign(t, { hp: 1, arr: null, charm: null, conf: 0, jet: null, dash: null, wind: null, q: [], burn: null, ven: null, corte: null, kazo: null, stun: 0, kx: 0, ky: 0, air: null, leap: null, whirl: 0, spin: null });
  t.rR = REI.REN;
  t.inv = Math.max(t.inv || 0, REI.REN + 0.5);
  t.reveal = Math.max(t.reveal || 0, 1);
  if (t !== R2) liga(R2, t, fz);
  ev(G, { e: "reiV", id: t.id, by: R2.id, x: t.x, y: t.y, s: t === R2 ? 1 : 0 });
}
function reiPasso(G, f, dt) {
  if (f.rM) {
    const m = f.rM;
    m.t -= dt;
    if (m.t <= 0 || !m.by || !m.by.alive && m.by !== f) {
      f.rM = null;
      ev(G, { e: "reiF", id: f.id, x: f.x, y: f.y });
    }
  }
  if (f.rV) {
    const v = f.rV;
    v.t -= dt;
    if (v.t <= 0 || !v.by?.alive) {
      if (v.by?.rLig === f) v.by.rLig = null;
      f.rV = null;
      ev(G, { e: "reiQ", id: f.id, by: v.by?.id });
    }
  }
  if (f.rR > 0) {
    f.rR -= dt;
    f.inv = Math.max(f.inv, 0.15);
    f.combat = 0;
    if (f.rR <= 0) {
      f.rR = 0;
      f.hp = Math.max(f.hp, Math.round(f.maxHp * REI.VOLTA));
      f.inv = Math.max(f.inv, 0.5);
      ev(G, { e: "reiB", id: f.id, x: f.x, y: f.y });
    }
  }
  if (f.rJ > 0) f.rJ -= dt;
  if (f.estd > 0) f.estd -= dt;
  if (f.key === "rei" && f.ex & 1) {
    f.rEt = (f.rEt || 0) - dt;
    if (f.rEt <= 0) {
      f.rEt = 0.25;
      for (const g of G.fs) if (g !== f && g.alive && g.team === f.team && hyp2(g.x - f.x, g.y - f.y) < REI.ER) g.estd = 0.4;
    }
  }
}
function reiUlt(G, f, ang, dist2, fz) {
  const s = f.h.sup, eu = dist2 == null || dist2 < REI.AUTO;
  if (eu) {
    marca(G, f, f, fz);
    return true;
  }
  G.shot(f, ang, { speed: s.speed, range: s.range, dmg: 0, r: s.r, art: "espada", pierce: true }, { sup: true });
  const p = G.ps.at(-1);
  p.rei = 1;
  p.fz = fz ? 1 : 0;
  p.dmg = 0;
  return true;
}
function devolve(G, f, fz) {
  if (!f.alive) return true;
  f.sc = 1;
  if (fz) {
    f.fu = 1;
    f.fur = 0;
  }
  ev(G, { e: "reiX", id: f.id, x: f.x, y: f.y });
  return true;
}
function marca(G, R2, t, fz) {
  for (const g of G.fs) if (g.rM?.by === R2 && g !== t) {
    g.rM = null;
    ev(G, { e: "reiF", id: g.id, x: g.x, y: g.y });
  }
  t.rM = { t: REI.M, by: R2, fz: fz ? 1 : 0 };
  ev(G, { e: "reiM", id: t.id, by: R2.id, x: t.x, y: t.y });
}
function liga(R2, t, fz) {
  t.rV = { t: 1e9, by: R2, fz: fz ? 1 : 0 };
  R2.rLig = t;
}
function reiEspada(G, p, dt) {
  const f = p.src, L2 = hyp2(p.vx, p.vy) * dt;
  p.go += L2;
  p.left -= L2;
  const nx = p.x + p.vx * dt, ny = p.y + p.vy * dt;
  if (G.wall(nx, ny)) {
    p.dead = true;
    ev(G, { e: "puff", x: p.x, y: p.y, art: "espada" });
    devolve(G, f, p.fz);
    return;
  }
  p.x = nx;
  p.y = ny;
  for (const g of G.fs) {
    if (g === f || !g.alive || g.team !== p.team || g.leap || g.dummy || dm(g) !== dm(f)) continue;
    if (hyp2(g.x - p.x, g.y - p.y) > g.r + p.r + 0.05) continue;
    p.dead = true;
    ev(G, { e: "puff", x: p.x, y: p.y, art: "espada" });
    if (!f.alive || f.key !== "rei") return;
    marca(G, f, g, p.fz);
    return;
  }
  if (p.left <= 0) {
    p.dead = true;
    ev(G, { e: "fade", x: p.x, y: p.y, art: "espada" });
    devolve(G, f, p.fz);
  }
}
function reiSino(G, f) {
  const ep = f.pat === "epico" || f.arm === "epico";
  for (const t of G.foes(f.team, 1)) {
    if (t.type !== "f" || t.inv > 0 || hyp2(t.x - f.x, t.y - f.y) > REI.SR + t.r) continue;
    const k = t.boss ? 0.5 : 1;
    t.slow = Math.max(t.slowT > 0 ? t.slow : 0, REI.SS * k);
    t.slowT = Math.max(t.slowT, REI.ST * k);
    t.reveal = Math.max(t.reveal, 1);
    if (ep && (t.wind || t.q?.length || t.jet)) {
      t.wind = null;
      t.q = [];
      t.jet = null;
      t.face = 0;
      ev(G, { e: "reiI", id: t.id, x: t.x, y: t.y });
    }
  }
  ev(G, { e: "reiS", id: f.id, x: f.x, y: f.y, r: REI.SR });
  return true;
}
function reiJura(G, f) {
  f.rJ = REI.J;
  f.sc = Math.min(1, f.sc + 0.5);
  ev(G, { e: "reiJ", id: f.id, x: f.x, y: f.y });
}
function reiIA(G, f, out, dt) {
  if (f.sc < 1 || f.rR > 0 || G.ball?.dono === f) return;
  const s = f.h.sup, lim2 = 0.4, df = f.df ?? 0.4;
  const rival = (g, r) => {
    for (const t of G.fs) if (t.alive && t.team !== g.team && hyp2(t.x - g.x, t.y - g.y) < r) return true;
    return false;
  };
  let b = null, bv = -9;
  for (const g of G.fs) {
    if (g === f || !g.alive || g.team !== f.team || g.dummy || g.rM || g.rR > 0) continue;
    const d = hyp2(g.x - f.x, g.y - f.y), q = g.hp / g.maxHp;
    if (d > s.range - 0.6 || q > lim2 || !G.los(f.x, f.y, g.x, g.y) || !rival(g, 5.5)) continue;
    const v = 1 - q - d * 0.03;
    if (v > bv) {
      bv = v;
      b = g;
    }
  }
  if (b) {
    if (G.r() < dt * (2 + df * 4)) out.sup = { ang: Math.atan2(b.y - f.y, b.x - f.x), dist: Math.max(1.2, hyp2(b.x - f.x, b.y - f.y)) };
    return;
  }
  if (!f.rM && f.hp < f.maxHp * 0.35 && rival(f, 6) && G.r() < dt * (1 + df * 3)) out.sup = { ang: f.ang, dist: 0 };
}
var T10 = (v) => v > 0 ? Math.min(99, Math.ceil(v * 10)) : 0;
function reiPack(G, s) {
  const o = [];
  G.fs.forEach((f, i) => {
    const m = T10(f.rM?.t), v = T10(f.rV?.t), r = T10(f.rR), b = (f.rJ > 0 ? 2 : 0) | (f.estd > 0 ? 4 : 0);
    if (m || v || r || b) o.push([i, m, v, v ? G.fs.indexOf(f.rV.by) : -1, r, b]);
  });
  if (o.length) s.rei = o;
}

// src/natal_ev.js
var NEV = { PT: 1, TK: 0.18, MAX: 10, OURO: 0, GEM: 0, FO: 1e3, FG: 10 };
var nevAno = (d = /* @__PURE__ */ new Date()) => d.getFullYear() - (d.getMonth() === 0 ? 1 : 0);
var nevNovo = () => ({ a: nevAno(), cx: 0, pt: 0, tk: 0, tg: 0, g: [] });
var n = (v, x = 1e6) => Math.max(0, Math.min(x, Math.floor(+v) || 0));
var lim = (v) => v && typeof v === "object" && !Array.isArray(v) ? v : {};
var nevLimpa = (v) => {
  v = lim(v);
  if (v.a !== nevAno()) return nevNovo();
  return { a: v.a, cx: n(v.cx), pt: n(v.pt, 100), tk: n(v.tk, 9999), tg: n(v.tg, 1e5), g: Array.isArray(v.g) ? [...new Set(v.g.filter((k) => ORDER.includes(k)))].slice(0, 40) : [], ...v.vi ? { vi: 1 } : {} };
};
function nevConfere(ant, novo2, j) {
  const v = nevLimpa(ant), d = nevLimpa(novo2), q = 20 * Math.ceil(j) + 20;
  d.cx = Math.max(v.cx, Math.min(d.cx, v.cx + q));
  const dc = d.cx - v.cx;
  d.pt = Math.min(d.pt, v.pt + dc * NEV.PT);
  d.tg = Math.max(v.tg, Math.min(d.tg, v.tg + Math.ceil(dc * 0.6) + 4 * Math.ceil(j) + 3));
  d.tk = Math.min(d.tk, v.tk + d.tg - v.tg);
  const g = [...v.g];
  for (const k of d.g) {
    if (g.includes(k) || soAdm(k)) continue;
    if (k !== "noel" && (!g.includes("noel") || d.cx < 5 * g.length)) continue;
    if (g.length - v.g.length > 1 + j) break;
    g.push(k);
  }
  d.g = g;
  return d;
}

// src/noel.js
var hyp3 = (x, y) => Math.sqrt(x * x + y * y);
var dm2 = (o) => {
  const q = o?.owner || o;
  return q?.dim ? q.dim.id : 0;
};
var ev2 = (G, e) => G.ev.push(e);
var NOEL = { N: 2, MAX: 4, DUR: 14, CURA: 0.15, CURAX: 0.2, EU: 0.1, EUX: 0.13, DANO: 550, AV: 0.5, V: 21, PASSO: 1.7, R: 1.9, CAI: 0.4, UD: 1500, TD: 1100, TR: 1.7, UC: 0.2, X: 0.62, NEVE: 0.4, NT: 2.2 };
function noelLarga(G, f, x, y) {
  const m = G.items.filter((i) => i.k === "pres" && i.own === f);
  if (m.length >= NOEL.MAX) m[0].got = f;
  if (G.solid(x, y)) [x, y] = G.free(x, y);
  G.items.push({ id: G.nid(), k: "pres", own: f, team: f.team, x, y, fx: f.x, fy: f.y, age: 0 });
  ev2(G, { e: "nlpres", id: f.id, x, y });
}
function noelGolpe(G, f, ang) {
  f.pgn = (f.pgn || 0) + 1;
  if (f.pgn < NOEL.N) return;
  f.pgn = 0;
  noelLarga(G, f, f.x + Math.cos(ang + 0.9) * 1.5, f.y + Math.sin(ang + 0.9) * 1.5);
}
function noelPega(G, g, it) {
  const f = it.own;
  if (it.team === g.team) {
    if (g.boss || g.hp >= g.maxHp) return;
    it.got = g;
    ev2(G, { e: "nlcura", id: g.id, x: it.x, y: it.y });
    const x = f?.ex & 1;
    G.heal(g, g.maxHp * (g === f ? x ? NOEL.EUX : NOEL.EU : x ? NOEL.CURAX : NOEL.CURA), f);
    return;
  }
  if (g.inv > 0 || g.dodgeT > 0) return;
  it.got = g;
  ev2(G, { e: "nlboom", x: it.x, y: it.y, r: 1.1 });
  G.hurt(g, NOEL.DANO * G.mul(f), f, { sup: true, knock: 3, ka: Math.atan2(g.y - it.y, g.x - it.x) || 0 });
}
var linha = (G, f, x, y, a, L2, fz, m) => {
  const c = Math.cos(a), s = Math.sin(a);
  if (c > 1e-6) L2 = Math.min(L2, (G.W - 0.5 - x) / c);
  else if (c < -1e-6) L2 = Math.min(L2, (x - 0.5) / -c);
  if (s > 1e-6) L2 = Math.min(L2, (G.H - 0.5 - y) / s);
  else if (s < -1e-6) L2 = Math.min(L2, (y - 0.5) / -s);
  L2 = Math.max(1, L2);
  (G.tren ||= []).push({ f, x, y, c, s, L: L2, t: -NOEL.AV, go: 0.8, n: 0, ...m });
  ev2(G, { e: "treno", id: f.id, x, y, ang: a, r: L2, z: fz ? 1 : 0 });
};
function noelUlt(G, f, ang, dist2, fz) {
  const m = { m: G.mul(f) * (f.h.tb?.su || 1), fz, hit: /* @__PURE__ */ new Map(), cu: /* @__PURE__ */ new Set(), atr: /* @__PURE__ */ new Set() };
  if (!fz) {
    linha(G, f, f.x, f.y, ang, 40, 0, m);
    return;
  }
  const d = Math.max(3, Math.min(9, dist2 ?? 6)), px = Math.max(1, Math.min(G.W - 1, f.x + Math.cos(ang) * d)), py = Math.max(1, Math.min(G.H - 1, f.y + Math.sin(ang) * d));
  for (const k of [-1, 1]) {
    const a = ang + k * NOEL.X;
    let b = 0;
    while (b < 9 && px - Math.cos(a) * (b + 0.5) > 0.6 && px - Math.cos(a) * (b + 0.5) < G.W - 0.6 && py - Math.sin(a) * (b + 0.5) > 0.6 && py - Math.sin(a) * (b + 0.5) < G.H - 0.6) b += 0.5;
    linha(G, f, px - Math.cos(a) * b, py - Math.sin(a) * b, a, b + 11, 1, m);
  }
}
function noelCai(G, l) {
  const z = l.nl, f = l.src;
  ev2(G, { e: "nlcai", x: l.x1, y: l.y1, r: l.r });
  for (const t of [...G.foes(l.team)]) {
    if (dm2(t) !== dm2(f) || hyp3(t.x - l.x1, t.y - l.y1) >= l.r + t.r * 0.6) continue;
    const n2 = z.hit.get(t) || 0;
    if (n2 > 1) continue;
    z.hit.set(t, n2 + 1);
    G.hurt(t, NOEL.UD * z.m * (n2 ? 0.5 : 1), f, { sup: true, knock: 2.5, ka: Math.atan2(t.y - l.y1, t.x - l.x1) || 0 });
    if (z.fz && t.type === "f" && !t.boss) {
      t.slow = Math.max(t.slowT > 0 ? t.slow : 0, NOEL.NEVE);
      t.slowT = Math.max(t.slowT, NOEL.NT);
    }
  }
  for (const g of G.fs) if (g.alive && g.team === l.team && !z.cu.has(g) && g.hp < g.maxHp && hyp3(g.x - l.x1, g.y - l.y1) < l.r + g.r) {
    z.cu.add(g);
    G.heal(g, g.maxHp * NOEL.UC, f);
    ev2(G, { e: "nlcura", id: g.id, x: g.x, y: g.y });
  }
}
function noelStep(G, dt) {
  if (G.items.length) {
    for (const i of G.items) if (i.k === "pres" && (i.age > NOEL.DUR || !G.fs.includes(i.own))) i.got = i.own || 1;
  }
  if (!G.tren?.length) return;
  for (const z of G.tren) {
    z.t += dt;
    if (z.t <= 0) continue;
    const p = z.t * NOEL.V;
    for (const t of [...G.foes(z.f.team)]) {
      if (z.atr.has(t) || dm2(t) !== dm2(z.f)) continue;
      const dx = t.x - z.x, dy = t.y - z.y, q = dx * z.c + dy * z.s;
      if (q < -0.5 || q > Math.min(p, z.L) + 1 || Math.abs(dy * z.c - dx * z.s) > NOEL.TR + t.r * 0.5) continue;
      z.atr.add(t);
      G.hurt(t, NOEL.TD * z.m, z.f, { sup: true, knock: 2, ka: Math.atan2(z.s, z.c) });
    }
    while (z.go <= Math.min(p, z.L)) {
      const k = (z.n++ % 3 - 1) * 0.55, x = Math.max(0.5, Math.min(G.W - 0.5, z.x + z.c * z.go - z.s * k)), y = Math.max(0.5, Math.min(G.H - 0.5, z.y + z.s * z.go + z.c * k));
      G.lobs.push({ id: G.nid(), x0: x, y0: y, x1: x, y1: y, t: 0, T: NOEL.CAI, T0: NOEL.CAI, team: z.f.team, src: z.f, r: NOEL.R, dmg: 0, art: "presente", nl: z });
      z.go += NOEL.PASSO;
    }
    if (p > z.L) z.fim = 1;
  }
  G.tren = G.tren.filter((z) => !z.fim);
}
function noelFeliz(G, f) {
  for (const g of G.fs) if (g.alive && g.team === f.team && g !== f) noelLarga(G, f, g.x + 0.8, g.y);
  f.sc = Math.min(1, f.sc + 0.4);
}

// src/kit.js
var KIT = {
  saci: { d: ["P\xE9 de Vento", "Ganha 1 de muni\xE7\xE3o e corre mais por 1 segundo.", { pressa: 1 }], p: ["Uma Perna S\xF3", "Com menos de 40% de vida, corre 15% mais.", { fugir: 0.15 }] },
  iara: { d: ["Mar\xE9", "Cura 6% da vida dela e dos aliados perto.", { cura: 0.06, aliados: 0.06 }], p: ["\xC1guas Calmas", "Come\xE7a a se regenerar mais cedo fora da briga.", { calma: 2 }] },
  mula: { d: ["Coice de Fogo", "Deixa uma explos\xE3o de fogo de onde saiu.", { dano: 180, raio: 1.7, queima: 160 }], p: ["Couro Quente", "Fogo n\xE3o queima a Mula.", { semFogo: 1 }] },
  curupira: { d: ["P\xE9s Virados", "Fica invis\xEDvel por 1 segundo.", { some: 1 }], p: ["Mira da Mata", "Bate 15% mais forte em quem est\xE1 longe.", { longe: 0.15 }] },
  boitata: { d: ["Bote", "Queima quem estiver perto da sa\xEDda.", { dano: 120, raio: 1.6, queima: 220 }], p: ["Fome de Brasa", "Derrubar um rival cura 12% da vida.", { abate: 0.12 }] },
  mapinguari: { d: ["Investida", "Empurra e machuca quem estiver em volta.", { dano: 220, raio: 1.8, empurra: 6 }], p: ["Casca Grossa", "Quanto menos vida, menos dano leva (at\xE9 25%).", {}] },
  cuca: { d: ["Fuma\xE7a de Po\xE7\xE3o", "Deixa lento quem estiver perto da sa\xEDda.", { lento: 1.6, raio: 2.2 }], p: ["Receita Secreta", "O especial carrega 15% mais r\xE1pido.", { carga: 0.15 }] },
  caipora: { d: ["Assobio", "Deixa lento quem estiver perto.", { lento: 1, raio: 2 }], p: ["Dona da Ca\xE7a", "Bate 8% mais forte em quem est\xE1 lento ou atordoado.", { preso: 0.08 }] },
  boto: { d: ["Salto do Rio", "Recupera a \xE1gua e corre mais por 1,5 segundo.", { municao: 3, pressa: 1.5 }], p: ["Pele de Rio", "Come\xE7a a se regenerar mais cedo e o especial carrega 20% mais r\xE1pido.", { calma: 2, carga: 0.2 }] },
  lobis: { d: ["Faro", "Corre mais por 0,8 segundo.", { pressa: 0.8 }], p: ["Fome de Lobo", "Derrubar um rival cura 8% da vida.", { abate: 0.08 }] },
  avesso: { d: ["Passo do Avesso", "Fica invis\xEDvel por 0,7 segundo.", { some: 0.7 }], p: ["Golpe Frio", "Bate 10% mais forte em quem tem menos de 35% de vida.", { fim: 0.1 }] },
  adapta: { d: ["Barro Duro", "Endurece por 0,8 segundo.", { casco: 0.8 }], p: ["Adapta\xE7\xE3o", "A roda gira sozinha a cada 20 golpes levados.", {}] },
  rei: { d: ["Marcha Real", "Endurece por 1 segundo.", { casco: 1 }], p: ["D\xEDzimo", "Derrubar um rival cura 10% da vida.", { abate: 0.1 }] },
  noel: { d: ["Tren\xF3 Ligeiro", "Cura 8% da vida dos aliados perto.", { aliados: 0.08 }], p: ["Esp\xEDrito de Natal", "De tempos em tempos cura os aliados perto.", { roda: 0.025 }] },
  domador: { d: ["Arrasto de Correntes", "Ganha um pouco de especial.", { carga: 0.08 }], p: ["Colheita", "O especial carrega 25% mais r\xE1pido.", { carga: 0.25 }] },
  magma: { d: ["Passo de Magma", "Vira magma e sai escorrendo. Quem est\xE1 perto da sa\xEDda leva dano e queima.", { dano: 260, raio: 1.6, queima: 160 }], p: ["Pele de Lava", "N\xE3o queima. Golpe de personagem de fogo d\xF3i 25% menos, mas o de \xE1gua d\xF3i 75% mais.", { semFogo: 1, fogo: 0.25, agua: 0.75 }] },
  mago: { d: ["Ossos ao Vento", "Os ossos que ficam para tr\xE1s machucam quem estiver perto.", { dano: 260, raio: 1.6 }], p: ["Morto-Vivo", "Veneno e fogo n\xE3o afetam um esqueleto.", { semFogo: 1, semVeneno: 1 }] },
  eclipse: { d: ["Sombra da Lua", "Fica invis\xEDvel por 0,8 segundo.", { some: 0.8 }], p: ["Lua Cheia", "O especial carrega 8% mais r\xE1pido.", { carga: 0.08 }] }
};
var de = (f) => f.type === "f" && !f.boss ? KIT[f.key] : null;
var hyp4 = Math.hypot;
function kitDash(G, f) {
  const d = de(f)?.d[2];
  if (!d) return;
  const m = G.mul(f);
  if (d.cura) G.heal(f, f.maxHp * d.cura, f);
  if (d.aliados) {
    for (const g of G.fs) if (g !== f && g.alive && g.team === f.team && hyp4(g.x - f.x, g.y - f.y) < 3.5) G.heal(g, g.maxHp * d.aliados, f);
  }
  if (d.pressa) f.haste = Math.max(f.haste || 0, d.pressa);
  if (d.some) f.sumi = Math.max(f.sumi || 0, d.some);
  if (d.casco) f.armor = Math.max(f.armor || 0, d.casco);
  if (d.carga) f.sc = Math.min(1, f.sc + d.carga);
  if (d.municao) f.ammo = Math.min(3, f.ammo + d.municao);
  if (d.raio) {
    G.ev.push({ e: "launch", x: f.x, y: f.y, r: d.raio, id: f.id });
    for (const t of [...G.foes(f.team, 1)]) {
      if (hyp4(t.x - f.x, t.y - f.y) >= d.raio + t.r) continue;
      if (d.lento && t.type === "f" && !t.boss && !(t.inv > 0)) {
        t.slow = 0.3;
        t.slowT = Math.max(t.slowT || 0, d.lento);
      }
      if (d.dano) G.hurt(t, d.dano * m, f, { sup: true, knock: d.empurra || 0, ka: Math.atan2(t.y - f.y, t.x - f.x), burn: d.queima ? d.queima * m : 0 });
    }
  }
}
var FOGO = /* @__PURE__ */ new Set(["mula", "boitata", "magma"]);
var AGUA = /* @__PURE__ */ new Set(["iara", "boto", "lila"]);
function kitDano(a, t) {
  if (!a || t.type !== "f") return 1;
  const p = de(a)?.p[2] || {}, q = de(t)?.p[2] || {}, ka = a.h?.form || a.key;
  let k = 1;
  if (q.fogo && FOGO.has(ka)) k *= 1 - q.fogo;
  if (q.agua && AGUA.has(ka)) k *= 1 + q.agua;
  if (p.longe && hyp4(t.x - a.x, t.y - a.y) > 6) k += p.longe;
  if (p.fim && t.hp < t.maxHp * 0.35) k += p.fim;
  if (p.preso && (t.slowT > 0 || t.stun > 0)) k += p.preso;
  return k;
}
var kitCarga = (a) => 1 + (de(a)?.p[2].carga || 0);
var kitVel = (f) => {
  const p = de(f)?.p[2];
  return p?.fugir && f.hp < f.maxHp * 0.4 ? 1 + p.fugir : 1;
};
var kitImune = (t, o) => {
  const p = de(t)?.p[2];
  if (!p) return;
  if (p.semFogo) o.burn = 0;
  if (p.semVeneno) o.ven = 0;
};
var kitCalma = (f) => de(f)?.p[2].calma || 0;
function kitAbate(G, t, by) {
  const p = by && by !== t && by.alive && t.type === "f" && by.team !== t.team && de(by)?.p[2];
  if (p?.abate) G.heal(by, by.maxHp * p.abate, by);
}
function kitPasso(G, f, dt) {
  const p = de(f)?.p[2];
  if (!p?.roda) return;
  f.kt = (f.kt || 0) + dt;
  if (f.kt < 3) return;
  f.kt = 0;
  for (const g of G.fs) if (g !== f && g.alive && g.team === f.team && hyp4(g.x - f.x, g.y - f.y) < 4) G.heal(g, g.maxHp * p.roda, f);
}

// src/domador.js
var FORMA = ["domador", "domvazio", "domcheio", "domrei"];
var DOMK = new Set(FORMA);
var DOM = {
  MAX: 5,
  MATA: 1,
  CHAO: 0.5,
  ROUBA: 0.25,
  RTETO: 1,
  RR: 2.5,
  SOME: 20,
  T: 5,
  IMO: 3,
  DPS: 500,
  DPSR: 700,
  FIM: 4e3,
  TOT: 1e4,
  TOTF: 15e3,
  RF: 1.3,
  L: 1.9,
  ESQ: 3,
  ESQT: 1.7,
  ESQC: 0.4,
  MEIA: 0.5,
  GANHA: 0.3,
  BV: 15,
  BD: 2e3,
  VAZIA: 5,
  CHEIA: 10,
  REI: 25,
  MR: 2.7,
  MT: 5,
  MD: 100,
  CT: 3,
  CP: 10,
  CV: 5,
  PULO: 8,
  GR: 6.5,
  GT: 1.2,
  GD: 300,
  FARO: 3
};
var hyp5 = (x, y) => Math.sqrt(x * x + y * y);
var dist = (a, b) => hyp5(a.x - b.x, a.y - b.y);
var dim = (o) => {
  const q = o?.owner || o;
  return q?.dim ? q.dim.id : 0;
};
var ev3 = (G, e) => G.ev.push(e);
var ehDom = (f) => !!f && f.type === "f" && DOMK.has(f.key);
var novo = () => ({ al: 0, fk: "domador", ft: 0, pm: "", jan: 0, sc0: 0, dg0: 0, u: null, n: 0, cd: 0, fila: [], gr: null, medo: /* @__PURE__ */ new Set(), ds: null, cj: { st: 0, x: 0, y: 0, hit: null, tot: null } });
var D = (f) => f.dd || (f.dd = novo());
var rivais = (G, f, x, y, r) => G.fs.filter((t) => t.alive && t.team !== f.team && hyp5(t.x - x, t.y - y) < r + t.r && dim(t) === dim(f));
var livre = (t) => !(t.inv > 0) && !(t.dodgeT > 0) && !t.leap && !t.eng && !t.arr && !t.cas && !t.merg && !t.air;
var solta = (G, t) => {
  if (G.ball?.dono === t) G.solta(t);
  Object.assign(t, { dash: null, jet: null, wind: null, spin: null, charm: null, whirl: 0, q: [], kx: 0, ky: 0 });
};
function ganha(G, f, v) {
  const d = D(f), a = d.al;
  d.al = Math.min(DOM.MAX, a + v);
  if (d.al > a) ev3(G, { e: "dmalma", id: f.id, x: f.x, y: f.y, v: d.al - a, al: d.al });
}
var cai = (G, x, y) => {
  if (G.solid(x, y)) [x, y] = G.free(x, y);
  G.items.push({ id: G.nid(), k: "alma", x, y, fx: x, fy: y, age: 0 });
};
function domPega(G, f, it) {
  if (!ehDom(f) || D(f).al >= DOM.MAX) return;
  it.got = f;
  ganha(G, f, DOM.CHAO);
  ev3(G, { e: "pick", k: "alma", x: it.x, y: it.y, id: f.id });
}
function domDash(G, f, ang) {
  if (!ehDom(f)) return;
  const d = D(f);
  f.sumi = Math.max(f.sumi || 0, 0.55);
  f.reveal = 0;
  d.ds = { t: 0.24, ja: /* @__PURE__ */ new Set() };
  rouba(G, f);
  ev3(G, { e: "dmdash", id: f.id, x: f.x, y: f.y, ang });
}
function rouba(G, f) {
  const z = D(f).ds;
  for (const t of rivais(G, f, f.x, f.y, DOM.RR)) {
    if (z.ja.has(t.id)) continue;
    z.ja.add(t.id);
    const k = t.dmRb || (t.dmRb = {}), v = k[f.id] || 0;
    if (v >= DOM.RTETO) continue;
    k[f.id] = v + DOM.ROUBA;
    ganha(G, f, DOM.ROUBA);
    ev3(G, { e: "dmrouba", id: f.id, src: t.id });
  }
}
var domPodeAtk = (G, f) => {
  const d = D(f);
  return !d.u && d.cj.st === 0 && !(f.dmInst > 0);
};
function domAtk(G, f, ang) {
  D(f).fila.push({ t: 0.13, ang });
}
function solto(G, f, ang) {
  const d = D(f), a = f.h.atk;
  ev3(G, { e: "dmbate", id: f.id, x: f.x, y: f.y, ang });
  d.n++;
  if (a.n) {
    const g = d.gr = { ps: [], al: [] };
    for (let i = 0; i < a.n; i++) {
      const o = (i - (a.n - 1) / 2) * 0.2;
      G.shot(f, ang, a);
      const p = G.ps.at(-1);
      if (i === 0) g.nao = d.cd > 0;
      const x = p.x - Math.sin(ang) * o, y = p.y + Math.cos(ang) * o;
      if (!G.wall(x, y)) {
        p.x = p.px = x;
        p.y = p.py = y;
      }
      p.dmG = g;
      p.dm = 1;
      g.ps.push(p);
    }
    return;
  }
  const pula = f.key === "domcheio" && d.n % 2 === 0;
  G.shot(f, ang, pula ? { ...a, dmg: a.dmg / 2 } : a);
  if (pula) {
    const p = G.ps.at(-1);
    p.dm = 1;
    p.dmJ = 1;
  }
}
function domHit(G, p, t) {
  if (t.type !== "f") return;
  const f = p.src;
  if (p.dmG) {
    devora(G, f, p, t);
    return;
  }
  if (p.dmJ) {
    p.dmJ = 0;
    const l = G.fs.filter((o) => o !== t && o.alive && o.team !== p.team && !p.hit.has(o.id) && livre(o) && dim(o) === dim(f) && dist(o, t) < DOM.PULO && G.visible(o, p.team)).sort((a, b) => dist(a, t) - dist(b, t)).slice(0, 2);
    if (!l.length) {
      if (t.alive) G.hurt(t, p.dmg, f, { pj: true });
      return;
    }
    for (const o of l) {
      p.hit.add(o.id);
      ev3(G, { e: "dmsalto", id: t.id, src: o.id });
      G.hurt(o, p.dmg / l.length, f, { pj: true });
    }
  }
}
function devora(G, f, p, t) {
  const g = p.dmG, d = D(f);
  if (t.alive && f.key === "domrei" && !t.boss && !g.nao && !t.dmCabo && !t.dpr && !d.u && livre(t) && dim(t) === dim(f)) {
    cabo(G, f, t);
    g.al.push(t);
  }
  const ja = new Set(g.al);
  ja.add(t);
  const l = G.fs.filter((o) => o.alive && o.team !== f.team && !ja.has(o) && !o.boss && !o.dmCabo && !o.dpr && livre(o) && dim(o) === dim(f) && !g.ps.some((q) => !q.dead && q !== p && q.dmA === o) && G.visible(o, f.team) && dist(o, p) < DOM.PULO + 1 && G.los(p.x, p.y, o.x, o.y)).sort((a, b) => dist(a, p) - dist(b, p));
  for (const q of g.ps) {
    if (q === p || q.dead || q.dmA && q.dmA !== t) continue;
    const o = l.shift();
    q.hit.add(t.id);
    if (!o) {
      q.dmA = null;
      continue;
    }
    const v = hyp5(q.vx, q.vy), L2 = dist(o, q) || 1;
    q.dmA = o;
    q.vx = (o.x - q.x) / L2 * v;
    q.vy = (o.y - q.y) / L2 * v;
    q.left = Math.max(q.left, L2 + 1.5);
  }
}
function guia(G) {
  for (const p of G.ps) {
    const o = p.dmA;
    if (!o || p.dead) continue;
    if (!o.alive || p.hit.has(o.id)) {
      p.dmA = null;
      continue;
    }
    const v = hyp5(p.vx, p.vy), L2 = dist(o, p) || 1;
    p.vx = (o.x - p.x) / L2 * v;
    p.vy = (o.y - p.y) / L2 * v;
  }
}
var pct = (f) => f.hp / f.maxHp;
function cabo(G, f, t) {
  const z = { f, t, k: 0, T: DOM.CT };
  t.dmCabo = z;
  f.dmCabo ||= z;
  solta(G, t);
  solta(G, f);
  (G.dmCb || (G.dmCb = [])).push(z);
  ev3(G, { e: "dmcabo", id: f.id, src: t.id, x: f.x, y: f.y });
}
function cabos(G, dt) {
  if (!G.dmCb?.length) return;
  for (const z of G.dmCb) {
    const { f, t } = z;
    if (z.fim) {
      if (t.dmCabo === z) t.dmCabo = null;
      continue;
    }
    if (!f.alive || !t.alive || f.key !== "domrei" || dim(f) !== dim(t)) {
      z.fim = 1;
    } else {
      z.k += dt / z.T;
      for (const g of [f, t]) {
        g.preso = Math.max(g.preso || 0, 0.2);
        g.reveal = Math.max(g.reveal, 0.3);
        g.combat = 0;
      }
      if (z.k >= 1) {
        z.fim = 1;
        t.dmCabo = null;
        const perde = pct(f) < pct(t);
        ev3(G, { e: "dmfim", id: f.id, src: t.id, x: f.x, y: f.y, g: perde ? 0 : 1 });
        D(f).cd = perde ? DOM.CP : DOM.CV;
        if (perde) {
          f.dmInst = DOM.CP;
          for (const y of G.dmCb) if (y.f === f) y.fim = 1;
        } else {
          t.inv = t.dodgeT = 0;
          t.leap = null;
          const v = Math.ceil(t.hp) + 1;
          G.hurt(t, v, f, { sup: true, seco: v, vinc: 1 });
        }
      }
    }
    if (z.fim && t.dmCabo === z) t.dmCabo = null;
  }
  for (const z of G.dmCb) if (z.fim) {
    if (z.t.dmCabo === z) z.t.dmCabo = null;
    if (z.f.dmCabo === z) z.f.dmCabo = null;
  }
  G.dmCb = G.dmCb.filter((z) => !z.fim);
  for (const z of G.dmCb) z.f.dmCabo ||= z;
}
var presas = (G, f, r) => rivais(G, f, f.x, f.y, r).filter((t) => !t.boss && !t.dpr && !t.dmCabo && livre(t));
var raio = (f, fz) => f.key === "domrei" ? 999 : f.h.sup.r * (fz ? DOM.RF : 1);
function domPode(G, f) {
  const d = D(f);
  if (d.u || d.cj.st || f.dmCabo || d.fila.length) return false;
  const no = (k) => {
    if (!(d.avT > G.time)) {
      d.avT = G.time + 1.2;
      ev3(G, { e: "dmno", id: f.id, k });
    }
    return false;
  };
  if (d.al < 1) return no(0);
  return presas(G, f, raio(f, f.ex & 4 && f.fu >= 1)).length ? true : no(1);
}
function domUlt(G, f, fz) {
  const d = D(f), r = raio(f, fz), l = presas(G, f, r), ap = f.key === "domador" || f.key === "domvazio";
  const tot = { id: G.nid(), type: "t", dom: 1, team: f.team, owner: f, x: f.x, y: f.y, r: 0.5, hp: (fz ? DOM.TOTF : DOM.TOT) * (f.h.tb?.su || 1), maxHp: (fz ? DOM.TOTF : DOM.TOT) * (f.h.tb?.su || 1), alive: true, ang: 0, cd: 0 };
  G.totems.push(tot);
  const u = d.u = { f, tot, l, t: DOM.T, n: 0.5, mortos: 0, ap, rei: f.key === "domrei" ? 1 : 0, fz: fz ? 1 : 0, parte: ap && l.length ? Math.max(0, f.hp - 1) / l.length : 0 };
  if (ap) f.hp = 1;
  d.jan = 0;
  Object.assign(d.cj, { st: 1, x: f.x, y: f.y, tot });
  f.wind = f.jet = null;
  f.inv = DOM.IMO;
  ev3(G, { e: "dmult", id: f.id, x: f.x, y: f.y, r: Math.min(r, 14) });
  for (const t of l) {
    solta(G, t);
    t.dpr = { u, f, fug: 0, ft: 0, cd: 0 };
    ev3(G, { e: "dmpreso", id: t.id, src: f.id, x: t.x, y: t.y });
  }
}
var FOGE = /* @__PURE__ */ new Set(["mergulho", "leap", "dispara", "whirl", "mundo", "dash", "truque", "caos"]);
var FOGET = /* @__PURE__ */ new Set(["saci", "boto"]);
function domPreso(G, t, c) {
  if (t.dpr.u?.rei) c.fire = c.sup = c.tru = c.su3 = c.deus = null;
  if (c.sup && FOGE.has(t.h.sup.kind)) c.sup = null;
  if (c.tru && FOGET.has(t.h.form || t.key)) c.tru = null;
  if (t.key === "avesso") c.su3 = c.tru = null;
  if (c.dodge != null) {
    fuga(G, t);
    c.dodge = null;
  }
}
function fuga(G, t) {
  const p = t.dpr;
  if (!p || p.cd > 0 || t.stun > 0) return;
  p.cd = DOM.ESQC;
  p.fug++;
  p.ft = DOM.ESQT;
  ev3(G, { e: "dmpuxa", id: t.id, x: t.x, y: t.y, n: p.fug });
  if (p.fug >= DOM.ESQ) larga(G, t, 1);
}
function larga(G, t, fugiu) {
  t.dpr = null;
  t.preso = 0;
  if (t.alive && !t.h.swim && G.solid(t.x, t.y)) [t.x, t.y] = G.free(t.x, t.y);
  if (fugiu) {
    t.haste = Math.max(t.haste || 0, 1.2);
    t.dodge = 0;
  }
  ev3(G, { e: "dmlivre", id: t.id, x: t.x, y: t.y, g: fugiu ? 1 : 0 });
}
function acaba(G, u, m) {
  const f = u.f, d = D(f), pr = () => u.l.filter((t) => t.dpr?.u === u);
  if (m === 0) {
    ev3(G, { e: "dmestouro", id: f.id, x: u.tot.x, y: u.tot.y });
    for (const t of pr()) {
      if (!t.alive) continue;
      t.inv = t.dodgeT = 0;
      t.leap = null;
      t.domFimT = G.time;
      G.hurt(t, DOM.FIM * (f.h.tb?.su || 1), f, { sup: true, seco: DOM.FIM * (f.h.tb?.su || 1) });
    }
  }
  d.u = null;
  const ficou = pr();
  for (const t of ficou) larga(G, t);
  if (m === 3) return;
  if (m === 2) {
    d.cj.st = u.tot.alive ? 2 : 4;
    return;
  }
  if (!f.alive) return;
  if (m === 1) f.hp = Math.max(f.hp, f.maxHp * DOM.MEIA);
  if (!u.ap) {
    f.hp = Math.min(f.maxHp, f.hp + f.maxHp * DOM.GANHA);
    ev3(G, { e: "heal", x: f.x, y: f.y, d: Math.round(f.maxHp * DOM.GANHA), id: f.id });
  }
  voa(G, f, m === 0 ? u.l : []);
  const sela = u.fz && u.mortos > 0;
  if (f.key === "domrei") {
    if (sela) fixa(G, f);
    return;
  }
  if (!u.mortos) {
    if (!d.pm) forma(G, f, "domvazio", DOM.VAZIA);
  } else if (d.al >= DOM.MAX) {
    d.al -= DOM.MAX;
    const era = d.pm;
    forma(G, f, "domrei", DOM.REI);
    if (sela || era) fixa(G, f);
  } else {
    forma(G, f, "domcheio", DOM.CHEIA);
    if (sela || d.pm) fixa(G, f, !sela);
  }
}
function voa(G, f, fora = []) {
  const c = D(f).cj;
  if (c.tot) {
    c.tot.alive = false;
    c.tot = null;
  }
  c.st = 3;
  c.hit = new Set(fora.map((t) => t.id));
  ev3(G, { e: "dmvolta", id: f.id, x: c.x, y: c.y });
}
function fixa(G, f, quieto) {
  const d = D(f);
  d.pm = f.key;
  d.ft = 0;
  if (!quieto) ev3(G, { e: "dmforma", id: f.id, k: FORMA.indexOf(f.key), x: f.x, y: f.y, pm: 1 });
}
var vida = (f, k) => f.hpBase * (1 + 0.1 * (f.power || 0)) * HEROES[k].hp / HEROES.domador.hp;
function forma(G, f, k, T = 0) {
  const d = D(f), a = f.maxHp, b = vida(f, k);
  f.key = k;
  f.h = armar(HEROES[k], f.arm);
  f.gal = 0;
  f.q = [];
  f.wind = f.jet = f.dash = null;
  d.fila = [];
  d.fk = k;
  d.ft = T;
  d.gr = null;
  f.maxHp = b;
  f.hp = k === "domrei" ? b : b > a ? Math.min(b, f.hp + b - a) : Math.min(f.hp, b);
  if (k === "domcheio") {
    if (!d.jan) {
      d.sc0 = f.sc;
      d.dg0 = f.st.dmg;
    }
    d.jan = 1;
    f.sc = 1;
    f.ammo = 3;
  } else if (d.jan) {
    d.jan = 0;
    if (k !== "domrei") f.sc = Math.min(1, d.sc0 + Math.max(0, f.st.dmg - d.dg0) / (f.h.superCost * 0.62 * (f.lm || 1)));
  }
  if (k === "domrei") {
    d.medo = /* @__PURE__ */ new Set();
    d.cd = 0;
    f.ammo = 3;
    f.sc = Math.min(f.sc, 0.99);
  }
  ev3(G, { e: "dmforma", id: f.id, k: FORMA.indexOf(k), x: f.x, y: f.y });
}
function domKill(G, t, by) {
  if (t.type === "t") {
    if (t.dom) {
      const f = t.owner, d = f.dd;
      if (!d || d.cj.tot !== t) return;
      d.cj.tot = null;
      ev3(G, { e: "dmquebra", id: f.id, x: t.x, y: t.y });
      if (d.u) acaba(G, d.u, 1);
      else d.cj.st = 4;
    }
    return;
  }
  if (t.type !== "f") return;
  t.dmRb = null;
  t.dmMedo = null;
  t.dmInst = 0;
  const p = t.dpr;
  if (p) {
    t.dpr = null;
    t.preso = 0;
    p.u.mortos++;
    const f = p.f;
    if (f.alive) {
      const v = p.u.ap ? p.u.parte : f.maxHp * 0.1;
      f.hp = Math.min(f.maxHp, f.hp + v);
      ev3(G, { e: "heal", x: f.x, y: f.y, d: Math.round(v), id: f.id });
    }
  }
  if (t.dd) {
    const d = t.dd;
    if (d.u) acaba(G, d.u, 2);
    d.jan = 0;
    d.ft = 0;
    d.pm = "";
    d.cd = 0;
    d.fila = [];
    d.gr = null;
    d.ds = null;
    if (d.cj.st === 3) d.cj.st = 4;
  }
  if (by && by !== t && by.team !== t.team && ehDom(by)) {
    ganha(G, by, DOM.MATA);
    const b = by.dd;
    if (by.alive && by.fur > 0 && !b.u && (by.key === "domcheio" || by.key === "domrei") && b.pm !== by.key) fixa(G, by);
  }
  if (G.fs.some(ehDom)) cai(G, t.x, t.y);
}
function domTruque(G, f) {
  if (D(f).cj.st) return false;
  let b = null, bd = DOM.GR;
  for (const t of rivais(G, f, f.x, f.y, DOM.GR)) if (livre(t) && G.visible(t, f.team) && G.los(f.x, f.y, t.x, t.y)) {
    const d = dist(t, f);
    if (d < bd) {
      bd = d;
      b = t;
    }
  }
  if (!b) return false;
  solta(G, b);
  ev3(G, { e: "dmgril", id: f.id, src: b.id, x: f.x, y: f.y });
  G.hurt(b, DOM.GD * G.mul(f), f, { sup: true });
  if (b.alive) {
    b.preso = Math.max(b.preso || 0, b.boss ? 0.4 : DOM.GT);
    b.reveal = Math.max(b.reveal, 4);
  }
  return true;
}
function domProprio(G, f) {
  for (const t of G.fs) if (t.alive && t.team !== f.team) cai(G, t.x + G.r() - 0.5, t.y + G.r() - 0.5);
  f.haste = Math.max(f.haste, 5);
}
function domStep(G, dt) {
  if (!G.dmTem) {
    if (!G.fs.some((f) => f.dd || ehDom(f))) return;
    G.dmTem = 1;
  }
  for (const f of G.fs) {
    if (f.dd && !ehDom(f)) {
      const d = f.dd, c = d.cj;
      if (d.u) acaba(G, d.u, 3);
      if (c.tot) c.tot.alive = false;
      if (f.dmCabo) f.dmCabo.fim = 1;
      if (G.time > 3) (G.dmEnf || (G.dmEnf = [])).push(c.st ? { x: c.x, y: c.y } : { x: f.x, y: f.y });
      f.dd = null;
      f.dmInst = 0;
      continue;
    }
    if (ehDom(f)) passo(G, f, dt);
    const p = f.dpr;
    if (p) {
      if (!p.u || p.f.dd?.u !== p.u || !f.alive) f.dpr = null;
      else {
        p.cd -= dt;
        if (p.ft > 0 && (p.ft -= dt) <= 0) p.fug = 0;
        f.preso = Math.max(f.preso || 0, 0.2);
        f.reveal = Math.max(f.reveal, 0.3);
        f.stun = Math.min(f.stun, 0.6);
        const z = p.u.tot, q = dist(f, z);
        if (q > DOM.L) {
          const v = Math.min(q - DOM.L, (p.u.rei ? 20 : 11) * dt);
          f.x += (z.x - f.x) / q * v;
          f.y += (z.y - f.y) / q * v;
          if (q < DOM.L + 1.2) G.push(f, f.h.swim);
        }
        if (!f.human && !f.dummy && p.cd <= 0 && G.r() < dt * (0.25 + (f.df || 0) * 1.7)) fuga(G, f);
      }
    }
    if (f.dmInst > 0) f.dmInst -= dt;
    const m = f.dmMedo;
    if (m) {
      m.t -= dt;
      m.n -= dt;
      if (m.n <= 0) {
        m.n += 1;
        G.hurt(f, DOM.MD, m.src, { dot: true, sup: true, seco: DOM.MD });
      }
      if (m.t <= 0) f.dmMedo = null;
    }
  }
  guia(G);
  cabos(G, dt);
  G.items = G.items.filter((i) => i.k !== "alma" || i.age < DOM.SOME);
}
function firme(G, f) {
  const d = f.dd, c = d?.cj;
  if (!d || !ehDom(f) || !d.pm || d.fk === f.key || !f.alive) return;
  const p = d.pm, s = d.scA || 0;
  if (d.u) acaba(G, d.u, 3);
  if (c.tot) {
    c.tot.alive = false;
    c.tot = null;
  }
  c.st = 0;
  forma(G, f, p);
  fixa(G, f, 1);
  d.jan = 0;
  f.hp = f.maxHp;
  f.sc = s;
}
var domGol = (G) => {
  if (G.dmTem) for (const f of G.fs) firme(G, f);
};
function passo(G, f, dt) {
  const d = D(f), c = d.cj;
  firme(G, f);
  if (d.fk !== f.key) {
    d.fk = f.key;
    d.ft = 0;
    d.jan = 0;
    d.pm = "";
    f.maxHp = vida(f, f.key);
    f.hp = Math.min(f.hp, f.maxHp);
    if (!f.alive) f.hp = 0;
  }
  if (c.tot && c.tot.alive && !G.totems.includes(c.tot)) {
    if (d.u) acaba(G, d.u, 3);
    c.tot = null;
    c.st = 0;
  }
  if (!f.alive) {
    return;
  }
  if (c.st === 2 || c.st === 4) voa(G, f);
  if (c.st === 3) {
    const q = hyp5(f.x - c.x, f.y - c.y), v = DOM.BV * dt;
    if (q <= v + 0.3) {
      c.st = 0;
      ev3(G, { e: "dmpegou", id: f.id, x: f.x, y: f.y });
    } else {
      c.x += (f.x - c.x) / q * v;
      c.y += (f.y - c.y) / q * v;
      for (const t of rivais(G, f, c.x, c.y, 0.6)) if (!c.hit.has(t.id) && !t.leap) {
        c.hit.add(t.id);
        G.hurt(t, DOM.BD, f, { sup: true, seco: DOM.BD, knock: 3, ka: Math.atan2(f.y - c.y, f.x - c.x) });
      }
    }
  }
  for (let i = 0; i < d.fila.length; i++) {
    const q = d.fila[i];
    q.t -= dt;
    if (q.t <= 0) {
      d.fila.splice(i--, 1);
      if (domPodeAtk(G, f) && !(f.stun > 0)) solto(G, f, q.ang);
    }
  }
  if (d.ds && (d.ds.t -= dt) <= 0) {
    rouba(G, f);
    d.ds = null;
  }
  if (f.ex & 1 && d.al < DOM.MAX) {
    for (const i of G.items) if (i.k === "alma" && i.age > 0.45 && !i.got) {
      const q = dist(i, f);
      if (q < DOM.FARO && q > 0.2) {
        const v = Math.min(q, 5 * dt);
        i.x += (f.x - i.x) / q * v;
        i.y += (f.y - i.y) / q * v;
      }
    }
  }
  if (d.cd > 0) d.cd -= dt;
  if (d.gr && d.gr.ps.every((p) => p.dead)) d.gr = null;
  if (f.key === "domrei") {
    for (const t of rivais(G, f, f.x, f.y, DOM.MR)) if (!d.medo.has(t.id) && livre(t)) {
      d.medo.add(t.id);
      t.dmMedo = { t: DOM.MT + 0.05, n: 1, src: f };
      ev3(G, { e: "dmmedo", id: t.id, src: f.id });
    }
  }
  const u = d.u;
  if (u) {
    f.combat = 0;
    f.reveal = Math.max(f.reveal, 0.2);
    u.t -= dt;
    u.n -= dt;
    if (u.n <= 0) {
      u.n += 0.5;
      for (const t of u.l) if (t.dpr?.u === u && t.alive) {
        t.dodgeT = 0;
        G.hurt(t, (u.rei ? DOM.DPSR : DOM.DPS) / 2 * (f.h.tb?.su || 1), f, { sup: true, dot: true, seco: (u.rei ? DOM.DPSR : DOM.DPS) / 2 * (f.h.tb?.su || 1) });
        if (d.u !== u) return;
      }
    }
    if (u.t <= 0) return acaba(G, u, 0);
  }
  if (d.ft > 0 && !u && !f.dmCabo) {
    d.ft -= dt;
    if (d.ft <= 0) {
      const p = d.pm;
      forma(G, f, p || "domador");
      if (p) fixa(G, f, 1);
    }
  }
  d.scA = f.sc;
  if (!f.human && !f.dummy) robo(G, f, dt);
}
function robo(G, f, dt) {
  const d = D(f), g = f.df ?? 0.4;
  if (G.count > 0 || f.stun > 0 || G.ball?.dono === f) return;
  if (f.sc >= 1 && d.al >= 1 && !d.u && !d.cj.st && G.r() < dt * (0.6 + g * 2)) {
    const l = presas(G, f, f.h.sup.r * 0.85);
    if (l.length > 1 || l.length && (d.jan || pct(l[0]) < 0.75 || pct(f) < 0.45)) G.super(f, f.ang, 0);
  }
  if (f.ex & 2 && f.tu > 0 && !(f.tc > 0) && f.ai?.tg?.type === "f" && dist(f.ai.tg, f) < DOM.GR - 0.5 && G.r() < dt * (0.3 + g)) G.truque(f, f.ang, 0);
  if (d.al < DOM.MAX && !f.ai?.tg && f.ai) {
    let b = null, bd = 9;
    for (const i of G.items) if (i.k === "alma") {
      const q = dist(i, f);
      if (q < bd) {
        bd = q;
        b = i;
      }
    }
    if (b && (f.ai.dA = (f.ai.dA || 0) - dt) <= 0) {
      f.ai.dA = 0.4;
      f.ai.path = G.field(b.x, b.y, f.x, f.y);
      f.ai.t = Math.max(f.ai.t, 0.4);
    }
  }
}
var X = (v) => Math.round(v * 100);
function domPack(G, s) {
  if (!G.dmTem) return;
  const o = {}, ix = (f2) => G.fs.indexOf(f2);
  const f = G.fs.flatMap((f2, i) => f2.dd ? [[i, f2.dd.al * 4, FORMA.indexOf(f2.key), Math.ceil(f2.dd.ft * 5), f2.dd.jan ? 1 : 0, f2.dd.u ? Math.ceil(f2.dd.u.t * 5) + 1 : 0, Math.ceil(Math.max(0, f2.dmInst || 0) * 5), f2.dd.cj.st, X(f2.dd.cj.x), X(f2.dd.cj.y)]] : []);
  if (f.length) o.f = f;
  const p = G.fs.flatMap((t, i) => t.dpr ? [[i, ix(t.dpr.f), t.dpr.fug]] : []);
  if (p.length) o.p = p;
  const m = G.fs.flatMap((t, i) => t.dmMedo ? [i] : []);
  if (m.length) o.m = m;
  if (G.dmCb?.length) o.c = G.dmCb.map((z) => [ix(z.f), ix(z.t), X(z.k)]);
  if (G.dmEnf?.length) o.e = G.dmEnf.slice(-8).map((q) => [X(q.x), X(q.y)]);
  s.dd = o;
}

// src/sim.js
var TAU = Math.PI * 2;
var clamp = (v, a, b) => v < a ? a : v > b ? b : v;
var hyp6 = (x, y) => Math.sqrt(x * x + y * y);
var adiff = (a, b) => {
  let d = (a - b) % TAU;
  if (d > Math.PI) d -= TAU;
  if (d < -Math.PI) d += TAU;
  return d;
};
function rng(s) {
  s = s >>> 0 || 1;
  return () => {
    s = s + 1831565813 | 0;
    let t = Math.imul(s ^ s >>> 15, 1 | s);
    t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
    return ((t ^ t >>> 14) >>> 0) / 4294967296;
  };
}
var CHF = [null, { d: 1, v: 1, r: 1, i: 0, p: 1 }, { d: 1.2, v: 1.18, r: 1.25, i: 0.25, p: 0.8 }, { d: 1.45, v: 1.36, r: 1.55, i: 0.5, p: 0.62 }];
var CXS = [0, 10, 15, 20];
var CH = { ".": 0, "#": 1, "T": 2, "~": 3, "g": 4, "p": 5, "c": 6, "Q": 7 };
function moita(t, W2, H, x0) {
  const a = cresce(t, W2, H, x0), b = cresce(a, W2, H, x0);
  let n2 = 0;
  for (const c of b) n2 += c === 4;
  return n2 > W2 * H * 0.34 ? a : b;
}
function cresce(t, W2, H, x0) {
  const o = t.slice();
  for (let y = 0; y < H; y++) for (let x = x0; x < W2 - x0; x++) {
    if (t[y * W2 + x]) continue;
    for (const [a, b] of [[1, 0], [-1, 0], [0, 1], [0, -1]]) {
      const X3 = x + a, Y = y + b;
      if (X3 >= 0 && Y >= 0 && X3 < W2 && Y < H && t[Y * W2 + X3] === 4) {
        o[y * W2 + x] = 4;
        break;
      }
    }
  }
  return o;
}
function fecha(t, W2) {
  const pt = [], cx = [], qb = [];
  for (let i = 0; i < t.length; i++) {
    if (t[i] === 5) {
      pt.push(i);
      t[i] = 0;
    } else if (t[i] === 6) {
      cx.push([i % W2 + 0.5, (i / W2 | 0) + 0.5]);
      t[i] = 0;
    } else if (t[i] === 7) {
      qb.push([i % W2 + 0.5, (i / W2 | 0) + 0.5]);
      t[i] = 0;
    }
  }
  return { pt, cx, qb };
}
function teamMap(m) {
  const H = 23, W2 = 37, t = new Uint8Array(W2 * H), sa = [], sv2 = [];
  for (let y = 0; y < H; y++) for (let x = 0; x < 19; x++) {
    const ch = (m.half[y] || "")[x];
    let c = CH[ch] || 0;
    if (x === 18 && y > 11) continue;
    t[y * W2 + x] = c;
    t[(H - 1 - y) * W2 + (W2 - 1 - x)] = c;
    const me = [x + 0.5, y + 0.5], mi = [W2 - 1 - x + 0.5, H - 1 - y + 0.5];
    if (ch === "A") {
      sa.push(me);
      sv2.push(mi);
    } else if (ch === "V") {
      sv2.push(me);
      sa.push(mi);
    }
  }
  if (!sa.length) for (let y = 6; y < 17; y++) for (let x = 0; x < (y > 8 && y < 14 ? 6 : 3); x++) {
    const i = y * W2 + x;
    if (t[i] && t[i] < 4) t[i] = t[(H - 1 - y) * W2 + W2 - 1 - x] = 0;
  }
  const o = (a, b) => a[1] - b[1] || a[0] - b[0];
  sa.sort(o);
  sv2.sort(o);
  const tt = moita(t, W2, H, 4), { pt, cx } = fecha(tt, W2);
  return { W: W2, H, t: tt, name: m.name, pt, cx, sa, sv: sv2 };
}
function quadMap(m, sob = 1) {
  const N = 45, MZ = 22, t = new Uint8Array(N * N), mk = /* @__PURE__ */ new Set();
  for (let y = 0; y < 23; y++) for (let x = 0; x < 23; x++) {
    const ch2 = (m.half[y] || "")[x], c = CH[ch2] || 0;
    let X3 = x, Y = y;
    for (let k = 0; k < 4; k++) {
      t[Y * N + X3] = c;
      if (ch2 === "S") mk.add(Y * N + X3);
      [X3, Y] = [N - 1 - Y, X3];
    }
  }
  for (let y = MZ - 3; y < MZ + 4; y++) for (let x = MZ - 3; x < MZ + 4; x++) t[y * N + x] = 0;
  const ring = [];
  for (let k = 0; k < 10; k++) {
    const a = (k + 0.5) / 10 * TAU, c = Math.cos(a), s = Math.sin(a), q2 = (MZ - 3.5) / Math.max(Math.abs(c), Math.abs(s));
    ring.push({ x: Math.round(MZ + c * q2), y: Math.round(MZ + s * q2), c, s, d: 1 });
  }
  const mar = [...mk].map((i) => ({ x: i % N, y: i / N | 0 })).filter((p) => Math.max(Math.abs(p.x - MZ), Math.abs(p.y - MZ)) > 3).map((p) => {
    const a = Math.atan2(p.y - MZ, p.x - MZ);
    return { ...p, c: Math.cos(a), s: Math.sin(a) };
  });
  const ch = [], far = (l, p) => Math.min(...l.map((q2) => hyp6(q2.x - p.x, q2.y - p.y)));
  if (mar.length) {
    mar.sort((a, b) => Math.atan2(a.y - MZ, a.x - MZ) - Math.atan2(b.y - MZ, b.x - MZ));
    ch.push(mar[0]);
    while (ch.length < 10 && ch.length < mar.length) {
      let b = null, bd = -1;
      for (const p of mar) {
        if (ch.includes(p)) continue;
        const d = far(ch, p);
        if (d > bd) {
          bd = d;
          b = p;
        }
      }
      ch.push(b);
    }
  }
  while (ch.length < 10) {
    let b = null, bd = -1;
    for (const p of ring) {
      if (ch.includes(p)) continue;
      const d = ch.length ? far(ch, p) : 1;
      if (d > bd) {
        bd = d;
        b = p;
      }
    }
    ch.push(b);
  }
  ch.sort((a, b) => Math.atan2(a.y - MZ, a.x - MZ) - Math.atan2(b.y - MZ, b.x - MZ));
  const sp = [];
  for (const { x, y, c, s, d } of ch) {
    const R2 = d ? 2 : sob > 1 ? 2 : 1;
    for (let i = -R2; i <= R2; i++) for (let j = -R2; j <= R2; j++) {
      const X3 = x + i, Y = y + j;
      if (X3 < 0 || Y < 0 || X3 >= N || Y >= N) continue;
      const q2 = Y * N + X3;
      if (d || t[q2] !== 4) t[q2] = 0;
    }
    for (let i = 0; i < sob; i++) {
      const o = sob < 2 ? 0 : (i - (sob - 1) / 2) * 1.5;
      sp.push([x + 0.5 + (Math.abs(c) > Math.abs(s) ? 0 : o), y + 0.5 + (Math.abs(c) > Math.abs(s) ? o : 0)]);
    }
  }
  const pas = (v) => v === 0 || v === 4 || v >= 5, seen = new Uint8Array(N * N), q = [MZ * N + MZ];
  seen[q[0]] = 1;
  while (q.length) {
    const c = q.pop(), x = c % N, y = c / N | 0;
    for (const [dx, dy] of [[1, 0], [-1, 0], [0, 1], [0, -1]]) {
      const a = x + dx, b = y + dy;
      if (a < 0 || b < 0 || a >= N || b >= N) continue;
      const d = b * N + a;
      if (!seen[d] && pas(t[d])) {
        seen[d] = 1;
        q.push(d);
      }
    }
  }
  for (let i = 0; i < N * N; i++) if (!seen[i] && pas(t[i])) t[i] = 1;
  const tt = moita(t, N, N, 0), { pt, cx, qb } = fecha(tt, N);
  return { W: N, H: N, t: tt, name: m.name, sp, pt, cx, qb };
}
function bigMap(r, N = 45, sob = 1) {
  const MZ = N >> 1, lado2 = MZ - 1;
  for (; ; ) {
    const t = new Uint8Array(N * N);
    const put = (x, y, c) => {
      if (x < 0 || y < 0 || x >= N || y >= N) return;
      for (let k = 0; k < 4; k++) {
        t[y * N + x] = c;
        [x, y] = [N - 1 - y, x];
      }
    };
    const blob = (c, n3, s) => {
      for (let i = 0; i < n3; i++) {
        let x = 2 + r() * lado2 | 0, y = 2 + r() * lado2 | 0, k = s + r() * s | 0;
        for (let j = 0; j < k; j++) {
          put(x, y, c);
          put(x + 1, y, c);
          r() < 0.5 ? x += r() < 0.5 ? 1 : -1 : y += r() < 0.5 ? 1 : -1;
        }
      }
    };
    {
      const q2 = (N / 45) ** 2;
      blob(4, Math.round(4 * q2), 4);
      blob(3, Math.round(2 * q2), 4);
      blob(1, Math.round(7 * q2), 2);
      blob(2, Math.round(5 * q2), 2);
    }
    for (let y = MZ - 3; y < MZ + 4; y++) for (let x = MZ - 3; x < MZ + 4; x++) t[y * N + x] = (x === MZ - 3 || x === MZ + 3) && (y === MZ - 3 || y === MZ + 3) ? 1 : 0;
    const sp = [];
    for (let k = 0; k < 10; k++) {
      const a = (k + 0.5) / 10 * TAU, c = Math.cos(a), s = Math.sin(a), q2 = (MZ - 3.5) / Math.max(Math.abs(c), Math.abs(s)), x = Math.round(MZ + c * q2), y = Math.round(MZ + s * q2);
      for (let i = -2; i < 3; i++) for (let j = -2; j < 3; j++) if (x + i >= 0 && y + j >= 0 && x + i < N && y + j < N) t[(y + j) * N + x + i] = 0;
      for (let i = 0; i < sob; i++) {
        const o = sob < 2 ? 0 : (i - (sob - 1) / 2) * 1.5;
        sp.push([x + 0.5 + (Math.abs(c) > Math.abs(s) ? 0 : o), y + 0.5 + (Math.abs(c) > Math.abs(s) ? o : 0)]);
      }
    }
    const seen = new Uint8Array(N * N), q = [MZ * N + MZ];
    seen[q[0]] = 1;
    let n2 = 0, fr = 0;
    for (let i = 0; i < N * N; i++) if (!t[i] || t[i] === 4) fr++;
    while (q.length) {
      const c = q.pop();
      n2++;
      const x = c % N, y = c / N | 0;
      for (const [dx, dy] of [[1, 0], [-1, 0], [0, 1], [0, -1]]) {
        const a = x + dx, b = y + dy;
        if (a < 0 || b < 0 || a >= N || b >= N) continue;
        const d = b * N + a;
        if (!seen[d] && (t[d] === 0 || t[d] === 4)) {
          seen[d] = 1;
          q.push(d);
        }
      }
    }
    if (n2 < fr * 0.97) continue;
    for (let i = 0; i < N * N; i++) if (!seen[i] && (t[i] === 0 || t[i] === 4)) t[i] = 1;
    return { W: N, H: N, t: moita(t, N, N, 0), name: "Mata Fechada", sp };
  }
}
var UID = 1;
var CHUTE = 13.5;
var BATE = 1.15;
var HPK = 1.35;
var CARGA = 0.62;
var SPD = 0.68;
var PSP = 0.76;
var ACC = [0, 20, 14, 7.5];
var DCD = [0, 3.2, 5.5, 8];
var DV = [0, 14.5, 13, 10];
var KNK = [0, 1.25, 1, 0.3];
function gallop(f, mx, my, dt) {
  const g = f.h.gallop;
  if (!g) return;
  const l = hyp6(mx, my), a = Math.atan2(my, mx), keep = l > 0.8 && f.face <= 0 && !(f.stun > 0) && !(f.slowT > 0) && !f.jet && Math.abs(adiff(a, f.ga ?? a)) < 0.5;
  f.ga = f.ga == null || !keep ? a : f.ga + adiff(a, f.ga) * Math.min(1, dt * 4);
  f.gal = keep ? Math.min(g, (f.gal || 0) + g * dt / 1.5) : Math.max(0, (f.gal || 0) - dt * 2);
}
var ex = (f, b, k) => !!f && !!((f.ex || 0) & b) && (!k || (f.h?.form || f.key) === k);
var dm3 = (o) => {
  const q = o?.owner || o;
  return q?.dim ? q.dim.id : 0;
};
var exA = (h, e) => h === "avesso" || h === "rei" || h === "mago" ? e | 2 : e | 0;
var tem = (f, k) => !!f && (f.pat === k || f.arm === k);
function setForm(f, k) {
  const a = f.key;
  f.key = k;
  f.h = armar(HEROES[k], f.arm);
  f.gal = 0;
  f.q = [];
  f.wind = f.jet = f.dash = null;
  f.ammo = Math.min(f.ammo, 3);
  return a;
}
var gxy = (f, b, G) => {
  if (!b.path?.length) return [0, 0];
  let k = Math.min(b.path.length - 1, 5);
  while (k > 0 && !G.los(f.x, f.y, b.path[k][0], b.path[k][1], true)) k--;
  const p = b.path[k], d = hyp6(p[0] - f.x, p[1] - f.y) || 1;
  return [(p[0] - f.x) / d, (p[1] - f.y) / d];
};
var clr = (f) => {
  f.air = f.spin = f.kazo = f.eng = f.boca = null;
  f.rast = 0;
  f.amb = f.preso = f.gig = f.sumi = f.raiva = f.tot = 0;
  f.lama = null;
  if (f.key === "adapta") {
    const m = adFixas(f.ad?.m);
    f.ux = Object.keys(m).length ? 4 : 0;
    f.ad = f.ux ? { m, vel: 0, forca: {}, n: 0, lote: {}, cd: 0, dano: {} } : null;
    f.est = null;
    f.ml = 0;
  }
  f.form = 0;
  if (f.h.perm) {
    f.sc = 0;
    f.form = 1e6;
  } else if (f.h.form) {
    setForm(f, f.h.form);
    f.sc = 0;
  }
};
var ADQ = [1, 0.8, 0.6, 0.4, 0.25];
var adFixas = (m) => Object.fromEntries(Object.entries(m || {}).filter(([, n2]) => n2 >= 4));
var imune = (f) => f.key === "adapta" && f.tot > 0;
var limpa = (f) => {
  f.stun = f.slowT = f.conf = f.cego = f.gelo = f.lento = f.preso = f.kx = f.ky = 0;
  f.burn = f.ven = f.corte = f.charm = null;
};
var EPI_V = (k) => EPI[k]?.[1]?.v || 1;
var COMBO = [{ dmg: 1200, arc: 1.7, wind: 0.16 }, { dmg: 1300, arc: 1.9, range: 2.3, wind: 0.16 }, { dmg: 2e3, arc: 2.7, range: 2.55, wind: 0.3, kb: 5, burn: 400 }];
var Game = class {
  constructor(o) {
    this.o = o;
    this.rank = !!o.rank;
    this.mode = o.mode;
    this.M = MODES[o.mode];
    this.r = rng(o.seed || Math.random() * 1e9);
    const maps = o.rank ? MAPS.simples : MAPS[o.mode];
    this.map = MAPA_OK(o.cmap) && this.M.sob && o.cmap[0].length === 23 ? quadMap({ name: String(o.cmn || "Mapa novo").slice(0, 24), half: o.cmap }, this.M.sob) : MAPA_OK(o.cmap) && MAPS[o.mode] && o.cmap[0].length === 19 ? teamMap({ name: String(o.cmn || "Mapa novo").slice(0, 24), half: o.cmap }) : maps ? teamMap(maps[(o.map ?? this.r() * maps.length | 0) % maps.length]) : bigMap(this.r, [45, 45, 57, 67][this.M.sob], this.M.sob);
    this.W = this.map.W;
    this.H = this.map.H;
    this.t = this.map.t;
    this.time = 0;
    this.left = this.M.time;
    this.ev = [];
    this.over = null;
    this.moon = false;
    this.count = o.count ?? 3.2;
    this.fs = [];
    this.ps = [];
    this.lobs = [];
    this.zones = [];
    this.totems = [];
    this.crates = [];
    this.items = [];
    this.score = [0, 0];
    this.diff = o.diff ?? 0.5;
    this.dc = DIFF[o.dif ?? 1];
    for (const [x, y] of (this.map.cx || []).slice(0, 150)) this.crates.push({ id: UID++, n: this.crates.length, type: "c", team: -1, x, y, r: 0.48, hp: 2200, maxHp: 2200, alive: true });
    this.tc = [0, 0];
    o.players.forEach((p, i) => this.novo(p, i));
    this.hu = this.fs.find((f) => f.human);
    for (const f of this.fs) if (f.boss) {
      f.r = 0.8;
      f.hpBase = f.hp = f.maxHp = this.dc.boss;
      f.stomp = 4;
      f.sx = f.x = f.px = this.W - 7;
    }
    if (this.mode === "chefe") {
      this.lives = 12;
      this.brk(this.W - 7, 11.5, 2);
    }
    if (this.mode === "pelada") this.ball = { x: 18.5, y: 11.5, px: 18.5, py: 11.5, vx: 0, vy: 0, r: 0.38, rot: 0, last: null, dono: null, nt: 0 };
    if (this.mode === "vagalumes") {
      this.lamp = [{ x: 3.5, y: 11.5 }, { x: this.W - 3.5, y: 11.5 }];
      this.spawnT = 0.5;
    }
    if (this.mode === "fogueira") {
      this.spots = [[18.5, 11.5], [13.5, 4.5], [23.5, 18.5]].map(([x, y]) => this.free(x, y));
      this.zi = 0;
      this.zone = { x: this.spots[0][0], y: this.spots[0][1], r: 3.1 };
      this.zt = 32;
    }
    if (this.M.sob) {
      this.fog = this.W / 2 + 1;
      const N = this.W;
      let k = this.crates.length;
      const qb = (this.map.qb || []).slice(0, 80);
      for (const [x, y] of qb) this.drop("amuleto", x, y, 1);
      for (let g = 0, meu = k || qb.length; !meu && g < 2500 && k < CXS[this.M.sob]; g++) {
        const x = 2 + (this.r() * (N - 4) | 0), y = 2 + (this.r() * (N - 4) | 0);
        if (this.t[y * N + x] !== 0 || this.fs.some((f) => hyp6(f.x - x, f.y - y) < 4) || this.crates.some((c) => hyp6(c.x - x, c.y - y) < 3.4)) continue;
        this.crates.push({ id: UID++, n: k, type: "c", team: -1, x: x + 0.5, y: y + 0.5, r: 0.48, hp: 2200, maxHp: 2200, alive: true });
        k++;
      }
    }
  }
  // um lutador novo; também serve para alguém entrar com a partida andando
  // buff e nerf no meio da partida: refaz os números de quem já está jogando com esse personagem
  rebal() {
    for (const f of this.fs) {
      if (f.type !== "f" || f.boss || !HEROES[f.key]) continue;
      if (f.h.form || f.rp) continue;
      const h = armar(HEROES[f.key], f.arm), r = f.maxHp > 0 ? f.hp / f.maxHp : 1, m = f.maxHp / (f.hb || h.hp);
      f.h = h;
      f.maxHp = h.hp * m;
      f.hb = h.hp;
      if (f.alive) f.hp = Math.max(1, f.maxHp * r);
    }
  }
  novo(p, i) {
    const o = this.o, per = this.M.per || 3, tc = this.tc;
    const h = armar(HEROES[p.hero], p.arm), lm = 1 + 0.025 * ((p.level || 1) - 1);
    let team = this.M.team ? p.team : this.M.sob ? i / this.M.sob | 0 : i, sx, sy;
    if (this.M.team) {
      const k = tc[team]++;
      sx = 1.5;
      sy = per === 1 ? 11.5 : 7.5 + k * 4;
      if (p.boss) sy = 11.5, sx = 6;
      if (p.dummy) {
        sx = 11 + k * 3;
        sy = 5 + k * 4.2;
      }
      if (team && p.dummy) {
        [sx, sy] = this.free(37 - sx, sy);
      } else if (team) {
        sx = this.W - sx;
        sy = this.H - sy;
      }
      const L2 = this.map[team ? "sv" : "sa"];
      if (L2?.length && !p.boss && !p.dummy) {
        const q = per === 1 ? L2[0] : L2[k % L2.length], o2 = [[0, 0], [0, 1], [0, -1], [1, 0], [-1, 0], [1, 1], [-1, -1]][(k / L2.length | 0) % 7];
        [sx, sy] = this.free(q[0] + o2[0], q[1] + o2[1]);
      }
    } else [sx, sy] = this.map.sp[i];
    this.fs.push({
      id: UID++,
      i,
      type: "f",
      key: p.hero,
      h,
      skin: p.skin || 0,
      name: p.name,
      human: !!p.human,
      level: p.level || 1,
      team,
      boss: !!p.boss,
      pat: p.pat || null,
      arm: p.arm || null,
      ex: exA(p.hero, p.ex),
      clone: null,
      dim: null,
      faca: 0,
      s3: 0,
      nu: p.hero === "adapta" || p.hero === "mago" ? 0 : S3U,
      ad: null,
      lama: null,
      tot: 0,
      dv: 0,
      trc: 0,
      corte: null,
      tu: TQU,
      tc: 3,
      fu: 0,
      fur: 0,
      cego: 0,
      gelo: 0,
      dummy: p.dummy,
      df: p.human ? 0.4 : p.df != null ? p.df : o.net ? 0.45 : o.dif == null ? this.diff : team === 0 && this.M.team ? this.dc.ally : this.dc.foe,
      x: sx,
      y: sy,
      px: sx,
      py: sy,
      sx,
      sy,
      r: [0, 0.38, 0.42, 0.5][h.w],
      lm,
      hpBase: h.hp * lm * HPK * (p.pat === "epico" || p.arm === "epico" ? EPI_V(p.hero) : 1),
      hp: h.hp * lm * HPK * (p.pat === "epico" || p.arm === "epico" ? EPI_V(p.hero) : 1),
      hb: h.hp,
      maxHp: h.hp * lm * HPK * (p.pat === "epico" || p.arm === "epico" ? EPI_V(p.hero) : 1),
      ammo: 3,
      sc: 0,
      ang: team === 1 ? Math.PI : 0,
      face: 0,
      mx: 0,
      my: 0,
      alive: true,
      resp: 0,
      kx: 0,
      ky: 0,
      stun: 0,
      slow: 0,
      slowT: 0,
      haste: 0,
      burn: null,
      reveal: 0,
      combat: 9,
      dash: null,
      whirl: 0,
      leap: null,
      dodge: 0,
      dodgeT: 0,
      q: [],
      shootT: 0,
      wind: null,
      inv: 1.5,
      power: 0,
      carry: 0,
      depT: 0,
      bush: false,
      place: 0,
      st: { k: 0, d: 0, dmg: 0, heal: 0, dep: 0, taken: 0 },
      ai: { t: this.r() * 0.3, path: null, side: this.r() < 0.5 ? 1 : -1, fcd: 0.3, sk: 0.5 + this.r() * 0.5, acc: 0, ik: this.fs.length % 3, mv: null }
    });
    return this.fs.at(-1);
  }
  entra(p) {
    const f = this.novo(p, this.fs.length);
    f.inv = 2;
    return f;
  }
  free(x, y) {
    for (let r = 0; r < 6; r += 0.5) for (let a = 0; a < TAU; a += 0.5) {
      const X3 = x + Math.cos(a) * r, Y = y + Math.sin(a) * r;
      if (!this.solid(X3, Y)) return [Math.floor(X3) + 0.5, Math.floor(Y) + 0.5];
    }
    return [x, y];
  }
  tile(x, y) {
    x = Math.floor(x);
    y = Math.floor(y);
    return x < 0 || y < 0 || x >= this.W || y >= this.H ? 1 : this.t[y * this.W + x];
  }
  solid(x, y) {
    const t = this.tile(x, y);
    return t === 1 || t === 2 || t === 3;
  }
  wall(x, y) {
    const t = this.tile(x, y);
    return t === 1 || t === 2;
  }
  los(x0, y0, x1, y1, walk) {
    const d = hyp6(x1 - x0, y1 - y0), n2 = Math.ceil(d / 0.22);
    const nx = -(y1 - y0) / (d || 1) * 0.3, ny = (x1 - x0) / (d || 1) * 0.3;
    for (let i = 1; i < n2; i++) {
      const k = i / n2, x = x0 + (x1 - x0) * k, y = y0 + (y1 - y0) * k;
      if (walk) {
        if (this.solid(x + nx, y + ny) || this.solid(x - nx, y - ny)) return false;
      } else if (this.wall(x, y)) return false;
    }
    return true;
  }
  visible(f, team) {
    if (f.merg && f.team !== team) return false;
    if (f.type === "f" && f.sumi > 0 && f.team !== team && !(f.reveal > 0)) {
      for (const g of this.fs) if (g.alive && g.team === team && hyp6(g.x - f.x, g.y - f.y) < 1.3) return true;
      return false;
    }
    if (f.team === team || f.type !== "f" || !f.bush || f.reveal > 0 || f.carry >= 3 || f.whirl > 0) return true;
    for (const g of this.fs) if (g.alive && g.team === team && hyp6(g.x - f.x, g.y - f.y) < 2.1) return true;
    return false;
  }
  *foes(team, noCrate) {
    const q = this.qd;
    for (const f of this.fs) if (f.alive && f.team !== team && !f.leap && !f.eng && (q == null || dm3(f) === q)) yield f;
    for (const f of this.totems) if (!f.cp && f.team !== team && (q == null || dm3(f) === q)) yield f;
    if (!noCrate && !q) for (const c of this.crates) yield c;
  }
  mul(f) {
    return (f.lm || 1) * (1 + 0.1 * (f.power || 0));
  }
  // ---------- dano e cura ----------
  hurt(t, d, src, o = {}) {
    if (!t.alive || this.over || t.god || !o.vinc && src && dm3(src) !== dm3(t)) return;
    if (t.boss && o.sup) {
      if (!(t.imT > this.time)) {
        t.imT = this.time + 0.7;
        this.ev.push({ e: "imune", id: t.id, x: t.x, y: t.y });
      }
      return;
    }
    if (t.cas === 1 && src && (src.owner || src).type !== "f") return;
    if (t.type === "f" && t.cas && !o.dot) return this.hurt(t.cas, d, src, o);
    if (t.type === "f" && !o.vinc && (t.inv > 0 || t.leap || t.dodgeT > 0)) {
      this.ev.push({ e: "miss", x: t.x, y: t.y });
      return;
    }
    {
      const a = src?.owner || src;
      if (a?.type === "f" && a.team !== t.team) d *= kitDano(a, t);
    }
    if (t.type === "f" && this.penta(t)) d *= 1.5;
    if (t.type === "f") kitImune(t, o);
    if (t.key === "adapta" && t.type === "f") d = this.adapta(t, d, src, o);
    {
      const a = src?.owner || src;
      if (a?.key === "adapta" && a.ad?.forca[t.h?.form || t.key]) d *= 1.2;
    }
    if (t.dmInst > 0) d *= 2;
    if (t.whirl > 0) d *= 0.4;
    if (t.armor > 0) d *= 0.55;
    if (t.key === "mapinguari") d *= 1 - 0.25 * (1 - t.hp / t.maxHp);
    if (t.h?.tough) d *= t.h.tough;
    if (o.pj && t.h?.proj) d *= t.h.proj;
    if (t.gig > 0) d *= 0.65;
    if (t.raiva > 0) d *= 1 - 0.15 * (t.rn || 0);
    {
      const a = src?.owner || src;
      if (a?.type === "f") {
        const l = this.lua(a);
        if (l?.d) d *= l.d;
        if (a.h?.deus) d *= a.gd || 1;
        if (a.gig > 0) d *= 1.35;
        if (a.raiva > 0) d *= 1 - 0.1 * (a.rn || 0);
        if (a !== t && a.team === t.team && t.type === "f") d *= 0.5;
      }
    }
    if (tem(t, "casca") && t.hp > t.maxHp * 0.7) d *= 0.93;
    {
      const a = src?.owner || src;
      if (a?.fur > 0) d *= 1.12;
      if (a?.mundo) d *= 1.2;
      else if (a?.dim) d *= 0.7;
      if (t.fur > 0) d *= 0.9;
      if (tem(a, "sangue") && a.hp < a.maxHp * 0.5) d *= 1.1;
      d *= epiK(a, "d");
      if (a?.key === "boitata" && t.burn && !o.dot) d *= 1.25;
    }
    {
      const w = src?.owner || src;
      if (this.o.net) {
        if (w && !w.human && t.human) d *= w.boss ? 0.5 : 0.6;
      } else if (w && !w.human && this.hu && this.o.dif != null && t.type === "f" && t.team === this.hu.team && w.team !== t.team) d *= this.dc.dmg * (w.boss ? 0.75 : 1);
      if (t.boss && o.sup) d *= 1.25;
      if (w?.godD && w.team !== t.team) d = 999999;
    }
    if (o.seco) d = o.seco;
    d = reiDano(this, t, d, src, o);
    if (src?.mald > 0 || src?.owner?.mald > 0) d *= 0.85;
    if (src && src.type === "f" && src.key === "mago" && !o.sup && !o.dot && t.type === "f" && t.team !== src.team) {
      t.mald = 3;
      if (!t.boss) {
        t.slow = Math.max(t.slowT > 0 ? t.slow : 0, 0.25);
        t.slowT = Math.max(t.slowT, 1.5);
      }
      t.burn = { t: 2.4, n: 0.4, d: src.h.atk.dmg * 0.022 * this.mul(src), src };
    }
    d = Math.round(d);
    t.hp -= d;
    {
      const a = src?.owner || src;
      if (a?.key === "saci" && a !== t && !o.dot && !o.sup && t.type === "f") {
        a.trav = (a.trav || 0) + 1;
        if (a.trav >= 6) {
          a.trav = 0;
          a.ammo = Math.min(3, a.ammo + 1);
        }
      }
    }
    {
      const a = src?.owner || src;
      if (a?.key === "avesso" && a !== t && !o.dot && !o.sup && t.type === "f" && d < 99999) {
        const m = d * 0.5;
        if (!t.corte || m >= t.corte.d) t.corte = { n: 1, d: m, src: a };
        t.slow = Math.max(t.slowT > 0 ? t.slow : 0, 0.3);
        t.slowT = Math.max(t.slowT, 2);
      }
    }
    if (t.type === "f") {
      t.combat = 0;
      if (!o.dot) t.reveal = Math.max(t.reveal, 0.9);
      t.st.taken += d;
      if (t.key === "adapta" && !o.sup && !(t.tot > 0)) {
        const w = src?.owner || src;
        if (w?.type === "f" && w.team !== t.team) {
          const l = this.adEst(t).dano;
          l[w.id] = (l[w.id] || 0) + Math.min(d, t.hp + d);
        }
        if (w && w !== t && w.team !== t.team) t.sc = Math.min(1, t.sc + 0.4 * d / (t.h.superCost * CARGA * t.lm));
      }
      if (src && tem(src.owner || src, "olho")) t.reveal = Math.max(t.reveal, 3);
      if (ex(t, 1, "boitata") && !o.dot && !o.pj && !o.sup) {
        const a = src?.owner || src;
        if (a?.type === "f" && a.team !== t.team && hyp6(a.x - t.x, a.y - t.y) < 2.6) a.burn = { t: 1.6, n: 0.4, d: 95 * this.mul(t), src: t };
      }
      if (o.knock && !t.boss && !(t.tot > 0) && !ex(t, 1, "mapinguari")) {
        const a = o.ka, k = o.knock * KNK[t.h.w];
        t.kx += Math.cos(a) * k;
        t.ky += Math.sin(a) * k;
      }
      if (o.stun && !imune(t)) {
        t.stun = Math.max(t.stun, (t.boss ? o.stun * 0.35 : o.stun) * ADQ[this.adNv(t, "atordoar")]);
        t.dash = t.wind = t.jet = null;
        t.q = [];
      }
      if (o.burn && !imune(t)) t.burn = { t: 1.6, n: 0.4, d: o.burn / 4, src };
      if (o.ven && !imune(t)) {
        const k = o.stack ? Math.min(o.stack, t.ven && t.ven.k ? t.ven.k + 1 : 1) : 0;
        t.ven = { t: 3, n: t.ven ? t.ven.n : 0.6, d: o.ven / 5 * (k || 1), src, k };
        if (o.stack) {
          t.slow = Math.max(t.slowT > 0 ? t.slow : 0, 0.15);
          t.slowT = Math.max(t.slowT, 3);
        }
      }
    }
    this.ev.push({ e: "hit", x: t.x, y: t.y, d, id: t.id, src: src?.id, tt: t.type, dot: o.dot });
    const own = src?.owner || src;
    if (own && own.type === "f" && t.type !== "c" && (t.team !== own.team || own === t)) {
      own.st.dmg += d;
      if (!o.sup) {
        if (own.ex & 4 && own.sc >= 1) own.fu = Math.min(1, (own.fu || 0) + d / (own.h.superCost * CARGA * own.lm) * (t.type === "f" ? 1 : 0.4));
        own.sc = Math.min(1, own.sc + (own.mald > 0 ? 0.5 : 1) * kitCarga(own) * (tem(own, "brava") ? 1.07 : 1) * epiK(own, "u") * d / (own.h.superCost * CARGA * own.lm) * (this.moon ? 2 : 1) * (t.type === "f" ? 1 : 0.4));
      }
    }
    if (t.type === "f" && t.hp > 0) {
      if (tem(t, "ligeiro")) t.lig = 1.6;
      if (tem(t, "reza") && t.hp < t.maxHp * 0.35 && !(t.rez > 0)) {
        t.rez = 40;
        t.rzT = 3;
        this.ev.push({ e: "reza", x: t.x, y: t.y, id: t.id });
      }
    }
    if (t.hp <= 0) this.kill(t, own);
  }
  // Adaptador: a roda gira sozinha. A cada 20 golpes levados, sobe um nível contra tudo que o feriu nesse meio tempo.
  // Quatro níveis (20%, 40%, 60% e 75% a menos de dano). O quarto é permanente: fica mesmo depois de cair
  adEst(f) {
    return f.ad ||= { m: {}, vel: 0, forca: {}, n: 0, lote: {}, cd: 0, dano: {} };
  }
  adNv(f, k) {
    return f.key === "adapta" && f.ad ? f.ad.m[k] || 0 : 0;
  }
  adCiclo(f) {
    const a = this.adEst(f), l = Object.entries(a.lote);
    a.n = 0;
    a.lote = {};
    f.ml = 0;
    let top = 0;
    for (const [k, hero] of l) {
      const max = k === "zona" ? 2 : 4, n2 = Math.min(max, (a.m[k] || 0) + 1);
      if (n2 === a.m[k]) continue;
      a.m[k] = n2;
      top = Math.max(top, n2);
      if (n2 === 3 && hero) {
        const h = HEROES[hero];
        if (h && (h.speed > 3.6 || h.atk.range > 4)) a.vel = 1;
        else a.forca[hero] = 1;
      }
    }
    if (!top) return false;
    f.ux = Math.max(f.ux || 0, top);
    this.ev.push({ e: "placa", id: f.id, x: f.x, y: f.y, n: top, ad: 1 });
    return true;
  }
  adapta(t, d, src, o) {
    const a = this.adEst(t), w = src?.owner || src;
    if (!w && !o.zona) return d;
    if (w && (w === t || w.team === t.team)) return d;
    const hero = w ? w.h?.form || w.key || w.type : null, el = o.el || (o.burn ? "fogo" : o.ven ? "veneno" : null), k = !w ? "zona" : o.dot && el ? el : hero + (o.sup ? "s" : "a");
    let q = ADQ[a.m[k] || 0];
    if (t.tot > 0) q = Math.min(q, 0.25);
    if (t.lama) {
      q *= 0.75;
      if (!o.dot && d * q > t.maxHp * 0.18) {
        t.lama = null;
        this.ev.push({ e: "lama", id: t.id, x: t.x, y: t.y, fim: 1 });
      }
    }
    if (w) {
      t.dv = Math.min(1, (t.dv || 0) + d * (0.5 + 0.5 * q) / (t.maxHp * 0.5));
      t.nu = Math.floor(t.dv * 99);
    }
    a.lote[k] = hero;
    if (o.stun) a.lote.atordoar = null;
    a.n += o.dot || !w ? 0.25 : 1;
    t.ml = Math.min(19, a.n | 0);
    if (a.n >= 20) this.adCiclo(t);
    return d * q;
  }
  // Refazer (tecla Tab): sacrifica a adaptação mais fraca e cura 30% da vida
  adaptar(f, livre2) {
    if (f.key !== "adapta" || !f.alive || f.stun > 0 && !livre2 || f.eng || f.cas || f.air) return false;
    const a = this.adEst(f);
    if (livre2) return this.adCiclo(f);
    if (a.cd > this.time || f.hp >= f.maxHp) return false;
    const l = Object.entries(a.m).filter(([, n2]) => n2 > 0).sort((x, y) => x[1] - y[1]);
    if (!l.length) return false;
    delete a.m[l[0][0]];
    a.cd = this.time + 8;
    f.ux = Math.max(0, ...Object.values(a.m));
    f.burn = f.ven = null;
    this.heal(f, f.maxHp * 0.3, f);
    this.ev.push({ e: "placa", id: f.id, x: f.x, y: f.y, n: 0, ad: 1 });
    return true;
  }
  // Estouro: carrega, gasta todas as adaptações e devolve a cada um 100% do dano que ele causou
  devolve(f) {
    if (f.s3 > 0 || f.nu < 20 || !f.alive || f.est || f.stun > 0 || f.leap || f.dash || f.charm || f.jet || f.wind || f.eng || f.cas || f.air) return false;
    const a = this.adEst(f);
    if (!Object.keys(a.dano).length) return false;
    f.s3 = 6;
    f.est = { t: 0.9 };
    f.combat = 0;
    f.reveal = 1.2;
    this.ev.push({ e: "barroboom", id: f.id, x: f.x, y: f.y });
    return true;
  }
  adEstoura(f) {
    const a = this.adEst(f), l = a.dano;
    a.dano = {};
    a.m = adFixas(a.m);
    a.lote = {};
    a.n = 0;
    a.forca = {};
    a.vel = 0;
    f.est = null;
    f.ux = Object.keys(a.m).length ? 4 : 0;
    f.ml = 0;
    f.dv = 0;
    f.nu = 0;
    f.reveal = 1;
    this.ev.push({ e: "barroboom", id: f.id, x: f.x, y: f.y, fim: 1 });
    this.ev.push({ e: "tru", id: f.id, x: f.x, y: f.y, k: "devolve" });
    for (const g of this.fs) {
      const v = Math.round(l[g.id] || 0);
      if (!v || !g.alive || g.team === f.team) continue;
      this.ev.push({ e: "barroboom", id: g.id, x: g.x, y: g.y, alvo: 1 });
      this.hurt(g, v, f, { sup: true, seco: v });
    }
  }
  heal(t, d, src) {
    if (!t.alive || t.hp >= t.maxHp || t.boss) return;
    if (tem(t, "mel")) d *= 1.1;
    {
      const l = src?.h && this.lua(src);
      if (l?.c) d *= l.c;
    }
    d = Math.min(Math.round(d), t.maxHp - t.hp);
    t.hp += d;
    if (src && src !== t) {
      src.st.heal += d;
      if (src.h?.superCost && src.sc < 1 && d > 40) src.sc = Math.min(1, src.sc + d * 0.45 / (src.h.superCost * CARGA * (src.lm || 1)));
    }
    if (d > 5) this.ev.push({ e: "heal", x: t.x, y: t.y, d: Math.round(d), id: t.id });
  }
  // Mortalha: Recarnados Mortos. Arranca partes do corpo e monta até seis soldados magos; a vida se divide igual entre os corpos; o original mantém o dano inteiro e cada soldado bate com uma parte
  meus(f) {
    return this.totems.filter((t) => t.rm && t.owner === f && t.alive);
  }
  reparte(f, n2) {
    const o = f.ncor || 1;
    if (n2 === o) return;
    f.maxHp = Math.max(1, f.maxHp * o / n2);
    f.hp = Math.min(f.hp, f.maxHp);
    f.ncor = n2;
    f.nu = n2 - 1;
  }
  recarna(f) {
    const tem3 = this.meus(f), novos = Math.min(2, 6 - tem3.length);
    if (novos <= 0) return false;
    const n2 = 1 + tem3.length + novos, cada = (f.hp + tem3.reduce((s, t) => s + Math.max(0, t.hp), 0)) / n2;
    this.reparte(f, n2);
    const v = Math.max(1, Math.round(Math.min(cada, f.maxHp)));
    for (const t of tem3) {
      t.maxHp = f.maxHp;
      t.hp = v;
    }
    for (let i = 0; i < novos; i++) {
      const a = f.ang + (i ? -1.9 : 1.9), [x, y] = this.free(clamp(f.x + Math.cos(a) * 1.5, 0.6, this.W - 0.6), clamp(f.y + Math.sin(a) * 1.5, 0.6, this.H - 0.6));
      this.totems.push({ id: UID++, type: "t", mk: 1, rm: 1, team: f.team, owner: f, x, y, r: 0.4, hp: v, maxHp: f.maxHp, alive: true, cd: 0.6 + i * 0.3, ang: f.ang, vx: 0, vy: 0 });
      this.ev.push({ e: "osso", id: f.id, x, y, sai: 1 });
    }
    f.hp = v;
    return true;
  }
  // os ossos voltam como bumerangue e batem em quem estiver no caminho
  ossoVolta(f, x, y) {
    (this.oss ||= []).push({ f, x, y, t: 0, hit: /* @__PURE__ */ new Set() });
    this.ev.push({ e: "osso", id: f.id, x, y });
  }
  // tocar: todos os ossos voltam de uma vez. Segurar e escolher um soldado: troca de lugar com ele
  retorna(f, c) {
    if (f.key === "mago") {
      if (!f.rp || !f.alive || f.stun > 0 || f.eng || f.cas || f.air) return false;
      return this.volta(f, c && c.a != null ? "vai" : "vem");
    }
    if (f.s3 > 0 || !f.alive || f.stun > 0 || f.eng || f.cas || f.air || f.leap || f.dash || f.charm || f.boca) return false;
    const l = this.meus(f);
    if (!l.length) return false;
    if (c && c.a != null) {
      let b = null, bd = 9;
      for (const t of l) {
        const d = Math.atan2(t.y - f.y, t.x - f.x) - c.a, q = Math.abs(Math.atan2(Math.sin(d), Math.cos(d)));
        if (q < bd) {
          bd = q;
          b = t;
        }
      }
      if (!b) return false;
      const x = f.x, y = f.y;
      f.x = f.px = b.x;
      f.y = f.py = b.y;
      b.x = x;
      b.y = y;
      f.wind = null;
      f.kx = f.ky = 0;
      f.tp = ((f.tp || 0) + 1) % 1e6;
      f.s3 = 3;
      f.ai.path = null;
      this.ev.push({ e: "troca", id: f.id, x, y, lx: f.x, ly: f.y });
    } else {
      let hp = f.hp;
      for (const t of l) {
        hp += Math.max(0, t.hp);
        t.alive = false;
        this.ossoVolta(f, t.x, t.y);
      }
      this.reparte(f, 1);
      f.hp = Math.round(Math.min(f.maxHp, hp));
      f.s3 = 6;
    }
    return true;
  }
  desmancha(f) {
    for (const t of this.meus(f)) {
      t.alive = false;
      this.ev.push({ e: "fade", x: t.x, y: t.y, art: "lua" });
    }
    this.reparte(f, 1);
    if (this.oss) this.oss = this.oss.filter((o) => o.f !== f);
  }
  recarnados(dt) {
    if (this.oss?.length) this.oss = this.oss.filter((o) => {
      const f = o.f;
      o.t += dt;
      if (!f.alive || o.t > 4) return false;
      const dx = f.x - o.x, dy = f.y - o.y, d = hyp6(dx, dy), v = 11 * dt;
      if (d <= Math.max(0.5, v)) return false;
      o.x += dx / d * v;
      o.y += dy / d * v;
      for (const e of this.foes(f.team)) if (!o.hit.has(e.id) && hyp6(e.x - o.x, e.y - o.y) < 0.9 + e.r) {
        o.hit.add(e.id);
        this.hurt(e, f.h.atk.dmg * 0.5 * this.mul(f), f, { sup: true, knock: 3, ka: Math.atan2(dy, dx) });
      }
      return true;
    });
    const vez = /* @__PURE__ */ new Map();
    for (const t of this.totems) {
      if (!t.rm || !t.alive) continue;
      const f = t.owner;
      if (!f.alive || f.key !== "mago") {
        t.alive = false;
        f.ncor = 1;
        this.ev.push({ e: "fade", x: t.x, y: t.y, art: "lua" });
        continue;
      }
      const i = vez.get(f) || 0;
      vez.set(f, i + 1);
      t.cd -= dt;
      let b = null, bd = 7.2;
      for (const e of this.foes(t.team, 1)) {
        const d2 = hyp6(e.x - t.x, e.y - t.y);
        if (d2 < bd && this.visible(e, t.team) && this.los(t.x, t.y, e.x, e.y)) {
          bd = d2;
          b = e;
        }
      }
      const a = f.ang + Math.PI * (0.5 + i * 0.37) * (i % 2 ? -1 : 1), qx = f.x + Math.cos(a) * 1.6, qy = f.y + Math.sin(a) * 1.6, d = hyp6(qx - t.x, qy - t.y), longe = hyp6(f.x - t.x, f.y - t.y);
      if (d > 0.35 && (!b || longe > 3.2)) {
        const v = Math.min(d, f.h.speed * SPD * 1.15 * dt), nx = t.x + (qx - t.x) / d * v, ny = t.y + (qy - t.y) / d * v;
        if (!this.wall(nx, t.y)) t.x = nx;
        if (!this.wall(t.x, ny)) t.y = ny;
        t.ang = Math.atan2(qy - t.y, qx - t.x);
      }
      if (b) {
        t.ang = Math.atan2(b.y - t.y, b.x - t.x);
        if (t.cd <= 0) {
          t.cd = f.h.reload;
          const k = f.h.atk;
          this.shot(t, t.ang, { speed: k.speed, range: k.range, dmg: k.dmg * this.mul(f) / (f.ncor || 1), r: k.r, art: k.art });
          this.ev.push({ e: "rmt", x: t.x, y: t.y, tid: t.id });
        }
      } else if (d <= 0.35) t.ang = f.ang;
    }
    for (const f of this.fs) if (f.key === "mago") f.nu = f.rp ? 1 : 0;
  }
  // Necromancia: o aliado caído levanta como zumbi a serviço da Mortalha
  necro(t) {
    const m = this.fs.find((g) => g !== t && g.alive && g.key === "mago" && g.team === t.team && tem(g, "epico"));
    if (!m || this.totems.some((z) => z.zb && z.alive && z.de === t)) return;
    const hp = Math.round(t.maxHp * 0.35);
    this.totems.push({ id: UID++, type: "t", mk: 1, zb: 1, de: t, hk: t.key, sk: t.skin || 0, team: m.team, owner: m, x: t.x, y: t.y, r: t.r, hp, maxHp: hp, alive: true, life: 10, cd: 0.5, pc: 0, path: null, ang: t.ang, vx: 0, vy: 0 });
    this.ev.push({ e: "osso", id: m.id, x: t.x, y: t.y, sai: 1 });
  }
  // corre no inimigo que dá para derrubar primeiro (perto e machucado), contorna parede, adianta a mira no alvo e morde; ao cair ou acabar o tempo, estoura
  zumbis(dt) {
    for (const z of this.totems) {
      if (!z.zb || !z.alive) continue;
      z.life -= dt;
      z.cd -= dt;
      z.pc -= dt;
      if (z.life <= 0) {
        this.zumbiEstoura(z);
        continue;
      }
      let b = null, bs = 1e9;
      for (const e of this.foes(z.team, 1)) {
        if (!this.visible(e, z.team)) continue;
        const d2 = hyp6(e.x - z.x, e.y - z.y), s = d2 + (e.type === "f" ? 4 * e.hp / e.maxHp : 6) - (e === z.tg ? 0.8 : 0);
        if (s < bs) {
          bs = s;
          b = e;
        }
      }
      z.tg = b;
      const q = b || z.owner, d = hyp6(q.x - z.x, q.y - z.y);
      if (!b && d < 1.8) continue;
      const vel = (HEROES[z.hk]?.speed || 3) * SPD * 1.15;
      let gx = q.x, gy = q.y;
      if (b && b.px != null) {
        const k = Math.min(0.45, d / vel);
        gx += (b.x - b.px) * 30 * k;
        gy += (b.y - b.py) * 30 * k;
        if (this.wall(gx, gy)) {
          gx = q.x;
          gy = q.y;
        }
      }
      if (!this.los(z.x, z.y, gx, gy, true)) {
        if (z.pc <= 0) {
          z.pc = 0.25;
          z.path = this.field(q.x, q.y, z.x, z.y);
        }
        const p = z.path;
        if (p?.length) {
          while (p.length > 1 && hyp6(p[0][0] - z.x, p[0][1] - z.y) < 0.4) p.shift();
          [gx, gy] = p[0];
        }
      }
      const dx = gx - z.x, dy = gy - z.y, l = hyp6(dx, dy) || 1, perto = b ? z.r + b.r + 0.35 : 1.6;
      z.ang = Math.atan2(dy, dx);
      if (d > perto) {
        const v = Math.min(l, vel * dt), nx = z.x + dx / l * v, ny = z.y + dy / l * v;
        if (!this.solid(nx, z.y)) z.x = nx;
        if (!this.solid(z.x, ny)) z.y = ny;
      } else if (b && z.cd <= 0) {
        z.cd = 0.8;
        z.ang = Math.atan2(b.y - z.y, b.x - z.x);
        this.ev.push({ e: "rmt", x: z.x, y: z.y, tid: z.id });
        this.hurt(b, z.owner.h.atk.dmg * 0.2 * this.mul(z.owner), z.owner, { sup: true, knock: 1, ka: z.ang });
      }
    }
  }
  // estouro igual ao do especial, mais fraco e menor
  zumbiEstoura(z) {
    if (!z.alive) return;
    z.alive = false;
    z.hp = 0;
    const m = z.owner, s = m.h.sup, r = s.r * 0.65, d = s.dmg * 0.45 * this.mul(m);
    this.ev.push({ e: "boom", x: z.x, y: z.y, r, c: "quake" });
    this.ev.push({ e: "roar", x: z.x, y: z.y, r });
    for (const t of [...this.foes(z.team)]) if (t !== z && hyp6(t.x - z.x, t.y - z.y) < r + t.r) this.hurt(t, d, m, { sup: true, knock: 4, ka: Math.atan2(t.y - z.y, t.x - z.x) });
  }
  // o especial deixa o corpo do mago parado, com três esqueletos, e solta o ceifador
  ceifa(f) {
    f.sc = 0;
    f.st.sup = (f.st.sup || 0) + 1;
    {
      const T = RPT * (f.h.tb?.tt || 1);
      f.rp = { t: T, T, x: f.x, y: f.y, hp: f.hp, h: f.h, l: RPR * (f.h.tb?.tl || 1) };
    }
    f.h = ceifador(f.h);
    f.nu = 1;
    f.wind = null;
    f.inv = Math.max(f.inv || 0, 0.6);
    f.combat = 0;
    f.reveal = 1.2;
    this.totems.push({ id: UID++, type: "t", mk: 1, cp: 1, team: f.team, owner: f, x: f.x, y: f.y, r: 0.45, hp: f.maxHp, maxHp: f.maxHp, alive: true, ang: f.ang, cd: 0, vx: 0, vy: 0 });
    for (let i = 0; i < 3; i++) {
      const a = i * TAU / 3 + 0.5, [x, y] = this.free(clamp(f.x + Math.cos(a) * 1.4, 0.6, this.W - 0.6), clamp(f.y + Math.sin(a) * 1.4, 0.6, this.H - 0.6)), hp = Math.round(f.maxHp * 0.2);
      this.totems.push({ id: UID++, type: "t", mk: 1, gu: 1, team: f.team, owner: f, x, y, r: 0.4, hp, maxHp: hp, alive: true, cd: 0.5 + i * 0.3, ang: a, vx: 0, vy: 0 });
      this.ev.push({ e: "osso", id: f.id, x, y, sai: 1 });
    }
    this.ev.push({ e: "sup", id: f.id, key: f.key, x: f.x, y: f.y, ang: f.ang });
    return true;
  }
  // 'vem': o corpo vem até o ceifador. 'vai' e 'fim': o ceifador volta ao corpo. 'morte': volta ao corpo com a vida que o corpo tinha
  volta(f, m) {
    const r = f.rp;
    if (!r) return false;
    f.rp = null;
    f.h = r.h;
    this.vidaForma(f);
    f.nu = 0;
    f.wind = null;
    f.kx = f.ky = 0;
    const ox = f.x, oy = f.y;
    if (m !== "vem") {
      f.x = r.x;
      f.y = r.y;
    }
    [f.x, f.y] = this.solid(f.x, f.y) ? this.free(f.x, f.y) : [f.x, f.y];
    f.px = f.x;
    f.py = f.y;
    f.tp = ((f.tp || 0) + 1) % 1e6;
    f.s3 = 1;
    if (f.ai) f.ai.path = null;
    if (m === "morte") {
      f.hp = Math.round(Math.max(r.hp, f.maxHp * 0.25));
      f.inv = Math.max(f.inv || 0, 1.2);
      Object.assign(f, { burn: null, ven: null, corte: null, kazo: null, stun: 0, slowT: 0 });
    }
    for (const t of this.totems) if ((t.cp || t.gu) && t.owner === f && t.alive) {
      t.alive = false;
      this.ossoVolta(f, t.x, t.y);
    }
    this.ev.push({ e: "troca", id: f.id, x: ox, y: oy, lx: f.x, ly: f.y });
    return true;
  }
  // vida e tempo na transformação (painel de buff): a vida cresce ao transformar e volta ao normal depois, na mesma proporção
  vidaForma(f) {
    if (f.type !== "f" || f.boss) return;
    const p = HEROES[f.key]?.form, m = f.rp ? f.rp.h.tb?.th || 1 : p ? HEROES[p].tb?.th || 1 : 1, v = f.tv || 1;
    if (m !== v) {
      f.maxHp *= m / v;
      f.hp *= m / v;
      f.tv = m;
    }
    const k = p ? f.key : null;
    if (k !== f.tk) {
      f.tk = k;
      if (k && f.form > 0 && f.form < 1e5) f.form *= HEROES[p].tb?.tt || 1;
    }
  }
  // Pentagrama: inimigo em cima leva 1,5x de dano (e, como o especial enche pelo dano, quem bate enche 1,5x mais rápido)
  penta(t) {
    return this.fs.some((m) => m.pen && m.team !== t.team && hyp6(t.x - m.pen.x, t.y - m.pen.y) <= PENR + t.r * 0.5);
  }
  ceifadores(dt) {
    for (const f of this.fs) {
      if (f.key !== "mago") continue;
      if (f.pen) {
        const q = f.pen;
        q.t -= dt;
        if (q.t <= 0 || !f.alive) f.pen = null;
        else if (f.sc < 1) {
          const d2 = Math.min(f.maxHp * PEND * dt, f.hp - f.maxHp * PENM);
          if (d2 > 0) {
            f.hp -= d2;
            f.combat = 0;
            f.sc = Math.min(1, f.sc + PENU * dt * d2 / (f.maxHp * PEND * dt));
          }
        }
      }
      const r = f.rp;
      if (!r || r.net) continue;
      if (!f.alive) {
        this.volta(f, "fim");
        continue;
      }
      r.t -= dt;
      const d = hyp6(f.x - r.x, f.y - r.y);
      const L2 = r.l || RPR;
      if (d > L2) {
        f.x = r.x + (f.x - r.x) / d * L2;
        f.y = r.y + (f.y - r.y) / d * L2;
      }
      if (r.t <= 0) this.volta(f, "fim");
    }
    for (const t of this.totems) {
      if (!t.gu || !t.alive) continue;
      const f = t.owner;
      t.cd -= dt;
      const k = f.rp?.h.atk;
      if (!k) continue;
      let b = null, bd = 7;
      for (const e of this.foes(t.team, 1)) {
        const d = hyp6(e.x - t.x, e.y - t.y);
        if (d < bd && this.visible(e, t.team) && this.los(t.x, t.y, e.x, e.y)) {
          bd = d;
          b = e;
        }
      }
      if (b) {
        t.ang = Math.atan2(b.y - t.y, b.x - t.x);
        if (t.cd <= 0) {
          t.cd = f.rp.h.reload;
          this.shot(t, t.ang, { speed: k.speed, range: k.range, dmg: k.dmg * this.mul(f) * 0.2, r: k.r, art: k.art });
          this.ev.push({ e: "rmt", x: t.x, y: t.y, tid: t.id });
        }
      }
    }
  }
  kill(t, by) {
    if (t.gu) {
      if (!t.alive) return;
      t.alive = false;
      t.hp = 0;
      this.ev.push({ e: "ko", x: t.x, y: t.y, id: t.id, by: by?.id, tt: "t", team: t.team });
      return;
    }
    if (t.zb) {
      if (!t.alive) return;
      this.ev.push({ e: "ko", x: t.x, y: t.y, id: t.id, by: by?.id, tt: "t", team: t.team });
      this.zumbiEstoura(t);
      return;
    }
    if (t.rm) {
      if (!t.alive) return;
      t.alive = false;
      t.hp = 0;
      this.ev.push({ e: "ko", x: t.x, y: t.y, id: t.id, by: by?.id, tt: "t", team: t.team });
      const f = t.owner;
      if (f.alive) {
        this.reparte(f, this.meus(f).length + 1);
        this.ossoVolta(f, t.x, t.y);
      }
      return;
    }
    if (t.key === "adapta") {
      t.ad = null;
      t.est = null;
      t.ux = 0;
      t.ml = 0;
    }
    if (reiQueda(this, t, by)) return;
    if (t.key === "mago" && t.type === "f") {
      if (t.rp) {
        this.volta(t, "morte");
        return;
      }
      if (t.sc >= 1) {
        this.renasce(t);
        return;
      }
    }
    if (t.ncor > 1) this.desmancha(t);
    if (t.merg) this.emerge(t, false);
    t.arr = null;
    t.alive = false;
    t.hp = 0;
    if (t.boca) {
      const v = t.boca.v;
      if (v.eng === t.boca) {
        v.eng = null;
        v.stun = 0;
        v.inv = Math.max(v.inv || 0, 0.5);
        const [x, y] = this.free(t.x, t.y);
        v.x = v.px = x;
        v.y = v.py = y;
      }
      t.boca = null;
    }
    if (t.dim && t.dim !== t.mundo) t.dim = null;
    if (t.cas === 1) {
      this.estoura(t);
      return;
    }
    this.ev.push({ e: "ko", x: t.x, y: t.y, id: t.id, by: by?.id, tt: t.type, team: t.team });
    domKill(this, t, by);
    kitAbate(this, t, by);
    if (t.type === "c") {
      if (this.M.sob) {
        const w = by?.owner || by;
        if (w?.type === "f" && w.team >= 0 && this.r() < NEV.TK) this.ev.push({ e: "token", x: t.x, y: t.y, id: w.id, tm: w.team });
        this.drop("amuleto", t.x, t.y, 1);
        if (this.r() < 0.2) this.drop("caju", t.x + 0.6, t.y, 1);
      } else if (this.r() < 0.5) this.drop("caju", t.x, t.y, 1);
      return;
    }
    if (t.type !== "f") return;
    this.necro(t);
    t.st.d++;
    if (by && by !== t && by.type === "f" && by.team !== t.team) {
      by.st.k++;
      if (by.form > 0 && by.form < 99 && by.alive) {
        by.form = Math.min(20, by.form + 4);
      }
    }
    if (by && by !== t && by.h?.fera && by.alive && by.team === t.team) this.heal(by, by.maxHp * 0.4, by);
    if ((this.mode === "rabo" || this.mode === "duelo") && by && by.team !== t.team) this.score[1 - t.team]++;
    if (t.boss) {
      t.resp = 999;
      return this.end(0);
    }
    if (t.fu) t.fu *= 0.5;
    t.fur = 0;
    if (this.mode === "chefe") {
      this.lives--;
      if (this.lives <= 0) return this.end(1);
    }
    for (const g of this.fs) if (g !== t && g !== by && g.alive && g.raiva > 0 && g.team === t.team) this.heal(g, g.maxHp * 0.25, g);
    if (t.cas) {
      t.cas.alive = false;
      t.cas.ok = true;
      t.cas = null;
    }
    clr(t);
    t.rez = 0;
    Object.assign(t, { corte: null, faca: 0, charm: null, conf: 0, jet: null, armor: 0, dance: 0, dash: null, whirl: 0, leap: null, burn: null, ven: null, q: [], wind: null, stun: 0, slowT: 0, haste: 0, kx: 0, ky: 0 });
    if (t.carry) {
      this.drop("luz", t.x, t.y, t.carry);
      t.carry = 0;
    }
    if (this.M.sob) {
      this.drop("amuleto", t.x, t.y, Math.min(6, 1 + Math.ceil(t.power * 0.6)));
      if (this.fs.some((f) => f.alive && f.team === t.team)) {
        t.resp = 12;
        t.power = Math.floor(t.power / 2);
        t.maxHp = t.hpBase * (1 + 0.1 * t.power);
        t.tv = 1;
      } else {
        const p = this.vivos() + 1;
        for (const f of this.fs) if (f.team === t.team) {
          f.place = p;
          f.resp = 999;
        }
        this.ev.push({ e: "fora", team: t.team });
      }
    } else t.resp = t.dummy ? 1.6 : this.mode === "duelo" ? 2.5 : t.human ? 3 : 4.5;
  }
  // equipes ainda de pé
  vivos() {
    return new Set(this.fs.filter((f) => f.alive).map((f) => f.team)).size;
  }
  nid() {
    return UID++;
  }
  drop(k, x, y, n2) {
    for (let i = 0; i < n2; i++) {
      const a = this.r() * TAU, d = n2 > 1 ? 0.5 + this.r() * 1.1 : 0.1;
      let X3 = clamp(x + Math.cos(a) * d, 0.5, this.W - 0.5), Y = clamp(y + Math.sin(a) * d, 0.5, this.H - 0.5);
      if (this.solid(X3, Y)) {
        X3 = x;
        Y = y;
      }
      this.items.push({ id: UID++, k, x: X3, y: Y, fx: x, fy: y, age: 0 });
    }
  }
  brk(x, y, r) {
    for (let j = Math.floor(y - r); j <= y + r; j++) for (let i = Math.floor(x - r); i <= x + r; i++) {
      if (i < 0 || j < 0 || i >= this.W || j >= this.H) continue;
      const k = j * this.W + i, t = this.t[k];
      if ((t === 1 || t === 2 || t === 4) && hyp6(clamp(x, i, i + 1) - x, clamp(y, j, j + 1) - y) < r) {
        this.t[k] = 0;
        this.ev.push({ e: "brk", i, j, t });
      }
    }
  }
  // ---------- ataques ----------
  shot(f, ang, s, o = {}) {
    const x = f.x + Math.cos(ang) * 0.45, y = f.y + Math.sin(ang) * 0.45;
    this.ps.push({ id: UID++, x: this.wall(x, y) ? f.x : x, y: this.wall(x, y) ? f.y : y, px: f.x, py: f.y, vx: Math.cos(ang) * s.speed * PSP, vy: Math.sin(ang) * s.speed * PSP, r: s.r * (f.boss ? 1.7 : 1), left: s.range, range: s.range, go: 0, team: f.team, src: f, dmg: s.dmg * this.mul(f), art: s.art, bounce: s.bounce || 0, pierce: s.pierce, boomer: s.boomer, back: false, burn: s.burn ? s.burn * this.mul(f) : 0, ven: s.ven ? s.ven * this.mul(f) : 0, far: s.far, heal: s.heal ? s.heal * this.mul(f) : 0, knock: s.knock || 0, sup: o.sup, breaks: o.breaks, stun: s.stun, hit: /* @__PURE__ */ new Set(), ang });
  }
  faltam(f) {
    if (f.sc >= 1) return 0;
    const a = f.h.atk, n2 = a.kind === "seq" ? a.n : a.n ? Math.ceil(a.n * 0.6) : 1, g = (a.dmg * n2 * (f.lm || 1) + (a.burn || 0) + (a.ven || 0)) * (this.moon ? 2 : 1) / (f.h.superCost * CARGA * (f.lm || 1));
    return Math.max(1, Math.ceil((1 - f.sc) / g - 0.02));
  }
  // onde a bola fica no pé: vai para a frente até encostar na parede, nunca atravessa
  naMao(f, x, y, a) {
    const R2 = f.r + 0.42, c = Math.cos(a), n2 = Math.sin(a);
    let k = 0;
    for (let d = 0.08; d <= R2; d += 0.08) {
      const X3 = x + c * d, Y = y + n2 * d, fora = X3 < 0.6 || X3 > this.W - 0.6;
      if (!fora && (this.wall(X3 + c * 0.34, Y + n2 * 0.34) || this.wall(X3 - n2 * 0.26, Y + c * 0.26) || this.wall(X3 + n2 * 0.26, Y - c * 0.26))) break;
      k = d;
    }
    return [x + c * k, y + n2 * k];
  }
  // tira a bola de dentro dos blocos e faz quicar
  livra(b) {
    const r = 0.44;
    if (this.wall(b.x, b.y) && b.x > 0 && b.x < this.W && b.y > 0 && b.y < this.H) {
      const [X3, Y] = this.livre(b.x, b.y);
      b.x = X3;
      b.y = Y;
      b.vx *= -0.3;
      b.vy *= -0.3;
      return;
    }
    for (let z = 0; z < 2; z++) for (let j = Math.floor(b.y - r); j <= Math.floor(b.y + r); j++) for (let i = Math.floor(b.x - r); i <= Math.floor(b.x + r); i++) {
      if (i < 0 || j < 0 || i >= this.W || j >= this.H) continue;
      const t = this.t[j * this.W + i];
      if (t !== 1 && t !== 2) continue;
      const dx = b.x - clamp(b.x, i, i + 1), dy = b.y - clamp(b.y, j, j + 1), d = hyp6(dx, dy);
      if (d >= r || d < 1e-6) continue;
      const ux = dx / d, uy = dy / d;
      b.x += ux * (r - d);
      b.y += uy * (r - d);
      const v = b.vx * ux + b.vy * uy;
      if (v < 0) {
        b.vx -= ux * v * 1.75;
        b.vy -= uy * v * 1.75;
        if (v < -4) this.ev.push({ e: "bnc", x: b.x, y: b.y });
      }
    }
  }
  // o quadrado livre mais perto em que dá para andar
  livre(x, y) {
    let m = null, md = 1e9;
    for (let j = Math.floor(y) - 4; j <= y + 4; j++) for (let i = Math.floor(x) - 4; i <= x + 4; i++) {
      if (i < 0 || j < 0 || i >= this.W || j >= this.H) continue;
      const t = this.t[j * this.W + i];
      if (t && t !== 4) continue;
      const d = hyp6(i + 0.5 - x, j + 0.5 - y);
      if (d < md) {
        md = d;
        m = [i + 0.5, j + 0.5];
      }
    }
    return m || [this.W / 2, this.H / 2];
  }
  // a bola inteira passa daqui até ali?
  passa(x0, y0, x1, y1) {
    const d = hyp6(x1 - x0, y1 - y0) || 1, nx = -(y1 - y0) / d * 0.46, ny = (x1 - x0) / d * 0.46;
    for (let k = 0.4; k < d; k += 0.25) {
      const x = x0 + (x1 - x0) * k / d, y = y0 + (y1 - y0) * k / d;
      if (x > 0.6 && x < this.W - 0.6 && (this.wall(x + nx, y + ny) || this.wall(x - nx, y - ny))) return false;
    }
    return true;
  }
  // com a bola no pé, atacar chuta (gasta um ataque) e o especial vira bomba (gasta o especial)
  chuta(f, ang, v) {
    const b = this.ball;
    this.solta(f);
    f.ang = ang;
    f.face = 0.5;
    f.reveal = Math.max(f.reveal, 0.7);
    f.combat = 0;
    f.inv = 0;
    f.shootT = 0.35;
    b.vx = Math.cos(ang) * v;
    b.vy = Math.sin(ang) * v;
    b.last = f;
    b.nt = 0.4;
    b.ult = f;
    this.ev.push({ e: "kick", x: b.x, y: b.y, v, id: f.id });
    return true;
  }
  solta(f) {
    const b = this.ball;
    if (b?.dono !== f) return;
    b.dono = null;
    b.ult = f;
    b.nt = 0.5;
    b.vx = (f.vx || 0) * 0.6;
    b.vy = (f.vy || 0) * 0.6;
    this.livra(b);
  }
  attack(f, ang, dist2) {
    if (f.bic) {
      if (f.bic.t < 0.25 || f.stun > 0 || f.leap || f.air || f.charm || f.eng || !f.alive) return false;
      return bicudo(this, f, ang);
    }
    if (f.h.atk.kind === "agua") {
      if (this.ball?.dono === f && !(f.shootT > 0)) return this.chuta(f, ang, CHUTE);
      if (f.merg || (f.agua ?? 1) < 0.06 || f.stun > 0 || f.leap || f.dash || f.charm || f.air || f.eng || f.arr || f.mundo?.so) return false;
      f.agua ??= 1;
      const j = f.jet;
      if (j?.agua) {
        j.t = Math.max(j.t, 0.13);
        j.ang = ang;
      } else f.jet = { t: 0.13, n: 0, e: 99, agua: 1, ang };
      f.ang = ang;
      f.face = 0.4;
      f.combat = 0;
      return true;
    }
    if (f.h.atk.one && this.ps.some((p) => p.src === f && p.boomer && !p.dead)) return false;
    if (f.mundo?.so || f.lama || f.est || f.ammo < 1 || f.shootT > 0 || f.stun > 0 || f.leap || f.dash || f.whirl > 0 || f.wind || f.jet || f.charm || f.air || f.spin || f.eng || f.boca) return false;
    if (this.ball?.dono === f) {
      f.ammo -= 1;
      return this.chuta(f, ang, CHUTE);
    }
    if (f.h.atk.kind === "corrente" && !domPodeAtk(this, f)) return false;
    const a = f.key === "lila" ? { ...f.h.atk, heal: (f.ex & 1 ? 320 : 200) * (f.pat === "epico" || f.arm === "epico" ? 2 : 1) } : f.key === "magma" ? { ...f.h.atk, burn: f.h.atk.burn * (f.ex & 1 ? 1.5 : 1) * (f.pat === "epico" || f.arm === "epico" ? 2 : 1) } : f.h.atk;
    f.ammo -= 1;
    f.shootT = Math.max(f.h.cad || 0.3, a.kind === "seq" ? a.n * a.gap + 0.05 : 0.15);
    f.ang = ang;
    f.face = 0.5;
    f.reveal = Math.max(f.reveal, 0.7);
    f.combat = 0;
    f.inv = 0;
    const bote = f.sumi > 0 || f.forte > 0 ? 2 : ex(f, 1, "adapta") && f.ux >= 3 ? 1.15 : 1;
    f.sumi = f.forte = 0;
    this.ev.push({ e: "atk", id: f.id, key: f.key, x: f.x, y: f.y, ang });
    const am = f.amb >= 0.7 ? 1.4 : 1;
    f.amb = 0;
    if (a.kind === "shot") this.shot(f, ang, am > 1 ? { ...a, dmg: a.dmg * am } : a);
    else if (a.kind === "seq") for (let i = 0; i < a.n; i++) f.q.push({ t: i * a.gap, ang, s: a });
    else if (a.kind === "spread") for (let i = 0; i < a.n; i++) this.shot(f, ang + (i / (a.n - 1) - 0.5) * a.arc, { ...a, speed: a.speed * (1 + (i * 7 % 3 - 1) * 0.05) });
    else if (a.kind === "corrente") domAtk(this, f, ang);
    else if (a.kind === "melee") {
      let g;
      if (f.key === "magma") {
        const n2 = f.cbt > 0 ? f.cb || 0 : 0;
        g = { ...a, ...COMBO[n2], n: n2 };
        f.cb = (n2 + 1) % 3;
        f.cbt = 2.5;
        this.ev.push({ e: "combo", id: f.id, n: n2, ang });
      }
      f.wind = { t: g?.wind || a.wind, ang, m: bote, ...g ? { a: g } : {} };
    } else if (a.kind === "lob") {
      const o = { T: a.T, r: a.r, dmg: a.dmg * this.mul(f), art: a.art };
      if (a.pocao) {
        f.pel = ((f.pel ?? -1) + 1) % 3;
        o.el = f.pel;
        o.art = "pocao" + f.pel;
        o.ex = f.ex;
      }
      this.lob(f, ang, clamp(dist2 ?? a.range, 1, a.range), o);
    }
    return true;
  }
  lob(f, ang, d, o) {
    const x = clamp(f.x + Math.cos(ang) * d, 0.3, this.W - 0.3), y = clamp(f.y + Math.sin(ang) * d, 0.3, this.H - 0.3);
    this.lobs.push({ id: UID++, x0: f.x, y0: f.y, x1: x, y1: y, t: 0, T: o.T * (0.65 + 0.35 * d / 8), team: f.team, src: f, ...o, T0: o.T });
  }
  super(f, ang, dist2) {
    if (f.rp) {
      return f.alive && (f.rp.T || RPT) - f.rp.t > 0.8 && f.stun <= 0 ? this.volta(f, "vai") : false;
    }
    if (f.merg) {
      if (f.merg.T - f.merg.t < 0.8) return false;
      this.emerge(f, true);
      return true;
    }
    if (f.bic || f.sc < 1 || f.mundo || f.lama || f.est || f.stun > 0 || f.leap || f.dash || f.whirl > 0 || f.jet || f.charm || f.air || f.spin || f.wind || f.eng || f.boca) return false;
    if (this.ball?.dono === f) {
      f.sc = 0;
      this.ev.push({ e: "bomba", x: f.x, y: f.y, id: f.id });
      return this.chuta(f, ang, CHUTE * 1.5);
    }
    if (f.h.sup.kind === "pacto" && !domPode(this, f)) return false;
    if (f.key === "mago" && !f.boss && f.h.sup.kind === "nova") {
      return this.ceifa(f);
    }
    const s = f.h.sup, m = this.mul(f), fz = f.ex & 4 && f.fu >= 1 && !["raiva", "uivo", "caos", "truque", "leap"].includes(s.kind) && (s.kind === "pacto" || !(f.key !== (f.h.form || f.key)));
    if (fz) {
      f.fu = 0;
      f.fur = 7;
      this.ev.push({ e: "furia", id: f.id, x: f.x, y: f.y });
    }
    f.sc = 0;
    f.st.sup = (f.st.sup || 0) + 1;
    f.ang = ang;
    f.face = 0.5;
    f.reveal = 1.2;
    f.combat = 0;
    f.inv = 0;
    this.ev.push({ e: "sup", id: f.id, key: f.key, x: f.x, y: f.y, ang });
    const d = clamp(dist2 ?? s.range, 1, s.range || 1);
    if (s.kind === "whirl") {
      f.whirl = s.T;
      if (ex(f, 1, "saci")) {
        this.ev.push({ e: "launch", x: f.x, y: f.y, r: 1.9, id: f.id });
        for (const t of this.foes(f.team, 1)) if (hyp6(t.x - f.x, t.y - f.y) < 1.9 + t.r) this.hurt(t, 170 * this.mul(f), f, { sup: true, knock: 6, ka: Math.atan2(t.y - f.y, t.x - f.x) });
      }
      f.wt = 0;
      f.wr = fz ? 1.45 : 1;
    } else if (s.kind === "dash") f.dash = { t: s.len / s.speed, vx: Math.cos(ang) * s.speed, vy: Math.sin(ang) * s.speed, dmg: s.dmg * m, knock: s.knock, stun: s.stun, breaks: s.breaks, trail: 0, hit: /* @__PURE__ */ new Set(), ang };
    else if (s.kind === "leap") {
      const [x, y] = this.free(clamp(f.x + Math.cos(ang) * d, 0.6, this.W - 0.6), clamp(f.y + Math.sin(ang) * d, 0.6, this.H - 0.6));
      f.leap = { x0: f.x, y0: f.y, x1: x, y1: y, t: 0, T: s.T };
    } else if (s.kind === "boars") for (let i = 0; i < s.n; i++) {
      const o = (i - (s.n - 1) / 2) * 1.05, k = Math.abs(i - (s.n - 1) / 2);
      const g = { ...f, x: f.x - Math.sin(ang) * o - Math.cos(ang) * 0.3 * k, y: f.y + Math.cos(ang) * o - Math.sin(ang) * 0.3 * k };
      this.shot(g, ang, { speed: s.speed, range: s.range, dmg: s.dmg, r: 0.5, knock: s.knock, stun: s.stun, pierce: true, art: "boar" }, { sup: true, breaks: true });
      this.ps.at(-1).src = f;
    }
    else if (s.kind === "lobzone") this.lob(f, ang, d, { T: s.T, r: s.zone.r, art: s.art || "jar", zone: s.zone }), f.haste = Math.max(f.haste, s.haste || 0);
    else if (s.kind === "zone") {
      if (s.flash) {
        for (const t of this.foes(f.team, 1)) if (t.type === "f" && hyp6(t.x - f.x, t.y - f.y) < s.flash.r && this.los(f.x, f.y, t.x, t.y)) this.hurt(t, 300 * m, f, { sup: true, stun: s.flash.stun });
        this.ev.push({ e: "flash", x: f.x, y: f.y, r: s.flash.r });
      }
      this.zone_(f, f.x, f.y, s.zone);
    } else if (s.kind === "charm") {
      for (const t of this.foes(f.team, 1)) if (t.type === "f" && t.inv <= 0 && !t.leap && hyp6(t.x - f.x, t.y - f.y) < s.r) {
        t.charm = { t: s.T * (t.boss ? 0.3 : 1), src: f };
        t.jet = t.wind = null;
        t.whirl = 0;
        t.q = [];
        t.reveal = s.T;
      }
      this.zone_(f, f.x, f.y, s.zone);
      this.ev.push({ e: "song", x: f.x, y: f.y, r: s.r });
    } else if (s.kind === "jet") f.jet = { t: s.T, n: 0, e: 0.5 };
    else if (s.kind === "salto") {
      const R2 = s.r * (fz ? 1.3 : 1), [x, y] = this.free(clamp(f.x + Math.cos(ang) * d, 0.6, this.W - 0.6), clamp(f.y + Math.sin(ang) * d, 0.6, this.H - 0.6));
      f.leap = { x0: f.x, y0: f.y, x1: x, y1: y, t: 0, T: s.T, s: { r: R2, dmg: s.dmg, stun: s.stun, lava: 1, zona: { ...s.zone, r: R2 } } };
    } else if (s.kind === "roar") {
      const R2 = s.r * (fz && s.lava ? 1.35 : 1);
      if (s.breaks) this.brk(f.x, f.y, R2 * 0.75);
      for (const t of this.foes(f.team)) if (hyp6(t.x - f.x, t.y - f.y) < R2 + t.r) this.hurt(t, s.dmg * m, f, { sup: true, stun: s.stun, burn: s.burn, knock: 3, ka: Math.atan2(t.y - f.y, t.x - f.x) });
      this.blast(f.x, f.y, R2, 10, f);
      f.armor = s.armor;
      this.zone_(f, f.x, f.y, s.zone);
      this.ev.push({ e: "roar", x: f.x, y: f.y, r: R2, c: s.lava ? "lava" : void 0 });
    } else if (s.kind === "totem") {
      const [x, y] = this.free(clamp(f.x + Math.cos(ang) * d, 0.6, this.W - 0.6), clamp(f.y + Math.sin(ang) * d, 0.6, this.H - 0.6));
      for (const t of this.totems) if (t.owner === f) {
        t.alive = false;
      }
      this.totems.push({ id: UID++, type: "t", team: f.team, owner: f, x, y, r: 0.45, hp: s.hp * m, maxHp: s.hp * m, alive: true, cd: 0.5, dmg: s.dmg, rate: s.rate, reach: s.reach, ang: 0, lm: f.lm, power: f.power });
    } else if (s.kind === "launch") {
      this.ev.push({ e: "launch", x: f.x, y: f.y, r: s.r, id: f.id });
      this.blast(f.x, f.y, s.r, 10, f);
      f.shootT = 0.4;
      for (const t of this.foes(f.team)) if (hyp6(t.x - f.x, t.y - f.y) < s.r + t.r) {
        this.hurt(t, s.dmg * m, f, { sup: true });
        if (t.type === "f" && t.alive && !(t.inv > 0) && !(t.dodgeT > 0)) {
          if (t.boss) t.stun = Math.max(t.stun, 0.5);
          else {
            Object.assign(t, { jet: null, wind: null, spin: null, charm: null, dash: null, whirl: 0, q: [] });
            t.air = { t: 0, T: s.up, src: f, d: s.fall * m, s: s.stun };
          }
        }
      }
    } else if (s.kind === "prende") for (let vz = 0; vz < (fz ? 2 : 1); vz++) {
      const L2 = s.range;
      let b = null, bu = 99;
      for (const t of this.foes(f.team, 1)) {
        if (t.type !== "f" || t.cas || t.inv > 0 || t.dodgeT > 0) continue;
        const dx = t.x - f.x, dy = t.y - f.y, u = dx * Math.cos(ang) + dy * Math.sin(ang), v = Math.abs(-dx * Math.sin(ang) + dy * Math.cos(ang));
        if (u > -0.4 && u < L2 + t.r && v < s.w + t.r && u < bu) {
          bu = u;
          b = t;
        }
      }
      this.ev.push({ e: "kazo", x: f.x, y: f.y, ang, r: b ? Math.max(1, bu) : L2, id: f.id });
      if (b) {
        this.hurt(b, s.dmg * m, f, { sup: true });
        if (b.alive) {
          if (b.boss) this.peste(b, f, s.tot * m, s.kz);
          else {
            Object.assign(b, { dash: null, jet: null, wind: null, spin: null, charm: null, air: null, whirl: 0, q: [], kx: 0, ky: 0 });
            const c = { id: UID++, type: "t", cas: 1, team: -2, owner: f, pr: b, x: b.x, y: b.y, r: 0.75, hp: s.hp, maxHp: s.hp, alive: true, ang: 0, g: s.gasta, rr: s.r, tot: s.tot * m, kz: s.kz };
            this.totems.push(c);
            b.cas = c;
            this.ev.push({ e: "preso", x: b.x, y: b.y, id: b.id });
          }
        }
      }
    }
    else if (s.kind === "uivo") {
      this.ev.push({ e: "roar", x: f.x, y: f.y, r: s.r });
      for (const t of this.foes(f.team, 1)) if (t.type === "f" && hyp6(t.x - f.x, t.y - f.y) < s.r) this.hurt(t, 300 * m, f, { sup: true, stun: s.stun });
      for (const g of this.fs) if (g.alive && g.team === f.team && hyp6(g.x - f.x, g.y - f.y) < s.r + 1) g.haste = Math.max(g.haste, 4);
    } else if (s.kind === "raiva") {
      const al = this.M.team ? this.fs.filter((g) => g !== f && g.team === f.team) : this.fs.filter((g) => g !== f && !g.alive).slice(0, 3), mo = al.filter((g) => !g.alive).length;
      f.raiva = s.T;
      f.rn = al.length - mo;
      if (mo) this.heal(f, f.maxHp * s.heal * mo, f);
      f.haste = Math.max(f.haste, 3);
      this.ev.push({ e: "raiva", x: f.x, y: f.y, id: f.id, n: mo });
    } else if (s.kind === "truque") {
      const i = dist2 >= 0.3 ? lado(ang) : f.ux || 0, k = TRUQ[i][1];
      f.ux = (i + 1) % 4;
      this.ev.push({ e: "truque", id: f.id, x: f.x, y: f.y, i });
      if (k === "gig") f.gig = 8;
      else if (k === "sumir") {
        f.sumi = 5;
        f.reveal = 0;
        f.haste = Math.max(f.haste, 5);
      } else if (k === "multi") for (let n2 = 0; n2 < 3; n2++) {
        const a = f.ang + 2.1 + n2 * 2.1, [x, y] = this.free(clamp(f.x + Math.cos(a) * 1.3, 0.6, this.W - 0.6), clamp(f.y + Math.sin(a) * 1.3, 0.6, this.H - 0.6));
        this.totems.push({ id: UID++, type: "t", mk: 1, team: f.team, owner: f, x, y, r: 0.4, hp: 1700 * m, maxHp: 1700 * m, alive: true, cd: 0.4 + n2 * 0.2, dmg: 360 * m, ang: f.ang, life: 8, vx: 0, vy: 0 });
      }
      else {
        let b = null, bd = 7;
        for (const t of this.foes(f.team, 1)) {
          const d2 = hyp6(t.x - f.x, t.y - f.y);
          if (d2 < bd && this.visible(t, f.team)) {
            bd = d2;
            b = t;
          }
        }
        const [x, y] = this.free(clamp(b ? b.x : f.x + Math.cos(ang) * 4, 0.6, this.W - 0.6), clamp(b ? b.y : f.y + Math.sin(ang) * 4, 0.6, this.H - 0.6));
        f.leap = { x0: f.x, y0: f.y, x1: x, y1: y, t: 0, T: 0.62, s: { r: 3, dmg: s.dmg, stun: 0.9 } };
      }
    } else if (s.kind === "verso") {
      this.shot(f, ang, { speed: s.speed, range: s.range, dmg: s.dmg, r: s.r * (fz ? 1.7 : 1), heal: s.heal, pierce: !!fz, art: "nota" }, { sup: true });
      this.ps.at(-1).charm = s.T;
      this.ev.push({ e: "song", x: f.x, y: f.y, r: 1.6 });
    } else if (s.kind === "cobra") {
      this.shot(f, ang, { speed: s.speed, range: s.range, dmg: s.dmg * (fz ? 1.2 : 1), r: s.r * (fz ? 1.7 : 1), burn: s.burn, pierce: true, bounce: 2, art: "cobra" }, { sup: true });
      Object.assign(this.ps.at(-1), { cob: ang, tr: s.tr * m, trT: 0.1 });
      this.ev.push({ e: "flash", x: f.x, y: f.y, r: 1.8 });
    } else if (s.kind === "baile") {
      this.ps = this.ps.filter((p) => !(p.src === f && p.boomer));
      f.wind = null;
      this.shot(f, ang, { speed: s.speed, range: s.range, dmg: s.dmg, r: s.r, heal: s.heal, pierce: true, boomer: true, art: "hat" }, { sup: true });
      Object.assign(this.ps.at(-1), { seek: s.n + (fz ? 2 : 0), sT: s.T, sv: s.speed * PSP, lt: null, wt: 0 });
      if (f.h.atk.one) f.ammo = 0;
      f.haste = Math.max(f.haste, 2.5);
    } else if (s.kind === "rastro") {
      f.rast = s.T;
      f.rt = 0;
      f.haste = Math.max(f.haste, s.haste);
      if (fz) for (let i = 0; i < 7; i++) {
        const a = i / 7 * TAU, x = f.x + Math.cos(a) * 2.2, y = f.y + Math.sin(a) * 2.2;
        if (!this.wall(x, y)) {
          this.zone_(f, x, y, s.zone);
          this.zones.at(-1).a = a;
        }
      }
    } else if (s.kind === "dispara") f.dash = { t: s.range / s.speed, vx: Math.cos(ang) * s.speed, vy: Math.sin(ang) * s.speed, dmg: s.dmg * m, trail: 0, tr: s.tr * (fz ? 1.7 : 1), tz: fz ? 1.15 : 0.7, breaks: ex(f, 1, "mula"), hit: /* @__PURE__ */ new Set(), ang, car: [], s, m };
    else if (s.kind === "engole") {
      const L2 = s.range * (f.boss ? 1.7 : 1);
      let b = null, bd = 99;
      for (const t of this.foes(f.team, 1)) {
        if (t.type !== "f" || t.inv > 0 || t.dodgeT > 0 || t.cas || t.air) continue;
        const d2 = hyp6(t.x - f.x, t.y - f.y);
        if (d2 < L2 + t.r && d2 < bd && (d2 < 1 || Math.abs(adiff(Math.atan2(t.y - f.y, t.x - f.x), ang)) < s.arc / 2 + 0.15) && this.los(f.x, f.y, t.x, t.y)) {
          b = t;
          bd = d2;
        }
      }
      this.ev.push({ e: "claw", x: f.x, y: f.y, ang, r: L2, arc: s.arc, id: f.id });
      if (!b) f.sc = 0.5;
      else if (b.boss) {
        this.hurt(b, (s.dmg * 3 + s.fall) * m, f, { sup: true });
      } else {
        Object.assign(b, { dash: null, jet: null, wind: null, spin: null, charm: null, boca: null, whirl: 0, rast: 0, q: [], kx: 0, ky: 0 });
        const z = { t: s.T, n: 0.4, v: b, s, m, f };
        b.eng = z;
        f.boca = z;
        if (fz) this.heal(f, f.maxHp * 0.25, f);
        f.armor = Math.max(f.armor, s.T);
        this.ev.push({ e: "nhac", x: b.x, y: b.y, id: f.id });
      }
    } else if (s.kind === "total") {
      f.tot = s.T * (fz ? 1.4 : 1) * (f.h.tb?.su || 1);
      f.ux = 3;
      limpa(f);
      if (fz) {
        f.dv = 1;
        f.nu = 99;
      }
      this.ev.push({ e: "total", id: f.id, x: f.x, y: f.y });
    } else if (s.kind === "mundo") {
      const l = [...this.foes(f.team, 1)].filter((t) => t.type === "f" && !t.boss && !t.dim && !(t.inv > 0) && !t.cas && !t.air && hyp6(t.x - f.x, t.y - f.y) < s.r + t.r);
      if (!l.length) {
        f.sc = 0.6;
        return true;
      }
      const z = { id: UID++, n: 0.5, m, t: s.T * (fz ? 1.4 : 1), l, x: f.x, y: f.y, r: s.r + 0.6 };
      for (const g of [f, ...l]) {
        g.dim = z;
        if (this.ball?.dono === g) this.solta(g);
      }
      f.mundo = z;
      f.ammo = 3;
      this.ev.push({ e: "mundo", x: f.x, y: f.y, r: z.r, id: f.id, q: [f.i, ...l.map((g) => g.i)] });
    } else if (s.kind === "pacto") domUlt(this, f, fz);
    else if (s.kind === "mergulho") {
      if (this.ball?.dono === f) this.ball.dono = null;
      f.merg = { t: s.T, T: s.T, pegos: [], n: 0.5, m, lt: 0.45, lx: Math.cos(ang) * (s.range || 6) / 0.45, ly: Math.sin(ang) * (s.range || 6) / 0.45 };
      f.jet = null;
      f.fan = true;
      this.ev.push({ e: "mergulho", x: f.x, y: f.y, id: f.id });
    } else if (s.kind === "caldeirao") {
      const D2 = clamp(dist2 ?? s.range, 1, s.range), tx = f.x + Math.cos(ang) * D2, ty = f.y + Math.sin(ang) * D2, OF = [[0, 0], [1.5, 0], [-1.5, 0], [0, 1.5], [0, -1.5]];
      OF.forEach(([ox, oy], i) => {
        const x = tx + ox, y = ty + oy;
        this.lob(f, Math.atan2(y - f.y, x - f.x), Math.max(0.5, hyp6(x - f.x, y - f.y)), { T: 0.75 + i * 0.09, r: 1.2, dmg: s.dmg * m * 0.8, art: i ? "pocao" + (i - 1) % 3 : "caldeirao", el: null, sup: true, mix: { T: s.T + (f.ex & 4 ? 1.5 : 0), r: i ? 1.25 : 1.3, d: s.dmg * m, c: !i, cor: i } });
      });
    } else if (s.kind === "rei") reiUlt(this, f, ang, dist2, fz);
    else if (s.kind === "nova") this.nova(f, fz);
    else if (s.kind === "treno") noelUlt(this, f, ang, dist2, fz);
    else if (s.kind === "ciranda") f.spin = { t: s.T, n: 0 };
    else if (s.kind === "bolha") bolhaUlt(this, f, fz);
    else if (s.kind === "bicudo") {
      bicCarrega(this, f, fz);
      if (ex(f, 1, "goleador")) {
        f.armor = Math.max(f.armor || 0, 4);
      }
    } else if (s.kind === "form") {
      const k = formPick(f, ang, dist2), T = s.T;
      for (const t of this.foes(f.team)) if (hyp6(t.x - f.x, t.y - f.y) < s.r + t.r) this.hurt(t, s.dmg * m, f, { sup: true, knock: 7, ka: Math.atan2(t.y - f.y, t.x - f.x) });
      if (!s.to) this.moons(f, k === "total" ? 18 : 12, f.h.atk);
      if (!s.to) f.ml = k === "total" ? 0 : (f.ml || 0) | 1 << FORMAS.indexOf(k);
      setForm(f, k);
      f.form = T * (fz ? 1.5 : 1);
      if (fz) {
        if (k === "lobo") this.heal(f, f.maxHp * 0.2, f);
        else this.moons(f, 10, f.h.atk);
      }
      if (ex(f, 1, "eclipse")) this.heal(f, f.maxHp * 0.1, f);
      f.ammo = 3;
      f.ux = this.r() * CAOS.length | 0;
      this.ev.push({ e: "form", id: f.id, k, x: f.x, y: f.y });
    } else if (s.kind === "caos") {
      const k = CAOS[f.ux ?? 0][1];
      this.ev.push({ e: "caos", id: f.id, x: f.x, y: f.y, i: f.ux });
      let n2;
      do
        n2 = this.r() * CAOS.length | 0;
      while (n2 === f.ux);
      f.ux = n2;
      const D2 = s.dmg * m, near = (r) => [...this.foes(f.team)].filter((t) => hyp6(t.x - f.x, t.y - f.y) < r + t.r);
      if (k === "pull") {
        for (const t of near(7.5)) {
          this.hurt(t, D2 * 0.75, f, { sup: true });
          if (t.type === "f" && !t.boss && t.alive && !(t.inv > 0)) {
            const a = Math.atan2(f.y - t.y, f.x - t.x), q = Math.max(0, hyp6(t.x - f.x, t.y - f.y) - 1.1);
            t.kx = Math.cos(a) * q * 7.2;
            t.ky = Math.sin(a) * q * 7.2;
            t.slow = 0.5;
            t.slowT = 1.1;
          }
        }
        this.ev.push({ e: "pull", x: f.x, y: f.y, r: 7.5 });
      } else if (k === "dash") f.dash = { t: 0.5, vx: Math.cos(ang) * 16, vy: Math.sin(ang) * 16, dmg: D2 * 1.3, knock: 6, stun: 0.5, breaks: true, nt: true, trail: 9, hit: /* @__PURE__ */ new Set(), ang };
      else if (k === "jet") f.jet = { t: 1.7, n: 0, e: 99 };
      else if (k === "rain") for (let i = 0; i < 6; i++) {
        const a = i * 1.257, R2 = i ? 1.9 : 0, x = clamp(f.x + Math.cos(ang) * d + Math.cos(a) * R2, 0.5, this.W - 0.5), y = clamp(f.y + Math.sin(ang) * d + Math.sin(a) * R2, 0.5, this.H - 0.5);
        this.lobs.push({ id: UID++, x0: f.x, y0: f.y, x1: x, y1: y, t: 0, T: 0.55 + i * 0.11, team: f.team, src: f, r: 1.4, dmg: D2 * 0.62, art: "lua", sup: true });
      }
      else {
        this.brk(f.x, f.y, 3);
        for (const t of near(5)) this.hurt(t, D2 * 0.8, f, { sup: true, stun: 1, knock: 5, ka: Math.atan2(t.y - f.y, t.x - f.x) });
        this.ev.push({ e: "roar", x: f.x, y: f.y, r: 5 });
      }
    }
    return true;
  }
  // Mago Caveira: explosão em área. sup:true para não encher especial nem Fúria; devolve o dano causado
  nova(f, fz, ren) {
    const s = f.h.sup, r = s.r * (ex(f, 1, "mago") ? 1.2 : 1) * (fz ? 1.35 : 1), m = this.mul(f) * (fz ? 1.3 : 1), antes = f.st.dmg;
    this.brk(f.x, f.y, r * 0.6);
    this.ev.push({ e: "boom", x: f.x, y: f.y, r, c: "quake" });
    this.ev.push({ e: "roar", x: f.x, y: f.y, r });
    this.ev.push({ e: "alma", id: f.id, x: f.x, y: f.y, r, v: ren ? 1 : 0 });
    for (const t of [...this.foes(f.team)]) if (hyp6(t.x - f.x, t.y - f.y) < r + t.r) this.hurt(t, s.dmg * m, f, { sup: true, knock: 6, ka: Math.atan2(t.y - f.y, t.x - f.x) });
    return f.st.dmg - antes;
  }
  // caiu com o especial cheio: estoura, volta com 30% da vida e cura 20% do dano causado
  renasce(t) {
    const fz = t.ex & 4 && t.fu >= 1;
    t.sc = 0;
    if (fz) t.fu = 0;
    t.hp = Math.round(t.maxHp * 0.3);
    t.inv = Math.max(t.inv || 0, 1.2);
    Object.assign(t, { burn: null, ven: null, corte: null, kazo: null, faca: 0, charm: null, stun: 0, slowT: 0, kx: 0, ky: 0 });
    this.ev.push({ e: "sup", id: t.id, key: t.key, x: t.x, y: t.y, ang: t.ang });
    const d = this.nova(t, fz, 1);
    if (d > 0) this.heal(t, d * 0.2, t);
  }
  // luas para todo lado, que vão e voltam
  moons(f, n2, a) {
    const o = this.r() * TAU;
    for (let i = 0; i < n2; i++) this.shot(f, o + i / n2 * TAU, { speed: 11 + i % 2 * 2.5, range: 4.2 + i % 2 * 1.6, dmg: 260, r: 0.42, pierce: true, boomer: true, burn: a.burn || 0, ven: a.ven || 0, art: "lua" }, { sup: true });
  }
  // veneno comprido e lento; o casulo estourado passa para quem está perto
  peste(t, src, tot, T) {
    if (t.boss) return;
    t.kazo = { t: T, n: 1, d: tot / T, src };
  }
  estoura(c) {
    if (c.ok) return;
    c.ok = true;
    c.alive = false;
    const b = c.pr, o = c.owner;
    if (b.cas === c) b.cas = null;
    b.preso = 0;
    this.ev.push({ e: "estouro", x: c.x, y: c.y, r: c.rr });
    for (const t of this.fs) if (t.alive && t.team !== o.team && (t === b || !t.cas && hyp6(t.x - c.x, t.y - c.y) < c.rr + t.r)) this.peste(t, o, c.tot, c.kz);
  }
  zone_(f, x, y, z) {
    const m = this.mul(f);
    this.zones.push({ id: UID++, ...z, x, y, team: f.team, src: f, left: z.t, n: 0, dmg: z.dmg * m, heal: (z.heal || 0) * m, sup: true });
  }
  // truque: botão novo, três vezes por partida, com um descanso no meio
  truque(f, ang, dist2) {
    if (f.key === "avesso") return this.some(f);
    if (f.mundo?.so || !(f.ex & 2) || f.tc > 0 || !f.alive || f.stun > 0 || f.leap || f.dash || f.whirl > 0 || f.air || f.eng || f.cas || f.charm || f.jet || f.spin || this.ball?.dono === f && (f.h.form || f.key) !== "mula") return false;
    const k = f.h.form || f.key, m = this.mul(f), per = (r) => [...this.foes(f.team, 1)].filter((t) => t.type === "f" && !(t.inv > 0) && hyp6(t.x - f.x, t.y - f.y) < r + t.r);
    const D2 = clamp(dist2 ?? 3, 1, TQD[k][0]);
    if (k === "saci") {
      let b = null, bd = 8.5;
      for (const t of per(8)) if (!t.boss && this.visible(t, f.team) && !t.leap && !t.air && !t.cas) {
        const d = hyp6(t.x - f.x, t.y - f.y);
        if (d < bd) {
          bd = d;
          b = t;
        }
      }
      if (!b) return false;
      const x = f.x, y = f.y;
      f.x = f.px = b.x;
      f.y = f.py = b.y;
      b.x = b.px = x;
      b.y = b.py = y;
      b.dash = b.wind = null;
      b.stun = Math.max(b.stun, 0.35);
      f.ai.path = b.ai.path = null;
      for (const g of [f, b]) if (!g.h.swim && this.tile(g.x, g.y) === 3) [g.x, g.y] = this.free(g.x, g.y);
      this.ev.push({ e: "launch", x, y, r: 1.4, id: f.id });
    } else if (k === "cuca") {
      if (f.hp > f.maxHp * 0.97) return false;
      this.heal(f, f.maxHp * 0.25, f);
      f.haste = Math.max(f.haste || 0, 2);
      this.ev.push({ e: "heal", x: f.x, y: f.y, d: Math.round(f.maxHp * 0.25), id: f.id });
    } else if (k === "iara") {
      const [x, y] = this.free(clamp(f.x + Math.cos(ang) * D2, 0.6, this.W - 0.6), clamp(f.y + Math.sin(ang) * D2, 0.6, this.H - 0.6));
      this.zone_(f, x, y, { kind: "pool", r: 2.1, t: 6, dmg: 90, heal: 150, slow: 0.4 });
    } else if (k === "adapta") return false;
    else if (k === "mula") {
      for (const t of per(2.9)) this.hurt(t, 620 * m, f, { sup: true, stun: 0.35, knock: 11, ka: Math.atan2(t.y - f.y, t.x - f.x) });
      if (this.ball && hyp6(this.ball.x - f.x, this.ball.y - f.y) < 2.9) {
        if (this.ball.dono === f) this.chuta(f, f.ang, CHUTE * 1.2);
        else this.kick(Math.atan2(this.ball.y - f.y, this.ball.x - f.x), 12, f);
      }
    } else if (k === "curupira") {
      for (const t of this.foes(f.team, 1)) if (t.type === "f") {
        t.reveal = Math.max(t.reveal, 5);
        t.sumi = 0;
      }
      f.haste = Math.max(f.haste, 2);
    } else if (k === "boitata") {
      for (const t of per(6)) {
        if (t.key !== "magma") t.cego = Math.max(t.cego || 0, t.boss ? 1 : 2.6);
        if (!t.human) t.ai.tg = null;
      }
      this.ev.push({ e: "flash", x: f.x, y: f.y, r: 6 });
    } else if (k === "mapinguari") {
      this.zone_(f, f.x, f.y, { kind: "stench", r: 2.7, t: 4.5, dmg: 190, slow: 0.35 });
      this.zones.at(-1).follow = true;
    } else if (k === "caipora") for (const g of this.fs) {
      if (g.alive && g.team === f.team && hyp6(g.x - f.x, g.y - f.y) < 5) this.heal(g, g.maxHp * 0.2, f);
    }
    else if (k === "boto") {
      f.agua = 1;
      const [x, y] = this.free(clamp(f.x + Math.cos(ang) * D2, 0.6, this.W - 0.6), clamp(f.y + Math.sin(ang) * D2, 0.6, this.H - 0.6));
      f.leap = { x0: f.x, y0: f.y, x1: x, y1: y, t: 0, T: 0.5, s: { r: 1.7, dmg: 320, stun: 0.2, nb: 1 } };
    } else if (k === "domador") {
      if (!domTruque(this, f)) return false;
    } else if (k === "lobis") {
      for (const t of per(5.2)) {
        t.slow = 0.5;
        t.slowT = 3;
        t.reveal = Math.max(t.reveal, 1.5);
      }
      this.ev.push({ e: "roar", x: f.x, y: f.y, r: 5.2 });
    } else if (k === "mago") {
      if (f.pen) return false;
      f.pen = { t: PENT, x: f.x, y: f.y };
      this.ev.push({ e: "troca", id: f.id, x: f.x, y: f.y, lx: f.x, ly: f.y });
    } else if (k === "magma") {
      this.zone_(f, f.x, f.y, { kind: "ember", r: 1.7, t: 3, dmg: 260 });
      f.haste = Math.max(f.haste, 3);
    } else if (k === "rei") reiSino(this, f);
    else if (k === "lila") {
      if (!estouroRapido(this, f)) return false;
    } else if (k === "goleador") {
      f.haste = Math.max(f.haste, 4);
      this.ev.push({ e: "turbo", x: f.x, y: f.y, id: f.id });
    } else if (k === "noel") {
      const [x, y] = this.free(clamp(f.x + Math.cos(ang) * D2, 0.6, this.W - 0.6), clamp(f.y + Math.sin(ang) * D2, 0.6, this.H - 0.6));
      f.leap = { x0: f.x, y0: f.y, x1: x, y1: y, t: 0, T: 0.75, s: { r: 1.6, dmg: 300, stun: 0.2, nb: 1 } };
      this.ev.push({ e: "nlcha", id: f.id, x: f.x, y: f.y, lx: x, ly: y });
    } else {
      f.sumi = 3;
      f.reveal = 0;
      f.haste = Math.max(f.haste, 3);
    }
    f.tc = k === "mago" ? REB : TQC;
    f.combat = Math.min(f.combat, 2);
    this.ev.push({ e: "tru", id: f.id, x: f.x, y: f.y, k });
    return true;
  }
  // Avesso: some, duplica, troca de corpo e puxa para a outra dimensão
  // acessório: só ele entra no espelho e some para todo mundo; apertar de novo volta antes
  some(f, c) {
    if (f.key === "adapta") return this.devolve(f);
    if (f.key === "mago") return this.retorna(f, c);
    if (f.key !== "avesso" || !f.alive || f.stun > 0 || f.eng || f.cas || f.air) return false;
    const z = f.mundo;
    if (z?.so) {
      if (z.T - z.t < 0.6) return false;
      z.t = 0;
      return true;
    }
    if (f.dim || f.tc > 0 || f.leap || f.dash || f.charm || f.jet || f.wind || this.ball?.dono === f) return false;
    f.tc = S3C;
    f.dim = f.mundo = { id: UID++, so: 1, t: SOT, T: SOT, l: [], x: f.x, y: f.y, r: 99 };
    f.burn = f.ven = f.corte = null;
    f.slowT = 0;
    f.reveal = 0;
    f.ai.tg = null;
    this.ev.push({ e: "mundo", so: 1, x: f.x, y: f.y, id: f.id, q: [f.i] });
    return true;
  }
  // rival ao alcance da faca, na direção do golpe
  mundos(dt) {
    for (const f of this.fs) if (f.dim && f.dim !== f.mundo && !this.fs.some((g) => g.mundo === f.dim && f.dim.l.includes(f))) f.dim = null;
    for (const f of this.fs) {
      const z = f.mundo;
      if (!z) continue;
      z.t -= dt;
      z.l = z.l.filter((t) => t.alive && t.dim === z);
      if (z.t <= 0 || !f.alive || !z.so && !z.l.length) {
        const q = [f, ...z.l].map((g) => g.i);
        for (const g of [f, ...z.l]) if (g.dim === z) g.dim = null;
        f.dim = f.mundo = null;
        if (z.so && f.alive) {
          f.forte = 4;
          f.ammo = 3;
          if (ex(f, 1, "avesso")) f.haste = Math.max(f.haste, 3);
        }
        this.ev.push({ e: "volta", x: f.x, y: f.y, id: f.id, q });
        continue;
      }
      if (z.so) continue;
      for (const t of z.l) {
        t.slow = 0.38;
        t.slowT = 0.3;
        t.reveal = 0.3;
      }
      z.n -= dt;
      if (z.n <= 0) {
        z.n += 0.5;
        for (const t of [...z.l]) this.hurt(t, f.h.sup.dmg * z.m, f, { dot: true, sup: true });
      }
      for (const g of z.l) {
        const dx = g.x - z.x, dy = g.y - z.y, d = hyp6(dx, dy);
        if (d > z.r && !g.leap) {
          g.x = z.x + dx / d * z.r;
          g.y = z.y + dy / d * z.r;
          this.push(g, g.h.swim);
        }
      }
    }
  }
  dodge(f, ang) {
    if (f.merg || f.arr) return false;
    if (f.dodge > 0 || f.stun > 0 || f.preso > 0 || f.eng || f.charm || f.air || f.dash || f.leap || f.whirl > 0 || !f.alive) return false;
    f.dodge = DCD[f.h.w];
    f.dodgeT = 0.2;
    f.dvx = Math.cos(ang) * DV[f.h.w];
    f.dvy = Math.sin(ang) * DV[f.h.w];
    f.wind = null;
    if (f.key === "magma") {
      f.dodgeT = 0.38;
      f.dvx *= 0.6;
      f.dvy *= 0.6;
    }
    if (f.key === "saci") f.ammo = Math.min(3, f.ammo + 1);
    if (ex(f, 1, "saci")) {
      this.ev.push({ e: "launch", x: f.x, y: f.y, r: 1.9, id: f.id });
      for (const t of this.foes(f.team, 1)) if (hyp6(t.x - f.x, t.y - f.y) < 1.9 + t.r) this.hurt(t, 170 * this.mul(f), f, { sup: true, knock: 6, ka: Math.atan2(t.y - f.y, t.x - f.x) });
    }
    if (f.dd) domDash(this, f, ang);
    kitDash(this, f);
    this.ev.push({ e: "dodge", id: f.id, x: f.x, y: f.y, ang });
    return true;
  }
  auto(f, range, lob2) {
    let b = null, bd = range + 1.2;
    for (const t of this.foes(f.team)) {
      if (t.type === "f" && !this.visible(t, f.team)) continue;
      let d = hyp6(t.x - f.x, t.y - f.y);
      if (t.type === "c") d += 3;
      if (!lob2 && !this.los(f.x, f.y, t.x, t.y)) d += 5;
      if (d < bd) {
        bd = d;
        b = t;
      }
    }
    if (!b && f.key === "lila") b = this.ferido(f);
    if (!b) return null;
    return this.lead(f, b);
  }
  // aliado machucado que as bolhas da Lila alcançam
  ferido(f) {
    let b = null, m = 0.8;
    for (const g of this.fs) {
      const q = g.hp / g.maxHp;
      if (g !== f && g.alive && g.team === f.team && q < m && hyp6(g.x - f.x, g.y - f.y) < f.h.atk.range && this.los(f.x, f.y, g.x, g.y)) {
        m = q;
        b = g;
      }
    }
    return b;
  }
  lead(f, b, k = 1) {
    const a = f.h.atk, d0 = hyp6(b.x - f.x, b.y - f.y);
    const tt = a.kind === "lob" ? a.T * (0.65 + 0.35 * d0 / 8) : a.speed ? d0 / (a.speed * PSP) : 0.12;
    const x = b.x + (b.vx || 0) * tt * k, y = b.y + (b.vy || 0) * tt * k;
    return { ang: Math.atan2(y - f.y, x - f.x), dist: hyp6(x - f.x, y - f.y), t: b };
  }
  // ---------- passo ----------
  step(dt, inp) {
    for (const f of this.fs) {
      f.px = f.x;
      f.py = f.y;
    }
    for (const p of this.ps) {
      p.px = p.x;
      p.py = p.y;
    }
    if (this.count > 0) {
      const c = Math.ceil(this.count);
      this.count -= dt;
      if (Math.ceil(this.count) !== c) this.ev.push({ e: "count", n: Math.ceil(this.count) });
      return;
    }
    if (this.over) {
      this.over.t += dt;
      return;
    }
    this.time += dt;
    this.left -= dt;
    for (const f of this.fs) if (f.emq != null) {
      if (f.alive) this.ev.push({ e: "emote", id: f.id, k: f.emq });
      f.emq = null;
    }
    if (!this.moon) {
      const tr = this.mode === "treino";
      let on = tr ? this.time > 45 && !this.tut : this.left < 60;
      if (!on && !tr && this.time >= 60 * (this.mr ??= 1)) {
        this.mr++;
        on = this.r() < 0.5;
      }
      if (on) this.enluara();
    }
    if (this.fart > 0) this.fart -= dt;
    if (this.mode !== "treino" && !this.over) {
      this.evT = (this.evT ?? 20) - dt;
      if (this.evT <= 0) {
        this.evT = 20;
        const p = [...new Set(this.fs.map((f) => f.h.form || f.key))].filter((k) => EVP[k]);
        if (this.r() < 0.6) {
          if (p.length && this.r() < 0.5) this.proprio(p[this.r() * p.length | 0]);
          else this.acaso(["caju", "vento", "raio", "fartura"][this.r() * 4 | 0]);
        }
      }
      if (this.trov > 0) {
        this.trov -= dt;
        this.tn = (this.tn || 0) - dt;
        if (this.tn <= 0) {
          this.tn = 0.32;
          const a = this.fs.filter((f2) => f2.alive), f = a[this.r() * a.length | 0];
          let x = 2 + this.r() * (this.W - 4), y = 2 + this.r() * (this.H - 4);
          if (f && this.r() < 0.55) {
            x = clamp(f.x + (this.r() - 0.5) * 5, 1, this.W - 1);
            y = clamp(f.y + (this.r() - 0.5) * 5, 1, this.H - 1);
          }
          this.lobs.push({ id: UID++, x0: x, y0: y, x1: x, y1: y, t: 0, T: 1.15, team: -1, src: null, r: 1.5, dmg: 850, art: "raio", sup: true });
        }
      }
    }
    for (const f of this.fs) {
      this.qd = dm3(f);
      this.fighter(f, dt, f.human ? inp : null);
    }
    this.qd = null;
    this.mundos(dt);
    domStep(this, dt);
    noelStep(this, dt);
    novosPasso(this, dt);
    for (let i = 0; i < this.fs.length; i++) for (let j = i + 1; j < this.fs.length; j++) {
      const a = this.fs[i], b = this.fs[j];
      if (!a.alive || !b.alive || a.leap || b.leap || a.eng || b.eng || a.arr || b.arr || a.merg || b.merg || dm3(a) !== dm3(b)) continue;
      const dx = b.x - a.x, dy = b.y - a.y, d = hyp6(dx, dy);
      if (d < 0.8 && d > 1e-3) {
        const p = (0.8 - d) * 0.25, wa = a.boca ? 0 : b.boca ? 2 : 1, wb = 2 - wa;
        a.x -= dx / d * p * wa;
        a.y -= dy / d * p * wa;
        b.x += dx / d * p * wb;
        b.y += dy / d * p * wb;
        this.push(a, a.h.swim || a.whirl > 0);
        this.push(b, b.h.swim || b.whirl > 0);
      }
    }
    this.projectiles(dt);
    this.world(dt);
  }
  // a cada 20 segundos pode acontecer alguma coisa
  acaso(k) {
    this.ev.push({ e: "acaso", k });
    if (k === "vento") {
      for (const f of this.fs) if (f.alive) f.haste = Math.max(f.haste, 7);
    } else if (k === "fartura") {
      this.fart = 8;
      for (const f of this.fs) f.ammo = 3;
    } else if (k === "raio") this.trov = 6;
    else for (let i = 0; i < 4; i++) {
      const [x, y] = this.free(3 + this.r() * (this.W - 6), 3 + this.r() * (this.H - 6));
      this.items.push({ id: UID++, k: "caju", x, y, fx: x, fy: y, age: 0 });
    }
  }
  proprio(k, q) {
    if (!q) this.ev.push({ e: "proprio", k });
    for (const f of this.fs) {
      if (!f.alive || (f.h.form || f.key) !== k) continue;
      const al = this.fs.filter((g) => g.alive && g.team === f.team), rv = this.fs.filter((g) => g.alive && g.team !== f.team);
      if (k === "saci") {
        f.sc = 1;
        f.haste = Math.max(f.haste, 5);
        for (const g of rv) g.ammo = Math.max(0, g.ammo - 2.5);
      } else if (k === "iara") for (const g of al) {
        g.sc = Math.min(1, g.sc + 0.25);
        if (g !== f) this.heal(g, g.maxHp * 0.3, f);
      }
      else if (k === "lobis") {
        f.sc = 1;
        f.haste = Math.max(f.haste, 7);
        f.armor = Math.max(f.armor, 4);
      } else if (k === "eclipse") {
        f.sc = Math.min(1, f.sc + 0.5);
        this.moons(f, 14, f.h.atk.art === "lua" ? f.h.atk : HEROES.eclipse.atk);
      } else if (k === "mula") {
        f.sc = Math.min(1, f.sc + 0.5);
        f.haste = Math.max(f.haste, 6);
        f.armor = Math.max(f.armor, 4);
      } else if (k === "avesso") {
        f.sc = 1;
        f.haste = Math.max(f.haste, 5);
      } else if (k === "adapta") {
        this.heal(f, f.maxHp * 0.25, f);
        this.adaptar(f, true);
        f.dv = Math.min(1, (f.dv || 0) + 0.5);
        f.nu = Math.floor(f.dv * 99);
      } else if (k === "curupira") {
        f.haste = Math.max(f.haste, 6);
        for (const g of rv) if (!g.boss) g.conf = Math.max(g.conf || 0, 3);
      } else if (k === "boitata") for (const g of rv) this.zones.push({ id: UID++, kind: "ember", x: g.x, y: g.y, r: 1.5, team: f.team, src: f, left: 3, t: 3, n: 0.7, dmg: 360 * this.mul(f), sup: true });
      else if (k === "mapinguari") {
        f.armor = Math.max(f.armor, 9);
        f.haste = Math.max(f.haste, 9);
      } else if (k === "boto") for (const g of al) {
        g.haste = Math.max(g.haste, 6);
        if (g !== f) this.heal(g, g.maxHp * 0.2, f);
      }
      else if (k === "domador") domProprio(this, f);
      else if (k === "cuca") for (const g of al) {
        g.sc = Math.min(1, g.sc + 0.5);
        this.heal(g, g.maxHp * 0.15, f);
      }
      else if (k === "rei") reiJura(this, f);
      else if (k === "mago" || k === "magma") f.sc = Math.min(1, f.sc + 0.5);
      else if (k === "noel") noelFeliz(this, f);
      else if (k === "caipora") {
        for (const g of this.fs) if (g.alive && g.team !== f.team && !g.boss) {
          g.slowT = Math.max(g.slowT || 0, 5);
          g.slow = Math.max(g.slow || 0, 0.3);
          g.hp = Math.max(1, g.hp - g.maxHp * 0.08);
        }
      }
    }
  }
  // o sol sumiu: a Eclipse pode virar uma divindade, uma vez
  // a lua enche: a cada minuto tem 50% de chance, no último minuto é certa, e o admin também pode chamar. Ela traz o acontecimento de todos os personagens de uma vez
  qualEcl() {
    const h = (k) => this.fs.some((f) => (f.h.form || f.key) === k);
    return h("eclipse") ? h("lobis") || h("lobo") || h("lobocheia") ? 2 : 1 : 0;
  }
  enluara() {
    if (this.moon) return;
    this.moon = true;
    this.ecl = this.qualEcl();
    this.ev.push({ e: "moon", ecl: this.ecl });
    if (!this.tut) {
      this.evT = 20;
      for (const k of new Set(this.fs.map((f) => f.h.form || f.key))) if (EVP[k]) this.proprio(k, 1);
    }
  }
  deus(f) {
    if (f.dz !== 1 || !f.alive || f.stun > 0 || f.cas || f.leap) return false;
    f.dz = 2;
    setForm(f, "deus");
    f.form = this.ecl === 2 ? 25 : 20;
    f.gd = this.ecl === 2 ? 1.4 : 1.2;
    f.ammo = 3;
    f.inv = 1.6;
    f.burn = f.ven = f.kazo = null;
    this.moons(f, 20, f.h.atk);
    this.brk(f.x, f.y, 2.6);
    this.ev.push({ e: "form", id: f.id, k: "deus", x: f.x, y: f.y });
    return true;
  }
  lua(f) {
    return this.moon ? LUA[f.h?.form || f.key] : null;
  }
  // alvos de um golpe: a fera da lua cheia não separa amigo de rival
  *alvos(f) {
    yield* this.foes(f.team);
    if (f.h.fera) {
      for (const g of this.fs) if (g !== f && g.alive && g.team === f.team && !g.leap) yield g;
    }
  }
  push(f, water) {
    if (f.fan) {
      f.x = clamp(f.x, 0.6, this.W - 0.6);
      f.y = clamp(f.y, 0.6, this.H - 0.6);
      return;
    }
    if (f.h?.fly) {
      f.x = clamp(f.x, 1.6, this.W - 1.6);
      f.y = clamp(f.y, 1.6, this.H - 1.6);
      return;
    }
    const r = f.r - 0.04;
    for (let k = 0; k < 2; k++) for (let j = Math.floor(f.y - r); j <= Math.floor(f.y + r); j++) for (let i = Math.floor(f.x - r); i <= Math.floor(f.x + r); i++) {
      const t = this.tile(i, j);
      if (!(t === 1 || t === 2 || t === 3 && !water)) continue;
      const cx = clamp(f.x, i, i + 1), cy = clamp(f.y, j, j + 1), dx = f.x - cx, dy = f.y - cy, d = hyp6(dx, dy);
      if (d === 0) {
        const e = [f.x - i, i + 1 - f.x, f.y - j, j + 1 - f.y], m = Math.min(...e);
        if (m === e[0]) f.x = i - r;
        else if (m === e[1]) f.x = i + 1 + r;
        else if (m === e[2]) f.y = j - r;
        else f.y = j + 1 + r;
      } else if (d < r) {
        f.x += dx / d * (r - d);
        f.y += dy / d * (r - d);
      }
    }
    for (const c of this.crates) {
      const dx = f.x - c.x, dy = f.y - c.y, d = hyp6(dx, dy);
      if (d < 0.85 && d > 0) {
        f.x += dx / d * (0.85 - d);
        f.y += dy / d * (0.85 - d);
      }
    }
    f.x = clamp(f.x, f.r, this.W - f.r);
    f.y = clamp(f.y, f.r, this.H - f.r);
  }
  fighter(f, dt, inp) {
    if (imune(f)) limpa(f);
    if (f.lento > 0) f.lento -= dt;
    if (!f.alive) {
      if (this.M.sob > 1 && !f.place && !this.over) {
        f.resp -= dt;
        if (f.resp <= 0) {
          const p = this.fs.find((g) => g.alive && g.team === f.team);
          if (p) {
            const [x, y] = this.free(p.x, p.y);
            Object.assign(f, { alive: true, hp: f.maxHp * 0.7, x, y, px: x, py: y, ammo: 3, inv: 2.5, combat: 9, vx: 0, vy: 0 });
            f.ai.path = null;
            this.ev.push({ e: "spawn", id: f.id, x, y });
          }
        }
        return;
      }
      if (!this.M.sob) {
        f.resp -= dt;
        if (f.resp <= 0) {
          Object.assign(f, { alive: true, hp: f.maxHp, x: f.sx, y: f.sy, px: f.sx, py: f.sy, ammo: 3, inv: 2, combat: 9, vx: 0, vy: 0 });
          f.ai.path = null;
          this.ev.push({ e: "spawn", id: f.id, x: f.x, y: f.y });
        }
      }
      return;
    }
    f.sc = Math.min(1, f.sc + dt * (f.dummy ? 0 : this.mode === "treino" ? 0.2 : f.boss ? 0.07 : 0) * (this.moon ? 2 : 1));
    if (f.faca > 0) f.faca -= dt;
    if (f.s3 > 0) f.s3 -= dt;
    if (f.trc > 0) f.trc -= dt;
    if (f.tc > 0) f.tc -= dt;
    if (f.fur > 0) f.fur -= dt;
    if (f.cego > 0) f.cego -= dt;
    if (f.gelo > 0) f.gelo -= dt;
    if (f.preso > 0) f.preso -= dt;
    if (f.gig > 0) f.gig -= dt;
    if (f.sumi > 0) f.sumi -= dt;
    if (f.forte > 0) f.forte -= dt;
    if (f.adc > 0) f.adc -= dt;
    if (f.mald > 0) f.mald -= dt;
    if (f.tot > 0) f.tot -= dt;
    if (f.raiva > 0) f.raiva -= dt;
    if (f.dance > 0) f.dance -= dt;
    if (f.lig > 0) f.lig -= dt;
    if (f.rez > 0) f.rez -= dt;
    if (f.armor > 0) f.armor -= dt;
    if (f.conf > 0) f.conf -= dt;
    if (f.stun > 0) f.stun -= dt;
    if (f.slowT > 0) f.slowT -= dt;
    if (f.haste > 0) f.haste -= dt;
    if (f.reveal > 0) f.reveal -= dt;
    if (f.inv > 0) f.inv -= dt;
    if (f.dodge > 0) f.dodge -= dt;
    if (f.dodgeT > 0) f.dodgeT -= dt;
    if (f.shootT > 0) f.shootT -= dt;
    if (f.face > 0) f.face -= dt;
    if (f.lama) {
      const l = f.lama;
      l.t -= dt;
      l.n -= dt;
      f.combat = 0;
      if (l.n <= 0) {
        l.n += 0.4;
        this.heal(f, f.maxHp * 0.2 / 5.5, f);
      }
      if (l.t <= 0) {
        f.lama = null;
        this.ev.push({ e: "lama", id: f.id, x: f.x, y: f.y, fim: 1 });
      }
    }
    if (f.tot > 0) {
      f.ux = 3;
    } else if (f.key === "adapta") {
      if (f.est && (f.est.t -= dt) <= 0) {
        this.adEstoura(f);
      }
      const m = f.ad?.m;
      f.ux = m ? Math.max(0, ...Object.values(m)) : 0;
    }
    if (f.inf) {
      f.ammo = 3;
      f.sc = 1;
    }
    f.combat += dt;
    if (f.h.atk.one) {
      if (f.ammo > 1) f.ammo = 1;
      if (f.ammo < 1 && f.shootT <= 0 && !this.ps.some((p) => p.src === f && p.boomer)) f.ammo = 1;
    } else if (f.ammo < 3 && f.shootT <= 0) f.ammo = Math.min(3, f.ammo + dt * (this.fart > 0 ? 2 : 1) / f.h.reload * (tem(f, "cheia") ? 1.07 : 1) * epiK(f, "r") * (f.bush && ex(f, 1, "curupira") ? 1.35 : 1));
    this.mech(f, dt);
    kitPasso(this, f, dt);
    if (f.rzT > 0) {
      const q = Math.min(dt, f.rzT);
      f.rzT -= dt;
      f.rzA = (f.rzA || 0) + q;
      if (f.rzA >= 0.5 || f.rzT <= 0) {
        this.heal(f, f.maxHp * 0.1 * f.rzA / 3, f);
        f.rzA = 0;
      }
    }
    if (f.combat > (tem(f, "mel") ? 4 : 4.5) - kitCalma(f) && f.hp < f.maxHp) {
      f.regT = (f.regT || 0) + dt;
      if (f.regT > 1) {
        f.regT = 0;
        this.heal(f, f.maxHp * 0.06);
      }
    }
    if (f.burn) {
      const b = f.burn;
      b.t -= dt;
      b.n -= dt;
      if (b.n <= 0) {
        b.n += 0.4;
        this.hurt(f, b.d, b.src, { dot: true, el: "fogo" });
        if (!f.alive) return;
      }
      if (b.t <= 0) f.burn = null;
    }
    if (f.corte) {
      const b = f.corte;
      b.n -= dt;
      if (b.n <= 0) {
        b.n += 1;
        const v = b.d;
        b.d /= 2;
        if (b.d < 20) f.corte = null;
        this.hurt(f, v, b.src, { dot: true, seco: v });
        if (!f.alive) return;
      }
    }
    if (f.ven) {
      const b = f.ven;
      b.t -= dt;
      b.n -= dt;
      if (b.n <= 0) {
        b.n += 0.6;
        this.hurt(f, b.d, b.src, { dot: true, el: "veneno" });
        if (!f.alive) return;
      }
      if (b.t <= 0) f.ven = null;
    }
    let c = f.human ? f.ctl ? f.rin : inp : f.dummy ? this.dumb(f) : this.ia(f, dt);
    if (f.boss) this.bossy(f, dt);
    if (f.eng && (!f.eng.f || !f.eng.f.alive || f.eng.f.boca !== f.eng)) {
      f.eng = null;
      f.stun = 0;
    }
    if (f.arr && !this.fs.some((g) => g.merg === f.arr)) {
      f.arr = null;
      f.stun = 0;
    }
    if (f.cas || f.eng || f.arr || f.gelo > 0 || f.rR > 0) c = null;
    const aim = c?.aim;
    if (f.dmCabo) c = null;
    else if (f.dpr && c) domPreso(this, f, c);
    if (f.charm) {
      const q = f.charm;
      q.t -= dt;
      if (q.t <= 0 || !q.src.alive) f.charm = null;
      else {
        const dx = q.src.x - f.x, dy = q.src.y - f.y, d = hyp6(dx, dy) || 1;
        c = d > 1.2 ? { mx: dx / d * 0.85, my: dy / d * 0.85 } : { mx: 0, my: 0 };
      }
    }
    let mx = c?.mx || 0, my = c?.my || 0;
    if (f.conf > 0) {
      mx = -mx;
      my = -my;
    }
    {
      const l = hyp6(mx, my);
      if (l > 1) {
        mx /= l;
        my /= l;
      }
      const q = Math.min(1, dt * ACC[f.h.w]);
      f.ix = (f.ix || 0) + (mx - (f.ix || 0)) * q;
      f.iy = (f.iy || 0) + (my - (f.iy || 0)) * q;
      gallop(f, mx, my, dt);
      mx = f.ix;
      my = f.iy;
    }
    const ml = hyp6(mx, my);
    if (c?.deus) {
      if (f.dz === 1) f.dq = true;
      if (f.ctl) c.deus = null;
    }
    if (c && f.stun <= 0 && !f.air) {
      if (c.su3 && this.some(f, c.su3) && f.ctl) c.su3 = null;
      if (c.ada && this.adaptar(f) && f.ctl) c.ada = null;
      if (c.tru && this.truque(f, c.tru.ang, c.tru.dist) && f.ctl) c.tru = null;
      if (c.dodge != null && this.dodge(f, c.dodge) && f.ctl) c.dodge = null;
      if (c.sup && this.super(f, c.sup.ang, c.sup.dist) && f.ctl) c.sup = null;
      if (c.fire && this.attack(f, c.fire.ang, c.fire.dist) && f.ctl) c.fire = null;
    }
    for (let i = 0; i < f.q.length; i++) {
      const q = f.q[i];
      q.t -= dt;
      if (q.t <= 0) {
        this.shot(f, q.ang, q.s);
        f.q.splice(i--, 1);
      }
    }
    if (f.cbt > 0) f.cbt -= dt;
    if (f.wind) {
      f.wind.t -= dt;
      if (f.wind.t <= 0) {
        const a = f.wind.a || f.h.atk, g = f.wind.ang, bt = f.wind.m || 1, al = f.gig > 0 ? 1.35 : 1;
        f.wind = null;
        this.ev.push({ e: "claw", x: f.x, y: f.y, ang: g, r: a.range * al, arc: a.arc, id: f.id, n: a.n });
        if (this.ball) {
          const B = this.ball, d = hyp6(B.x - f.x, B.y - f.y);
          if (d < a.range + 0.5 && Math.abs(adiff(Math.atan2(B.y - f.y, B.x - f.x), g)) < a.arc / 2 + 0.2) this.kick(g, 9, f);
        }
        let ac = 0;
        for (const t of [...this.alvos(f)]) {
          const d = hyp6(t.x - f.x, t.y - f.y);
          if (d < a.range * al * (f.boss ? 1.5 : 1) + t.r && (d < 0.7 || Math.abs(adiff(Math.atan2(t.y - f.y, t.x - f.x), g)) < a.arc / 2 + 0.15) && this.los(f.x, f.y, t.x, t.y)) {
            if (t.type === "f" && t.team !== f.team) ac = 1;
            this.hurt(t, a.dmg * bt * this.mul(f), f, { knock: a.kb ?? 2.5, ka: g, ven: a.ven ? a.ven * this.mul(f) : 0, stack: a.stack, burn: a.burn ? a.burn * this.mul(f) : 0 });
          }
        }
        if (ac && f.key === "noel") noelGolpe(this, f, g);
      }
    }
    if (f.jet) this.flame(f, dt, aim);
    const ox = f.x, oy = f.y;
    let sp = f.h.speed * SPD * (f.boss ? 0.72 * CHF[f.bn || 1].v : 1) * (f.slowT > 0 ? 1 - f.slow : 1) * (f.haste > 0 ? 1.28 : 1) * (f.carry >= 6 ? 0.93 : 1) * (f.jet ? f.jet.agua ? 0.85 : 0.62 : 1) * (f.merg ? 1.3 : 1) * (1 + (f.gal || 0)) * (f.wind ? 0.45 : 1) * (f.spin ? 1.15 : 1) * (f.lig > 0 ? 1.08 : 1) * epiK(f, "s") * (f.zap ? 1.6 : 1) * (f.lento > 0 ? 0.5 : 1) * (f.fur > 0 ? 1.1 : 1) * (f.mundo ? 1.2 : 1) * (f.lama ? 0.4 : 1) * (f.est ? 0.35 : 1) * (f.tot > 0 ? 1.15 : 1) * (f.key === "adapta" && f.ad?.vel ? 1.12 : 1) * (ex(f, 1, "caipora") && f.hp < f.maxHp * 0.4 ? 1.22 : 1) * (this.lua(f)?.s || 1) * (f.preso > 0 ? 0 : 1) * (f.boca ? 0.6 : 1) * (f.estd > 0 ? REI.ES : 1) * (f.rR > 0 ? 0 : 1) * kitVel(f);
    f.spd = sp;
    if (f.leap) {
      const l = f.leap;
      l.t += dt;
      const k = Math.min(1, l.t / l.T);
      f.x = l.x0 + (l.x1 - l.x0) * k;
      f.y = l.y0 + (l.y1 - l.y0) * k;
      if (k >= 1 && l.by) {
        const s = l.s;
        f.leap = null;
        this.ev.push({ e: "boom", x: f.x, y: f.y, r: s.r, c: "quake" });
        this.push(f);
        for (const t of [...this.foes(l.by.team)]) if (t === f || hyp6(t.x - f.x, t.y - f.y) < s.r + t.r) this.hurt(t, s.fall * l.m * (t === f ? 1 : 0.75), l.by, { sup: true, stun: t === f ? s.stun : 0.3 });
      } else if (k >= 1) {
        const s = f.leap.s || f.h.sup;
        f.leap = null;
        if (s.moons) this.moons(f, s.moons, f.h.atk);
        if (!s.nb) this.brk(f.x, f.y, s.r * 0.8);
        this.ev.push({ e: "boom", x: f.x, y: f.y, r: s.r, c: "quake" });
        if (s.lava) {
          this.zone_(f, f.x, f.y, s.zona);
          Object.assign(this.zones.at(-1), { n: 0, qt: {} });
          f.stun = 1;
          this.ev.push({ e: "racha", id: f.id, x: f.x, y: f.y, r: s.r });
        }
        for (const t of this.foes(f.team)) {
          const d = hyp6(t.x - f.x, t.y - f.y);
          if (d < s.r + t.r) this.hurt(t, s.dmg * this.mul(f), f, { sup: true, stun: s.stun, knock: 4, ka: Math.atan2(t.y - f.y, t.x - f.x) });
        }
        this.push(f);
      }
    } else if (f.dash) {
      const d = f.dash;
      d.t -= dt;
      f.x += d.vx * dt;
      f.y += d.vy * dt;
      if (d.breaks) this.brk(f.x + d.vx * dt * 2, f.y + d.vy * dt * 2, 0.55);
      this.push(f);
      d.trail -= dt;
      if (d.trail <= 0 && !d.nt) {
        d.trail = 0.07;
        this.zones.push({ id: UID++, kind: "trail", x: f.x, y: f.y, r: d.tz || 0.7, team: f.team, src: f, left: 1.8, t: 1.8, n: 0.3, dmg: (d.tr || 330) * this.mul(f), sup: true });
      }
      for (const t of this.foes(f.team)) if (!d.hit.has(t.id) && hyp6(t.x - f.x, t.y - f.y) < 1.05) {
        d.hit.add(t.id);
        this.hurt(t, d.dmg, f, { sup: true, knock: d.knock, stun: d.stun, ka: d.ang + (this.r() < 0.5 ? 0.5 : -0.5) });
      }
      if (d.car) {
        for (const t of this.foes(f.team, 1)) if (t.type === "f" && d.hit.has(t.id) && !t.boss && t.alive && !d.car.includes(t) && !(t.inv > 0) && !(t.dodgeT > 0)) d.car.push(t);
        const cx = Math.cos(d.ang), cy = Math.sin(d.ang);
        for (const t of d.car) if (t.alive && !t.leap && !t.eng) {
          const px = t.x, py = t.y;
          let dx = f.x + cx * 0.95 - t.x, dy = f.y + cy * 0.95 - t.y;
          const q = hyp6(dx, dy);
          if (q > 0.5) {
            dx *= 0.5 / q;
            dy *= 0.5 / q;
          }
          t.x += dx;
          t.y += dy;
          t.stun = Math.max(t.stun, 0.12);
          this.push(t);
          if (this.wall(t.x, t.y)) {
            t.x = px;
            t.y = py;
          }
        }
        if (hyp6(f.x - ox, f.y - oy) < hyp6(d.vx, d.vy) * dt * 0.35 && d.t > 0.03) {
          d.t = 0;
          d.bateu = 1;
          this.ev.push({ e: "thud", x: f.x, y: f.y, id: f.id });
        }
        if (d.t <= 0) {
          this.ev.push({ e: "launch", x: f.x + cx, y: f.y + cy, r: 1.5, id: f.id });
          for (const t of d.car) if (t.alive && !(t.inv > 0) && !t.eng) {
            this.hurt(t, 120 * d.m, f, { sup: true });
            if (t.alive) {
              Object.assign(t, { jet: null, wind: null, spin: null, charm: null, dash: null, boca: null, whirl: 0, q: [], kx: cx * 9, ky: cy * 9 });
              t.air = { t: 0, T: d.s.up, src: f, d: d.s.fall * d.m * (d.bateu ? 1.25 : 1), s: d.s.stun };
            }
          }
        }
      }
      if (d.t <= 0) f.dash = null;
    } else if (f.dodgeT > 0) {
      f.x += f.dvx * dt;
      f.y += f.dvy * dt;
      this.push(f, f.h.swim);
    } else if (f.stun <= 0 && !f.air) {
      if (f.whirl > 0) {
        f.whirl -= dt;
        sp *= 1.7;
        f.wt -= dt;
        const s = f.h.sup;
        for (const t of this.foes(f.team, 1)) if (t.type === "f" && !t.boss && t.inv <= 0) {
          const dx = f.x - t.x, dy = f.y - t.y, d = hyp6(dx, dy);
          if (d < s.r * (f.wr || 1) + 1 && d > 0.6) {
            t.x += dx / d * 2.4 * dt;
            t.y += dy / d * 2.4 * dt;
            this.push(t, t.h.swim);
          }
        }
        if (f.wt <= 0) {
          f.wt = 0.25;
          f.reveal = Math.max(f.reveal, 1.2);
          for (const t of this.foes(f.team)) if (hyp6(t.x - f.x, t.y - f.y) < s.r * (f.wr || 1) + t.r) {
            if (s.steal && t.type === "f" && !t.boss && t.ammo > 0) {
              const k = Math.min(t.ammo, s.steal);
              t.ammo -= k;
              f.ammo = Math.min(3, f.ammo + k);
            }
            this.hurt(t, s.dmg * this.mul(f), f, { sup: true, knock: 1.5, ka: Math.atan2(t.y - f.y, t.x - f.x) + 1.4 });
          }
        }
        if (f.whirl <= 0 && !f.h.swim && this.tile(f.x, f.y) === 3) [f.x, f.y] = this.free(f.x, f.y);
      }
      f.x += mx * sp * dt;
      f.y += my * sp * dt;
      if (ml > 0.1 && f.face <= 0 && !f.jet) f.ang += adiff(Math.atan2(my, mx), f.ang) * Math.min(1, dt * 8);
    }
    if (f.kx || f.ky) {
      f.x += f.kx * dt;
      f.y += f.ky * dt;
      const k = Math.exp(-7 * dt);
      f.kx *= k;
      f.ky *= k;
      if (hyp6(f.kx, f.ky) < 0.1) f.kx = f.ky = 0;
    }
    if (!f.leap && !f.eng) {
      if (hyp6(f.x - ox, f.y - oy) > 0.35) {
        const m = hyp6(f.x - ox, f.y - oy);
        f.x = ox + (f.x - ox) / m * 0.35;
        f.y = oy + (f.y - oy) / m * 0.35;
      }
      this.push(f, f.whirl > 0 || f.h.swim);
    }
    f.vx = (f.x - ox) / dt;
    f.vy = (f.y - oy) / dt;
    f.mv = hyp6(f.vx, f.vy);
    if (f.gal > 0 && f.mv < f.h.speed * SPD * 0.8 && !f.dash) {
      f.gal = 0;
      f.ga = null;
    }
    f.bush = this.tile(f.x, f.y) === 4 && !f.leap && !f.h.fly;
    if (!f.mundo?.so) {
      for (const it of this.items) if (it.age > 0.45 && !it.got && !f.leap && hyp6(it.x - f.x, it.y - f.y) < 0.95) {
        if (it.k === "alma") {
          domPega(this, f, it);
          continue;
        }
        if (it.k === "pres") {
          noelPega(this, f, it);
          continue;
        }
        if (it.k === "faca") {
          if (it.own === f && dm3(it.own) === dm3(f)) {
            it.got = f;
            f.faca = 8;
            this.ev.push({ e: "pick", k: "faca", x: it.x, y: it.y, id: f.id });
          }
          continue;
        }
        if (it.k === "luz" && f.carry >= 10 || it.k === "caju" && (f.hp >= f.maxHp || f.boss)) continue;
        it.got = f;
        if (it.k === "luz") f.carry++;
        else if (it.k === "caju") this.heal(f, f.maxHp * 0.4, f);
        else {
          for (const g of this.M.sob ? this.fs.filter((g2) => g2.alive && g2.team === f.team && g2.type === "f") : [f]) {
            g.power++;
            const m = g.hpBase * 0.1;
            g.maxHp += m;
            g.hp += m;
          }
        }
        this.ev.push({ e: "pick", k: it.k, x: it.x, y: it.y, id: f.id });
      }
    }
    if (this.lamp && f.carry && !f.mundo?.so) {
      const l = this.lamp[f.team];
      if (hyp6(l.x - f.x, l.y - f.y) < 2.1) {
        f.depT -= dt;
        if (f.depT <= 0) {
          f.depT = 0.16;
          f.carry--;
          f.st.dep++;
          this.score[f.team]++;
          this.ev.push({ e: "dep", x: f.x, y: f.y, lx: l.x, ly: l.y, team: f.team, id: f.id });
        }
      }
    }
  }
  // o mergulho do boto: some no chão, arrasta quem passar por cima e, se apertar de novo, sobe num redemoinho
  mergulha(f, dt) {
    const z = f.merg, s = f.h.sup;
    if (z.net) {
      f.fan = true;
      return;
    }
    z.t -= dt;
    if (z.lt > 0) {
      const q = Math.min(dt, z.lt);
      z.lt -= dt;
      f.x = clamp(f.x + z.lx * q, 0.6, this.W - 0.6);
      f.y = clamp(f.y + z.ly * q, 0.6, this.H - 0.6);
    }
    f.inv = Math.max(f.inv, 0.15);
    f.reveal = 0;
    f.fan = true;
    f.combat = 0;
    if (!z.pegos.length) {
      for (const t of this.foes(f.team, 1)) if (!z.pegos.length && t.type === "f" && t.team !== f.team && !t.boss && !t.arr && !(t.inv > 0) && !t.merg && hyp6(t.x - f.x, t.y - f.y) < 0.55 + t.r) {
        t.arr = z;
        z.t = Math.min(z.t, 3.5);
        if (this.ball?.dono === t) this.ball.dono = null;
        Object.assign(t, { dash: null, jet: null, wind: null, spin: null, charm: null, boca: null, whirl: 0, q: [], kx: 0, ky: 0 });
        z.pegos.push(t);
        this.ev.push({ e: "pega", x: t.x, y: t.y, id: t.id });
      }
    }
    z.pegos = z.pegos.filter((t) => t.alive && t.arr === z);
    z.pegos.forEach((t, i) => {
      const a = i * 2.1 + z.t * 3;
      t.x = t.px = f.x + Math.cos(a) * 0.35;
      t.y = t.py = f.y + Math.sin(a) * 0.35;
      t.stun = Math.max(t.stun, 0.15);
      t.reveal = 0.3;
    });
    z.n -= dt;
    if (z.n <= 0) {
      z.n += 0.5;
      for (const t of z.pegos) this.hurt(t, s.dmg * z.m, f, { sup: true, dot: true });
    }
    if (z.t <= 0 || !f.alive) this.emerge(f, f.alive);
  }
  emerge(f, boom) {
    const z = f.merg;
    if (!z) return;
    f.merg = null;
    f.fan = false;
    f.inv = Math.max(f.inv, 0.3);
    if (this.solid(f.x, f.y)) {
      const [x, y] = this.free(f.x, f.y);
      f.x = f.px = x;
      f.y = f.py = y;
    }
    const s = f.h.sup, big = f.ex & 4 ? 1.25 : 1;
    for (const t of z.pegos) if (t.arr === z) {
      t.arr = null;
      t.stun = 0;
      if (this.solid(t.x, t.y)) {
        const [x, y] = this.free(t.x, t.y);
        t.x = t.px = x;
        t.y = t.py = y;
      }
      if (!boom) {
        const a = this.r() * TAU;
        t.kx = Math.cos(a) * 5;
        t.ky = Math.sin(a) * 5;
      }
    }
    if (f.alive) {
      for (const t of this.foes(f.team, 1)) if (hyp6(t.x - f.x, t.y - f.y) < 2.4 + t.r) this.hurt(t, (s.ed || 520) * z.m, f, { sup: true, knock: 7, ka: Math.atan2(t.y - f.y, t.x - f.x) });
      this.ev.push({ e: "boom", x: f.x, y: f.y, r: 2.4, c: "water" });
    }
    if (boom && f.alive) {
      this.zones.push({ id: UID++, kind: "redemoinho", x: f.x, y: f.y, r: s.r * big, team: f.team, src: f, left: s.wT * big, t: s.wT * big, n: 0.5, dmg: s.wd * z.m, pull: 3.4, slow: 0.35, sup: true });
      this.ev.push({ e: "boom", x: f.x, y: f.y, r: s.r * big, c: "water" });
    }
    this.ev.push({ e: "emerge", x: f.x, y: f.y, id: f.id });
  }
  // a boca da barriga: mastiga, depois cospe para onde ele está virado
  mastiga(f, dt) {
    const z = f.boca, v = z.v, s = z.s;
    if (!v.alive || v.eng !== z) {
      f.boca = null;
      return;
    }
    v.x = v.px = f.x;
    v.y = v.py = f.y;
    v.stun = Math.max(v.stun, 0.15);
    v.reveal = 0.3;
    f.combat = 0;
    z.t -= dt;
    z.n -= dt;
    if (z.n <= 0) {
      z.n += 0.4;
      this.hurt(v, s.dmg * z.m, f, { sup: true, dot: true });
      if (!v.alive || v.eng !== z) {
        f.boca = null;
        return;
      }
    }
    if (z.t <= 0) {
      f.boca = null;
      v.eng = null;
      let d = s.far;
      while (d > 1 && this.solid(f.x + Math.cos(f.ang) * d, f.y + Math.sin(f.ang) * d)) d -= 0.5;
      const [x, y] = this.free(clamp(f.x + Math.cos(f.ang) * d, 0.6, this.W - 0.6), clamp(f.y + Math.sin(f.ang) * d, 0.6, this.H - 0.6));
      v.stun = 0;
      v.leap = { x0: f.x, y0: f.y, x1: x, y1: y, t: 0, T: 0.5, by: f, s, m: z.m };
      f.face = 0.5;
      this.ev.push({ e: "cospe", x: f.x, y: f.y, ang: f.ang, id: f.id });
    }
  }
  mech(f, dt) {
    const k = f.key;
    reiPasso(this, f, dt);
    if (f.boca) this.mastiga(f, dt);
    if (f.merg) this.mergulha(f, dt);
    if (f.h.atk.kind === "agua") {
      f.agua ??= 1;
      if (f.jet?.agua) {
        f.agua = Math.max(0, f.agua - dt / 2.5);
        if (f.agua <= 0) f.jet = null;
      } else f.agua = Math.min(1, f.agua + dt / (this.tile(f.x, f.y) === 3 ? 1.2 : 5) * (ex(f, 1, "boto") ? 1.3 : 1));
      f.ammo = f.agua * 3;
    }
    if (f.rast > 0) {
      f.rast -= dt;
      f.rt -= dt;
      const z = f.h.sup.zone;
      if (f.rt <= 0 && z && f.mv > 0.5) {
        f.rt = 0.27;
        this.zone_(f, f.x, f.y, z);
        const n2 = this.zones.at(-1);
        n2.n = 0.2;
        n2.a = Math.atan2(f.vy, f.vx) + Math.PI;
      }
    }
    if (this.moon && (f.h.form || k) === "eclipse" && f.dz == null) {
      this.ecl ||= this.qualEcl();
      f.dz = 1;
    }
    if (f.dq && this.deus(f)) f.dq = false;
    if (this.moon && (k === "lobis" || k === "lobo") && !f.leap) {
      setForm(f, "lobocheia");
      f.form = 1e6;
      f.ammo = 3;
      f.inv = Math.max(f.inv, 1.6);
      this.ev.push({ e: "form", id: f.id, k: "lobocheia", x: f.x, y: f.y });
    }
    if (f.kazo) {
      const z = f.kazo;
      z.t -= dt;
      z.n -= dt;
      if (z.n <= 0) {
        z.n += 1;
        this.hurt(f, z.d, z.src, { dot: true, sup: true });
        if (!f.alive) return;
      }
      if (z.t <= 0) f.kazo = null;
    }
    if (f.h.fly && !f.leap && this.wall(f.x, f.y)) {
      f.ow = (f.ow || 0) + dt;
      if (f.ow > 0.9) {
        f.ow = 0;
        [f.x, f.y] = this.free(f.x, f.y);
      }
    } else f.ow = 0;
    if (f.h.aura) {
      f.au = (f.au || 0) + dt;
      if (f.au > 0.6) {
        f.au = 0;
        for (const g of this.fs) if (g !== f && g.alive && g.team === f.team && hyp6(g.x - f.x, g.y - f.y) < 3.6) this.heal(g, g.maxHp * f.h.aura, f);
      }
    }
    if (f.ex & 1) {
      f.dm = (f.dm || 0) - dt;
      if (f.dm <= 0) {
        f.dm = 0.6;
        if (k === "iara" && (this.tile(f.x, f.y) === 3 || this.zones.some((z) => z.kind === "pool" && z.team === f.team && hyp6(z.x - f.x, z.y - f.y) < z.r))) this.heal(f, f.maxHp * 0.025, f);
        if ((f.h.form || k) === "lobis") {
          for (const t of this.foes(f.team, 1)) if (t.type === "f" && t.hp < t.maxHp * 0.35 && hyp6(t.x - f.x, t.y - f.y) < 9) t.reveal = Math.max(t.reveal, 0.8);
        }
      }
    }
    if (k === "iara" && this.tile(f.x, f.y) === 3) {
      f.haste = Math.max(f.haste, 0.12);
    }
    if (k === "curupira") f.amb = f.bush && f.face <= 0 ? Math.min(1, (f.amb || 0) + dt) : 0;
    if (f.form > 0) {
      f.form -= dt;
      if (f.form <= 0 && !f.h.perm && !f.dash && !f.jet && !f.leap && !(f.whirl > 0)) {
        clr(f);
        f.sc = 0.35;
        if (this.wall(f.x, f.y)) [f.x, f.y] = this.free(f.x, f.y);
        this.ev.push({ e: "form", id: f.id, k: f.key, x: f.x, y: f.y });
      } else if (f.form <= 0) f.form = 0.01;
    }
    if (f.air) {
      const a = f.air;
      a.t += dt;
      f.vx = f.vy = 0;
      if (a.t >= a.T) {
        f.air = null;
        f.stun = Math.max(f.stun, a.s);
        f.reveal = Math.max(f.reveal, a.s);
        this.ev.push({ e: "thud", x: f.x, y: f.y, id: f.id });
        this.hurt(f, a.d, a.src, { sup: true });
      }
    }
    if (f.spin) {
      const q = f.spin, s = f.h.sup, m = this.mul(f);
      q.t -= dt;
      f.reveal = 0.4;
      f.combat = 0;
      if (q.t <= 0 || !f.alive) {
        f.spin = null;
        return;
      }
      const u = 1 - q.t / s.T, R2 = 1.3 + (s.r - 1.3) * Math.sin(Math.min(1, u * 1.15) * Math.PI * 0.5);
      q.R = R2;
      for (const p of this.ps) if (p.team !== f.team && !p.sup && !p.dead && hyp6(p.x - f.x, p.y - f.y) < R2) {
        p.dead = true;
        this.ev.push({ e: "puff", x: p.x, y: p.y, art: p.art });
      }
      q.n -= dt;
      if (q.n <= 0) {
        q.n += 0.3;
        for (const t of this.foes(f.team)) if (hyp6(t.x - f.x, t.y - f.y) < R2 + t.r) this.hurt(t, s.dmg * m, f, { sup: true, knock: 1.2, ka: Math.atan2(t.y - f.y, t.x - f.x) + 1.3 });
        for (const g of this.fs) if (g !== f && g.alive && g.team === f.team && hyp6(g.x - f.x, g.y - f.y) < R2 + 0.6) this.heal(g, s.heal * m, f);
        if (this.ball && hyp6(this.ball.x - f.x, this.ball.y - f.y) < R2) this.kick(Math.atan2(this.ball.y - f.y, this.ball.x - f.x), 4, f);
      }
    }
  }
  flame(f, dt, aim) {
    const j = f.jet, s = j.agua ? f.h.atk : f.h.sup.kind === "caos" ? { range: 6.4, arc: 0.75, dmg: 300, burn: 0 } : f.h.sup, R2 = s.range * (f.boss ? 1.35 : 1);
    j.t -= dt;
    if (j.t <= 0) {
      f.jet = null;
      return;
    }
    f.reveal = Math.max(f.reveal, 0.3);
    f.combat = 0;
    let a = j.agua ? j.ang : aim;
    if (a == null) {
      let bd = R2 + 2;
      for (const t of this.foes(f.team)) {
        if (t.type === "f" && !this.visible(t, f.team)) continue;
        const d = hyp6(t.x - f.x, t.y - f.y);
        if (d < bd) {
          bd = d;
          a = Math.atan2(t.y - f.y, t.x - f.x);
        }
      }
    }
    if (a != null) f.ang = j.agua ? a : f.ang + clamp(adiff(a, f.ang), -3.6 * dt, 3.6 * dt);
    j.n -= dt;
    j.e -= dt;
    if (j.n <= 0) {
      j.n += 0.2;
      const hit = (t) => {
        const d = hyp6(t.x - f.x, t.y - f.y);
        return d < R2 + t.r && (d < 0.9 || Math.abs(adiff(Math.atan2(t.y - f.y, t.x - f.x), f.ang)) < s.arc / 2 + 0.1) && this.los(f.x, f.y, t.x, t.y);
      };
      for (const t of this.foes(f.team)) if (hit(t)) {
        if (j.agua) {
          this.hurt(t, s.dmg * this.mul(f), f, { knock: 0.7, ka: f.ang });
          if (t.type === "f" && !t.boss) {
            t.slow = Math.max(t.slowT > 0 ? t.slow : 0, 0.15);
            t.slowT = Math.max(t.slowT || 0, 0.35);
          }
        } else this.hurt(t, s.dmg * this.mul(f), f, { sup: true, burn: s.burn * this.mul(f) });
      }
      if (this.ball && hit(this.ball)) this.kick(f.ang, 2.5, f);
    }
    if (j.e <= 0) {
      j.e = 0.55;
      let d = R2 * 0.7;
      while (d > 1 && !this.los(f.x, f.y, f.x + Math.cos(f.ang) * d, f.y + Math.sin(f.ang) * d)) d -= 0.5;
      this.zones.push({ id: UID++, kind: "ember", x: f.x + Math.cos(f.ang) * d, y: f.y + Math.sin(f.ang) * d, r: 1.25, team: f.team, src: f, left: 2.4, t: 2.4, n: 0.3, dmg: 210 * this.mul(f), sup: true });
    }
  }
  projectiles(dt) {
    for (const p of this.ps) {
      if (p.dead) continue;
      if (p.rei) {
        reiEspada(this, p, dt);
        continue;
      }
      if (p.cob != null) {
        p.trT -= dt;
        p.ct = (p.ct || 0) + dt;
        const v = hyp6(p.vx, p.vy), a = Math.atan2(p.vy, p.vx) + Math.cos(p.ct * 9) * 2.6 * dt;
        p.vx = Math.cos(a) * v;
        p.vy = Math.sin(a) * v;
        if (p.trT <= 0) {
          p.trT = 0.11;
          this.zones.push({ id: UID++, kind: "trail", x: p.x, y: p.y, r: 0.75, team: p.team, src: p.src, left: 2.6, t: 2.6, n: 0.25, dmg: p.tr, sup: true });
        }
      }
      if (p.seek != null && !p.back) {
        if (this.baile(p, dt)) continue;
      }
      if (p.back) {
        const s = p.src;
        const d = hyp6(s.x - p.x, s.y - p.y);
        if (d < 0.5 || !s.alive) {
          p.dead = true;
          if (s.h?.atk.one && s.alive) {
            s.ammo = 1;
            s.haste = Math.max(s.haste, 0.9);
            if (ex(s, 1, "boto")) this.heal(s, s.maxHp * 0.05, s);
            this.ev.push({ e: "catch", x: s.x, y: s.y, id: s.id });
          }
          continue;
        }
        const v = tem(p.src, "cheia") ? 14 : 11.5;
        p.vx = (s.x - p.x) / d * v;
        p.vy = (s.y - p.y) / d * v;
      }
      const L2 = hyp6(p.vx, p.vy) * dt;
      p.go += L2;
      p.left -= L2;
      const nx = p.x + p.vx * dt, ny = p.y + p.vy * dt;
      if (p.breaks) this.brk(nx, ny, 0.55);
      else if (!p.back && this.wall(nx, ny)) {
        if (p.bounce > 0) {
          p.bounce--;
          const bx = this.wall(nx, p.y), by = this.wall(p.x, ny);
          if (bx || !by) p.vx *= -1;
          if (by || !bx) p.vy *= -1;
          p.left = Math.max(p.left, p.cob != null ? 2.5 : 3.5);
          this.ev.push({ e: "bnc", x: p.x, y: p.y });
          p.hit.clear();
          continue;
        }
        if (p.boomer) {
          p.back = true;
          p.hit.clear();
          continue;
        }
        p.dead = true;
        this.ev.push({ e: "puff", x: p.x, y: p.y, art: p.art });
        continue;
      }
      p.x = nx;
      p.y = ny;
      if (this.ball && !p.hit.has("b") && hyp6(this.ball.x - p.x, this.ball.y - p.y) < this.ball.r + p.r) {
        p.hit.add("b");
        this.kick(Math.atan2(p.vy, p.vx), p.sup ? 14 : 11 / (p.src.h?.atk.n > 1 && p.src.h.atk.kind !== "shot" ? 1.9 : 1) * 0.6, p.src);
      }
      for (const t of this.foes(p.team)) {
        if (p.hit.has(t.id) || hyp6(t.x - p.x, t.y - p.y) > t.r + p.r + 0.05 || p.src && dm3(p.src) !== dm3(t)) continue;
        p.hit.add(t.id);
        const d = p.dmg * (p.far ? 1 + (p.far - 1) * Math.min(1, p.go / p.range) : 1);
        this.hurt(t, d, p.src, { pj: true, sup: p.sup, burn: p.burn, ven: p.ven, knock: p.knock, stun: p.stun, ka: Math.atan2(p.vy, p.vx) });
        if (p.charm && t.type === "f" && t.alive && !(t.inv > 0) && !(t.dodgeT > 0)) {
          t.charm = { t: p.charm * (t.boss ? 0.3 : 1), src: p.src };
          t.jet = t.wind = t.boca = null;
          t.whirl = 0;
          t.q = [];
          t.reveal = p.charm;
          this.ev.push({ e: "song", x: t.x, y: t.y, r: 1.8 });
        }
        if (p.dm) domHit(this, p, t);
        if (!p.pierce) {
          p.dead = true;
          break;
        }
      }
      if (p.heal && !p.dead) {
        for (const g of this.fs) if (g.alive && g !== p.src && g.team === p.team && !p.hit.has(g.id) && hyp6(g.x - p.x, g.y - p.y) < 0.9) {
          p.hit.add(g.id);
          this.heal(g, p.heal, p.src);
        }
      }
      if (p.left <= 0 && !p.back && !p.dead) {
        if (p.boomer) {
          p.back = true;
          p.hit.clear();
        } else {
          p.dead = true;
          this.ev.push({ e: "fade", x: p.x, y: p.y, art: p.art });
        }
      }
    }
    this.ps = this.ps.filter((p) => !p.dead);
    for (const l of this.lobs) {
      l.t += dt;
      if (l.t < l.T) continue;
      l.dead = true;
      if (l.nl) {
        noelCai(this, l);
        continue;
      }
      if (l.zone) {
        this.zone_(l.src, l.x1, l.y1, l.zone);
        this.ev.push({ e: "boom", x: l.x1, y: l.y1, r: l.r, c: "water" });
        continue;
      }
      if (!l.mix) this.ev.push({ e: "boom", x: l.x1, y: l.y1, r: l.r, c: l.el != null ? "pocao" + l.el : l.art === "rocha" ? "quake" : l.art === "raio" ? "raio" : "jaca" });
      if (l.mix) {
        const q = l.mix;
        this.ev.push({ e: "boom", x: l.x1, y: l.y1, r: q.r, c: "caldeirao" });
        this.zones.push({ id: UID++, kind: "mistura", x: l.x1, y: l.y1, r: q.r, team: l.team, src: l.src, left: q.T, t: q.T, n: 0.5, dmg: q.d, ent: q.d * 1.2, slow: 0.2, sup: true, den: /* @__PURE__ */ new Set(), cal: q.c ? 1 : 0, cor: q.cor || 0 });
        continue;
      }
      if (l.pedra) {
        this.ev.push({ e: "boom", x: l.x1, y: l.y1, r: l.r, c: "quake" });
        for (const t of this.foes(l.team)) {
          if (hyp6(t.x - l.x1, t.y - l.y1) >= l.r + t.r * 0.6) continue;
          this.hurt(t, l.dmg, l.src, { sup: true, stun: t.boss ? 0.6 : l.pedra });
          if (t.type === "f" && !t.boss) {
            t.pedra = l.pedra;
            t.dash = t.leap = t.wind = null;
          }
        }
        continue;
      }
      if (l.el != null) {
        for (const t of this.foes(l.team)) {
          if (hyp6(t.x - l.x1, t.y - l.y1) >= l.r + t.r * 0.6) continue;
          const op = { pj: true, knock: 1.2, ka: Math.atan2(t.y - l.y1, t.x - l.x1) }, mp = l.src && (l.src.pat === "epico" || l.src.arm === "epico");
          if (l.el === 1) op.burn = l.dmg * (l.ex & 1 ? 0.75 : 0.5);
          if (l.el === 0) op.ven = l.dmg * 0.38;
          this.hurt(t, l.dmg, l.src, op);
          if (mp) {
            if (l.el === 1 && t.burn) t.burn.t *= 1.35;
            if (l.el === 0 && t.ven) t.ven.t *= 1.35;
          }
          if (l.el === 2 && t.type === "f" && !t.boss) {
            t.slow = 0.45;
            t.slowT = mp ? 2.3 : 1.8;
          }
        }
        continue;
      }
      this.blast(l.x1, l.y1, l.r + 0.4, 9, l.src);
      for (const t of this.foes(l.team)) {
        const d = hyp6(t.x - l.x1, t.y - l.y1);
        if (d < l.r + t.r * 0.6 && t.type === "f" && !t.boss && l.art === "jaca") {
          t.slow = 0.35;
          t.slowT = 1.5;
        }
        if (d < l.r + t.r * 0.6) this.hurt(t, l.dmg, l.src, { pj: true, sup: l.sup, knock: 3, ka: Math.atan2(t.y - l.y1, t.x - l.x1) });
      }
    }
    this.lobs = this.lobs.filter((l) => !l.dead);
    for (const z of this.zones) {
      z.left -= dt;
      z.n -= dt;
      if (z.follow) {
        if (!z.src.alive) z.left = 0;
        z.x = z.src.x;
        z.y = z.src.y;
      }
      if (z.pull) {
        for (const t of this.foes(z.team, 1)) if (t.type === "f" && !t.boss && t.inv <= 0 && dm3(t) === dm3(z.src)) {
          const dx = z.x - t.x, dy = z.y - t.y, d = hyp6(dx, dy);
          if (d < z.r + 0.3 && d > 0.2) {
            t.x += dx / d * z.pull * dt;
            t.y += dy / d * z.pull * dt;
            this.push(t, t.h.swim);
            t.slow = z.slow;
            t.slowT = 0.2;
          }
        }
      }
      if (z.slow && !z.pull || z.conf) {
        for (const t of this.foes(z.team, 1)) if (t.type === "f" && t.inv <= 0 && dm3(t) === dm3(z.src) && hyp6(t.x - z.x, t.y - z.y) < z.r + t.r * 0.5) {
          if (z.slow) {
            t.slow = z.slow;
            t.slowT = 0.25;
          }
          if (z.conf && !t.boss) t.conf = z.conf;
        }
      }
      if (z.den) {
        const ag = /* @__PURE__ */ new Set();
        for (const t of this.foes(z.team)) if (hyp6(t.x - z.x, t.y - z.y) < z.r + t.r * 0.5) {
          ag.add(t.id);
          if (!z.den.has(t.id) && t.alive) this.hurt(t, z.ent || z.dmg, z.src, { sup: true });
        }
        z.den = ag;
      }
      if (z.n <= 0 && z.kind === "lava") {
        z.n += 0.5;
        const q = {};
        for (const t of this.foes(z.team)) if (hyp6(t.x - z.x, t.y - z.y) < z.r + t.r * 0.5) {
          const n2 = z.qt?.[t.id] || 0;
          q[t.id] = n2 + 1;
          this.hurt(t, z.dmg * (1 + 0.35 * n2), z.src, { sup: true, dot: true });
        }
        z.qt = q;
      }
      if (z.n <= 0) {
        z.n += 0.5;
        for (const t of this.foes(z.team)) if (hyp6(t.x - z.x, t.y - z.y) < z.r + t.r * 0.5) this.hurt(t, z.dmg, z.src, { sup: true, dot: z.kind === "trail" || z.kind === "ember" });
        if (z.heal) {
          for (const g of this.fs) if (g !== z.src && g.alive && g.team === z.team && hyp6(g.x - z.x, g.y - z.y) < z.r) this.heal(g, z.heal, z.src);
        }
      }
    }
    this.zones = this.zones.filter((z) => z.left > 0);
    this.recarnados(dt);
    for (const f of this.fs) this.vidaForma(f);
    this.ceifadores(dt);
    this.zumbis(dt);
    for (const t of this.totems) if (t.mk && !t.rm && !t.zb && !t.gu && !t.cp) {
      t.cd -= dt;
      t.life -= dt;
      if (t.life <= 0 || !t.alive) {
        t.alive = false;
        this.ev.push({ e: "fade", x: t.x, y: t.y, art: "lua" });
        continue;
      }
      let b = null, bd = 10;
      for (const e of this.foes(t.team, 1)) {
        const d2 = hyp6(e.x - t.x, e.y - t.y);
        if (d2 < bd && this.visible(e, t.team)) {
          bd = d2;
          b = e;
        }
      }
      const q = b || t.owner, d = hyp6(q.x - t.x, q.y - t.y) || 1;
      t.ang = Math.atan2(q.y - t.y, q.x - t.x);
      if (d > (b ? 1.25 : 2.2)) {
        const v = 4.3 * SPD * dt, nx = t.x + (q.x - t.x) / d * v, ny = t.y + (q.y - t.y) / d * v;
        if (!this.wall(nx, t.y)) t.x = nx;
        if (!this.wall(t.x, ny)) t.y = ny;
      } else if (b && t.cd <= 0) {
        t.cd = 0.75;
        this.ev.push({ e: "claw", x: t.x, y: t.y, ang: t.ang, r: 1.6, arc: 1.2 });
        this.hurt(b, t.dmg, t, { knock: 1, ka: t.ang, sup: true });
      }
    }
    for (const t of this.totems) if (t.cas) {
      if (!t.pr.alive || t.pr.cas !== t) {
        t.alive = false;
        continue;
      }
      t.pr.preso = 0.2;
      t.pr.reveal = Math.max(t.pr.reveal, 0.2);
      t.hp -= t.g * dt;
      if (t.hp <= 0) this.estoura(t);
    }
    for (const t of this.totems) {
      if (t.mk || t.cas || t.dom) continue;
      t.cd -= dt;
      t.hp -= t.maxHp * dt / 22;
      if (t.hp <= 0) t.alive = false;
      if (t.cd <= 0 && t.alive) {
        let b = null, bd = t.reach;
        for (const e of this.foes(t.team, 1)) {
          const d = hyp6(e.x - t.x, e.y - t.y);
          if (d < bd && this.visible(e, t.team) && this.los(t.x, t.y, e.x, e.y)) {
            bd = d;
            b = e;
          }
        }
        if (b) {
          t.cd = t.rate;
          t.ang = Math.atan2(b.y - t.y, b.x - t.x);
          this.shot(t, t.ang, { speed: 13, range: t.reach + 1, dmg: t.dmg, r: 0.2, art: "seed" });
          this.ev.push({ e: "tot", x: t.x, y: t.y });
        }
      }
    }
    this.totems = this.totems.filter((t) => t.alive);
    this.crates = this.crates.filter((c) => c.alive);
  }
  // o chapéu do baile escolhe sozinho a próxima pessoa
  baile(p, dt) {
    const f = p.src;
    p.sT -= dt;
    p.wt -= dt;
    if (p.seek <= 0 || p.sT <= 0 || !f.alive) {
      p.seek = null;
      p.back = true;
      p.hit.clear();
      return false;
    }
    let b = null, bd = 8.5;
    const ver = (t, k) => {
      if (t === p.lt && p.wt > 0) return;
      const d = hyp6(t.x - p.x, t.y - p.y) + k + (t === p.lt ? 4 : 0);
      if (d < bd) {
        bd = d;
        b = t;
      }
    };
    for (const t of this.foes(p.team, 1)) if (!(t.inv > 0)) ver(t, 0);
    for (const g of this.fs) if (g !== f && g.alive && g.team === p.team && g.hp < g.maxHp * 0.95 && !g.eng) ver(g, g.hp < g.maxHp * 0.5 ? -2 : 1);
    if (b) {
      const a = Math.atan2(p.vy, p.vx), q = clamp(adiff(Math.atan2(b.y - p.y, b.x - p.x), a), -11 * dt, 11 * dt);
      p.vx = Math.cos(a + q) * p.sv;
      p.vy = Math.sin(a + q) * p.sv;
    }
    p.x = clamp(p.x + p.vx * dt, 0.3, this.W - 0.3);
    p.y = clamp(p.y + p.vy * dt, 0.3, this.H - 0.3);
    p.go += p.sv * dt;
    if (!b && p.go > p.range) {
      p.seek = 0;
      return true;
    }
    if (b && hyp6(b.x - p.x, b.y - p.y) < b.r + p.r) {
      p.lt = b;
      p.wt = 0.45;
      p.seek--;
      if (b.team === p.team) this.heal(b, p.heal, f);
      else this.hurt(b, p.dmg, f, { pj: true, sup: true, knock: 1.2, ka: Math.atan2(p.vy, p.vx) });
      this.ev.push({ e: "bnc", x: p.x, y: p.y });
    }
    return true;
  }
  kick(a, v, f) {
    const b = this.ball;
    if (b.dono) return;
    b.vx = b.vx * 0.4 + Math.cos(a) * v;
    b.vy = b.vy * 0.4 + Math.sin(a) * v;
    if (f) b.last = f.owner || f;
    this.ev.push({ e: "kick", x: b.x, y: b.y, v });
  }
  blast(x, y, r, v, f) {
    const b = this.ball;
    if (b && hyp6(b.x - x, b.y - y) < r + 0.3) this.kick(Math.atan2(b.y - y, b.x - x), v, f);
  }
  dumb(f) {
    const k = Math.sin(this.time * 1.1 + f.i * 2);
    return f.i % 2 ? { mx: 0, my: k > 0 ? 0.55 : -0.55 } : { mx: 0, my: 0 };
  }
  // o chefão sobe de nível a cada minuto: mais rápido, mais forte, mais esperto e mais bravo
  bossy(f, dt) {
    const nv = Math.min(3, 1 + (this.time / 60 | 0));
    if (nv !== (f.bn || 1)) {
      f.bn = nv;
      const q = CHF[nv];
      f.lm = (f.lm0 ??= f.lm) * q.d;
      f.df = Math.min(0.95, (f.df0 ??= f.df) + q.i);
      f.ammo = 3;
      f.stomp = 1.2;
      f.inv = Math.max(f.inv || 0, 1);
      f.face = 1;
      this.ev.push({ e: "chefe", id: f.id, x: f.x, y: f.y, n: nv });
      for (const t of this.fs) if (t.alive && t.team !== f.team && hyp6(t.x - f.x, t.y - f.y) < 4.5) {
        const a = Math.atan2(t.y - f.y, t.x - f.x);
        t.kx += Math.cos(a) * 9;
        t.ky += Math.sin(a) * 9;
      }
    }
    if (f.charm || f.air || f.cas || f.arr || f.eng || f.gelo > 0 || f.preso > 0 || f.pedra || f.cego > 0 || f.kazo) {
      f.charm = f.air = f.arr = f.kazo = null;
      f.gelo = f.preso = f.pedra = f.cego = 0;
    }
    if (f.ammo < 3) f.ammo = Math.min(3, f.ammo + dt / f.h.reload * (CHF[nv].r - 1));
    if (f.stun <= 0 && !f.leap) this.brk(f.x, f.y, 1.05);
    f.stomp -= dt;
    if (f.stomp <= 0) {
      f.stomp = (f.hp < f.maxHp * 0.4 ? 4.2 : 6) * CHF[f.bn || 1].p;
      f.face = 0.5;
      for (const t of this.fs) if (t.alive && t.team !== f.team) for (let i = 0; i < (f.bn > 2 ? 3 : 2); i++) {
        const a = i ? this.r() * TAU : Math.atan2(t.my || 0, t.mx || 0), d = i ? 1.2 + this.r() * 1.8 : f.bn > 1 && t.mv > 0.5 ? 1.4 : 0;
        this.lobs.push({ id: UID++, x0: f.x, y0: f.y, x1: clamp(t.x + Math.cos(a) * d, 0.5, this.W - 0.5), y1: clamp(t.y + Math.sin(a) * d, 0.5, this.H - 0.5), t: 0, T: 1.5 + i * 0.3, team: f.team, src: f, r: 1.6, dmg: 1150, art: "rocha" });
      }
    }
  }
  football(dt) {
    const b = this.ball;
    b.px = b.x;
    b.py = b.y;
    b.nt = Math.max(0, b.nt - dt);
    let o = b.dono;
    if (o && (!o.alive || o.dim || o.mundo || o.leap || o.air || o.stun > 0.15 || o.eng || o.cas || o.charm || hyp6(o.kx, o.ky) > 3.4)) {
      const kx = o.kx, ky = o.ky;
      this.solta(o);
      b.vx += kx * 0.7;
      b.vy += ky * 0.7;
      o = null;
    }
    if (!o) {
      let bd = 99;
      for (const f of this.fs) if (f.alive && !f.dim && !f.mundo && !f.merg && !f.arr && !f.leap && !f.air && !(f.stun > 0) && !f.eng && !f.cas && !f.charm && !(b.nt > 0 && b.ult === f)) {
        const d = hyp6(b.x - f.x, b.y - f.y);
        if (d < f.r + b.r + 0.18 && d < bd) {
          bd = d;
          o = f;
        }
      }
      if (o) {
        b.dono = o;
        b.last = o;
        this.ev.push({ e: "pega", x: b.x, y: b.y, id: o.id });
      }
    }
    if (o) {
      const [x, y] = this.naMao(o, o.x, o.y, o.ang), q = Math.min(1, dt * 26);
      b.x += (x - b.x) * q;
      b.y = clamp(b.y + (y - b.y) * q, b.r, this.H - b.r);
      b.vx = o.vx || 0;
      b.vy = o.vy || 0;
      b.last = o;
      if (this.wall(b.x, b.y) && b.x > 0 && b.x < this.W) {
        b.x = x;
        b.y = y;
      }
    } else {
      const k = Math.exp(-BATE * dt);
      b.vx *= k;
      b.vy *= k;
      const v = hyp6(b.vx, b.vy);
      if (v > 21) {
        b.vx *= 21 / v;
        b.vy *= 21 / v;
      }
      if (b.y < 3.5) b.vy += (3.5 - b.y) * 3 * dt;
      if (b.y > this.H - 3.5) b.vy -= (b.y - this.H + 3.5) * 3 * dt;
      {
        const L2 = b.vx > 1 ? this.W - b.x : b.vx < -1 ? b.x : 99;
        if (L2 < 9) b.vy += ((this.H / 2 - b.y) * 1.1 - b.vy * 0.5) * dt * 2.2;
      }
      const n2 = Math.ceil(hyp6(b.vx, b.vy) * dt / 0.12) || 1;
      for (let z = 0; z < n2; z++) {
        b.x += b.vx * dt / n2;
        b.y += b.vy * dt / n2;
        this.livra(b);
      }
    }
    const mouth = Math.abs(b.y - this.H / 2) < 3.5;
    if (b.y < b.r) {
      b.y = b.r;
      b.vy = Math.abs(b.vy) * 0.8 + 0.8;
    }
    if (b.y > this.H - b.r) {
      b.y = this.H - b.r;
      b.vy = -Math.abs(b.vy) * 0.8 - 0.8;
    }
    if (!mouth) {
      if (b.x < b.r) {
        b.x = b.r;
        b.vx = Math.abs(b.vx) * 0.8 + 0.8;
      }
      if (b.x > this.W - b.r) {
        b.x = this.W - b.r;
        b.vx = -Math.abs(b.vx) * 0.8 - 0.8;
      }
    } else if (b.x < 0.35 || b.x > this.W - 0.35) {
      const t = b.x < 1 ? 1 : 0;
      if (b.last && b.last.team !== t) {
        b.x = b.x < 1 ? 1.3 : this.W - 1.3;
        b.vx = -b.vx * 0.6;
        b.px = b.x;
        return;
      }
      this.score[t]++;
      const g = b.last && b.last.team === t ? b.last : null;
      if (g) g.st.gol = (g.st.gol || 0) + 1;
      this.ev.push({ e: "gol", team: t, id: g?.id, x: b.x, y: b.y });
      if (this.score[t] >= this.M.goal) return this.end(t);
      Object.assign(b, { x: 18.5, y: 11.5, px: 18.5, py: 11.5, vx: 0, vy: 0, last: null, dono: null, nt: 0 });
      this.ps = [];
      this.lobs = [];
      this.zones = [];
      this.totems = [];
      this.oss = [];
      for (const f of this.fs) {
        if (f.ncor > 1) this.reparte(f, 1);
        if (f.merg) {
          f.merg = null;
          f.fan = !!f.voa;
        }
        f.arr = null;
        f.cas = null;
        f.kazo = null;
        f.lama = null;
        f.gelo = 0;
        f.preso = 0;
        if (f.mundo) {
          for (const g2 of f.mundo.l) g2.dim = null;
          f.mundo = null;
        }
        f.dim = null;
      }
      for (const f of this.fs) {
        clr(f);
        Object.assign(f, { alive: true, hp: f.maxHp, x: f.sx, y: f.sy, px: f.sx, py: f.sy, ammo: 3, inv: 1, charm: null, conf: 0, jet: null, armor: 0, dance: 0, slowT: 0, stun: 0, dash: null, leap: null, whirl: 0, burn: null, ven: null, q: [], wind: null, kx: 0, ky: 0, ix: 0, iy: 0 });
        f.ai.path = null;
      }
      domGol(this);
      this.count = 2.2;
    }
  }
  world(dt) {
    if (this.ball) {
      this.football(dt);
      if (this.over) return;
    }
    if (this.mode === "rabo" || this.mode === "duelo") {
      for (const t of [0, 1]) if (this.score[t] >= this.M.goal) return this.end(t);
    }
    if (this.mode === "chefe") {
      this.score[0] = this.lives;
      const b = this.fs.find((f) => f.boss);
      if (b) this.score[1] = Math.ceil(b.hp / b.maxHp * 100);
    }
    if (this.M.team) {
      this.cj = (this.cj ?? 9) - dt;
      if (this.cj <= 0) {
        this.cj = 9;
        for (const y of [4.5, 18.5]) {
          if (this.items.some((i) => i.k === "caju" && Math.abs(i.y - y) < 5)) continue;
          const [X3, Y] = this.free(18.5, y);
          this.items.push({ id: UID++, k: "caju", x: X3, y: Y, fx: X3, fy: Y, age: 0 });
        }
      }
    }
    for (const i of this.items) i.age += dt;
    this.items = this.items.filter((i) => !i.got && !(i.k === "faca" && (i.age > 12 || !i.own?.alive)));
    if (this.lamp) {
      this.spawnT -= dt;
      if (this.spawnT <= 0 && this.items.length < 14) {
        this.spawnT = this.moon ? 1.35 : 2.1;
        const a = this.r() * TAU, d = this.r() * 2.2, [x, y] = this.free(18.5 + Math.cos(a) * d, 11.5 + Math.sin(a) * d);
        this.items.push({ id: UID++, k: "luz", x, y, fx: 18.5, fy: 11.5, age: 0 });
      }
      for (const t of [0, 1]) if (this.score[t] >= this.M.goal) return this.end(t);
    }
    if (this.zone) {
      this.zt -= dt;
      if (this.zt <= 0) {
        this.zt = 32;
        this.zi = (this.zi + 1) % 3;
        [this.zone.x, this.zone.y] = this.spots[this.zi];
        this.ev.push({ e: "zmove", x: this.zone.x, y: this.zone.y });
      }
      const n2 = [0, 0];
      for (const f of this.fs) if (f.alive && !f.mundo?.so && hyp6(f.x - this.zone.x, f.y - this.zone.y) < this.zone.r) n2[f.team]++;
      this.zone.n = n2;
      this.zone.own = n2[0] === n2[1] ? -1 : n2[0] > n2[1] ? 0 : 1;
      if (this.zone.own >= 0) {
        const o = this.zone.own;
        this.score[o] = Math.min(this.M.goal, this.score[o] + dt * (1.15 + 0.45 * Math.abs(n2[0] - n2[1])));
        if (this.score[o] >= this.M.goal) return this.end(o);
      }
    }
    if (this.M.sob) {
      if (this.time > 24) this.fog = Math.max(2, this.W / 2 - (this.time - 24) * (this.W / 2 - 2) / [0, 125, 135, 145][this.M.sob]);
      this.fogT = (this.fogT || 0) + dt;
      if (this.fogT > 0.6) {
        this.fogT = 0;
        const c = this.W / 2;
        for (const f of this.fs) if (f.alive && Math.max(Math.abs(f.x - c), Math.abs(f.y - c)) > this.fog) {
          f.inv = 0;
          this.hurt(f, f.maxHp * (0.07 + this.time * 6e-4), null, { dot: true, zona: 1 });
        }
      }
      if (this.vivos() <= 1) {
        let w = this.fs.find((f) => f.alive)?.team;
        if (w == null) w = this.fs.reduce((a, b) => (a.place || 99) < (b.place || 99) ? a : b).team;
        for (const f of this.fs) if (f.team === w) f.place = 1;
        return this.end(w);
      }
    }
    if (this.left <= 0 && !this.M.semTempo) {
      if (this.mode === "chefe") this.end(1);
      else if (this.M.team) this.end(this.score[0] === this.score[1] ? -1 : this.score[0] > this.score[1] ? 0 : 1);
      else {
        const al = this.fs.filter((f) => f.alive).sort((a, b) => b.hp - a.hp);
        let n2 = 0;
        const q = {};
        for (const f of al) q[f.team] ??= ++n2;
        for (const f of this.fs) if (q[f.team]) f.place = q[f.team];
        this.end(al[0].team);
      }
    }
  }
  end(w) {
    this.over = { w, t: 0 };
    this.ev.push({ e: "end", w });
  }
  // ---------- IA ----------
  field(gx, gy, sx, sy) {
    const { W: W2, H, t } = this, D2 = this._D || (this._D = new Int16Array(W2 * H)), Q = this._Q || (this._Q = new Int32Array(W2 * H));
    D2.fill(-1);
    gx = clamp(gx | 0, 0, W2 - 1);
    gy = clamp(gy | 0, 0, H - 1);
    const s = (sy | 0) * W2 + (sx | 0);
    let a = 0, b = 0;
    Q[b++] = gy * W2 + gx;
    D2[gy * W2 + gx] = 0;
    while (a < b) {
      const c = Q[a++];
      if (c === s) break;
      const x2 = c % W2, y2 = c / W2 | 0;
      for (let k = 0; k < 4; k++) {
        const X3 = x2 + (k === 0) - (k === 1), Y = y2 + (k === 2) - (k === 3);
        if (X3 < 0 || Y < 0 || X3 >= W2 || Y >= H) continue;
        const d = Y * W2 + X3;
        if (D2[d] >= 0) continue;
        const q = t[d];
        if (q === 1 || q === 2 || q === 3) continue;
        D2[d] = D2[c] + 1;
        Q[b++] = d;
      }
    }
    if (D2[s] < 0) return null;
    const path2 = [];
    let x = sx | 0, y = sy | 0, n2 = D2[s];
    while (n2 > 0 && path2.length < 60) {
      let bx = x, by = y;
      for (let k = 0; k < 4; k++) {
        const o = (k + (path2.length & 1 ? 2 : 0)) % 4, X3 = x + (o === 0) - (o === 1), Y = y + (o === 2) - (o === 3);
        if (X3 < 0 || Y < 0 || X3 >= W2 || Y >= H) continue;
        const d = D2[Y * W2 + X3];
        if (d >= 0 && d === n2 - 1) {
          bx = X3;
          by = Y;
          break;
        }
      }
      if (bx === x && by === y) break;
      x = bx;
      y = by;
      n2--;
      path2.push([x + 0.5, y + 0.5]);
    }
    return path2;
  }
  // na dupla e no trio, os robôs andam junto de quem manda (gente de verdade primeiro)
  lider(f) {
    let b = null;
    for (const g of this.fs) if (g.alive && g.team === f.team && (!b || g.human && !b.human)) b = g;
    return b || f;
  }
  // moita ou canto mais longe dos rivais, sem sair da área segura
  abrigo(f) {
    const rv = this.fs.filter((q) => q.alive && q.team !== f.team && hyp6(q.x - f.x, q.y - f.y) < 12);
    if (!rv.length) return null;
    let m = null, mv = -1e9;
    const c = this.W / 2;
    for (let i = 0; i < 14; i++) {
      const a = this.r() * TAU, d = 3 + this.r() * 6, x = f.x + Math.cos(a) * d, y = f.y + Math.sin(a) * d;
      if (x < 1 || y < 1 || x > this.W - 1 || y > this.H - 1 || this.solid(x, y) || this.M.sob && Math.max(Math.abs(x - c), Math.abs(y - c)) > this.fog - 2) continue;
      let v = this.tile(x, y) === 4 ? 3 : 0;
      for (const q of rv) v += Math.min(9, hyp6(q.x - x, q.y - y)) / rv.length - (this.los(q.x, q.y, x, y) ? 1.5 : 0);
      if (v > mv) {
        mv = v;
        m = [x, y];
      }
    }
    return m;
  }
  // IA a 20 Hz: cada bot decide 1 vez a cada 3 passos (em fases diferentes, para espalhar a CPU), com o tempo somado.
  // Nos passos do meio repete só o andar e a mira; tiro, super, truque e desvio saem só no passo da decisão. Na bola fica a 60 Hz.
  ia(f, dt) {
    const b = f.ai;
    if (this.ball) return this.think(f, dt);
    b.acc = (b.acc || 0) + dt;
    if (b.mv && (b.ik = (b.ik + 1) % 3)) return b.mv;
    const o = this.think(f, b.acc);
    b.acc = 0;
    if (f.key === "lila" && !o.fire && f.ammo >= 1 && !(b.fcd > 0)) {
      const g = this.ferido(f);
      if (g) {
        const L2 = this.lead(f, g, 0.6);
        o.fire = { ang: L2.ang, dist: L2.dist };
        b.fcd = 0.7;
      }
    }
    b.mv = { mx: o.mx, my: o.my, aim: o.aim };
    return o;
  }
  think(f, dt) {
    const b = f.ai, out = { mx: 0, my: 0 };
    b.t -= dt;
    b.fcd -= dt;
    const R2 = f.h.atk.range, df = f.df;
    if (b.t <= 0) {
      b.t = this.ball ? 0.12 : 0.22 + this.r() * 0.2;
      if (this.r() < 0.09) b.side *= -1;
      let best = null, bs = 1e9;
      for (const t of this.foes(f.team, !this.M.sob)) {
        if (dm3(t) !== dm3(f)) continue;
        if (t.type === "f" && (f.cego > 0 || !this.visible(t, f.team))) continue;
        let d = hyp6(t.x - f.x, t.y - f.y);
        if (d > (this.M.sob ? 8.5 + this.time * 0.04 : 13)) continue;
        let s = d + t.hp / t.maxHp * 2 + (this.los(f.x, f.y, t.x, t.y) || f.h.atk.kind === "lob" ? 0 : 3.5);
        if (t.type === "c") s += d < 4 ? 1.5 : 5;
        if (t.type === "t") s += 2;
        if (t.carry) s -= t.carry * 0.6;
        if (t.human && !f.boss && this.dc.lim) {
          let n2 = 0;
          for (const g2 of this.fs) if (g2 !== f && g2.alive && g2.ai.tg === t) n2++;
          if (n2 >= this.dc.lim) s += 9;
        }
        if (s < bs) {
          bs = s;
          best = t;
        }
      }
      b.tg = best;
      let near = 0;
      for (const g2 of this.fs) if (g2.alive && g2 !== f && hyp6(g2.x - f.x, g2.y - f.y) < 7) {
        if (g2.team !== f.team && this.visible(g2, f.team)) near++;
      }
      const hp = f.hp / f.maxHp;
      if (hp < 0.3 && near > 0) b.foge = true;
      else if (hp > 0.62 || near === 0 && hp > 0.45) b.foge = false;
      const low = !!b.foge && this.ball?.dono !== f;
      b.low = low;
      let g = null;
      if (best?.type === "f") b.vi = { x: best.x + (best.vx || 0) * 0.5, y: best.y + (best.vy || 0) * 0.5, t: this.time };
      if (this.mode === "vagalumes") {
        const l = this.lamp[f.team], want = this.score[f.team] + f.carry >= this.M.goal || !this.M.semTempo && this.left < 14 ? 1 : 3 + f.i % 3;
        if (f.carry && (f.carry >= want || low || b.home)) {
          b.home = f.carry > 0;
          g = [l.x, l.y];
        } else {
          b.home = false;
          let bd = 1e9;
          for (const it of this.items) if (it.k === "luz") {
            const d = hyp6(it.x - f.x, it.y - f.y) + f.i % 3 * (it.id % 3) * 0.8;
            if (d < bd) {
              bd = d;
              g = [it.x, it.y];
            }
          }
          if (!g || bd > 16) g = best ? [best.x, best.y] : [18.5 + (f.i % 3 - 1) * 2, 11.5 + (f.i % 3 - 1) * 3];
        }
      } else if (this.mode === "fogueira") {
        const z = this.zone;
        if (!b.zp || b.zi !== this.zi || this.r() < 0.08) {
          b.zi = this.zi;
          const a = this.r() * TAU, d = this.r() * z.r * 0.8;
          b.zp = this.free(z.x + Math.cos(a) * d, z.y + Math.sin(a) * d);
        }
        g = b.zp;
      } else if (this.ball) {
        const B = this.ball, gx2 = f.team ? 0 : this.W, own = this.W - gx2, O = B.dono;
        const tm = this.fs.filter((q) => q.alive && q.team === f.team), ds = (q) => hyp6(q.x - B.x, q.y - B.y) - (q === b.eu ? 1 : 0), perto = tm.every((q) => q === f || q.human && ds(q) > 3 || ds(f) <= ds(q) + (q.i > f.i ? 0.01 : 0)), tras = tm.every((q) => q === f || Math.abs(q.x - own) >= Math.abs(f.x - own));
        if (O === f) {
          const alvo = [gx2 ? gx2 - 0.6 : 0.6, this.H / 2 + (f.i % 3 - 1) * 1.4];
          g = this.free(...alvo);
          b.chase = true;
        } else if (O && O.team === f.team) {
          const s = Math.sign(gx2 - B.x) || 1;
          g = tras && tm.length > 1 ? this.free(own + (gx2 - own) * 0.28, clamp(B.y, 8, 15)) : this.free(clamp(B.x + s * 5, 1.5, this.W - 1.5), clamp(B.y + (f.i % 2 ? 5 : -5) * (B.y > this.H / 2 ? -1 : 1), 2, this.H - 2));
          b.chase = false;
        } else if (O) {
          if (perto || hyp6(O.x - f.x, O.y - f.y) < 5) {
            g = [O.x, O.y];
            b.chase = true;
            if (O.alive && this.visible(O, f.team)) b.tg = O;
          } else {
            g = this.free(own + (B.x - own) * 0.45, this.H / 2 + (B.y - this.H / 2) * 0.6);
            b.chase = false;
          }
        } else if (perto || tm.length < 2) {
          const t = Math.min(0.6, hyp6(B.x - f.x, B.y - f.y) / 7);
          g = this.livre(clamp(B.x + (B.vx || 0) * t * 0.7, 0.6, this.W - 0.6), clamp(B.y + (B.vy || 0) * t * 0.7, 0.6, this.H - 0.6));
          b.chase = true;
        } else {
          g = tras ? this.free(own + (gx2 - own) * 0.22, clamp(B.y, 8, 15)) : this.free(clamp(B.x - Math.sign(gx2 - own) * 3, 1.5, this.W - 1.5), clamp(B.y + (f.i % 2 ? 4 : -4), 2, this.H - 2));
          b.chase = false;
        }
      } else if (this.M.sob > 1 && !best && this.lider(f) !== f && hyp6(this.lider(f).x - f.x, this.lider(f).y - f.y) > 4.5) g = [this.lider(f).x, this.lider(f).y];
      else if (!this.M.sob) {
        let bd = 1e9;
        for (const t of this.fs) if (t.alive && t.team !== f.team) {
          const d = hyp6(t.x - f.x, t.y - f.y);
          if (d < bd) {
            bd = d;
            g = [t.x, t.y];
          }
        }
        if (!g) g = [18.5, 11.5];
      } else {
        const c = this.W / 2, out_ = Math.max(Math.abs(f.x - c), Math.abs(f.y - c)) > this.fog - 2.5;
        if (out_) g = [c, c];
        else {
          let bd = 9;
          for (const it of this.items) {
            if (it.k === "caju" && f.hp > f.maxHp * 0.8 || it.k === "pres" && (it.team !== f.team || f.hp > f.maxHp * 0.8)) continue;
            const d = hyp6(it.x - f.x, it.y - f.y);
            if (d < bd) {
              bd = d;
              g = [it.x, it.y];
            }
          }
          if (!g && !best) {
            let cd = 1e9;
            for (const k of this.crates) {
              if (Math.max(Math.abs(k.x - c), Math.abs(k.y - c)) > this.fog - 1) continue;
              const d = hyp6(k.x - f.x, k.y - f.y);
              if (d < cd) {
                cd = d;
                g = [k.x, k.y];
              }
            }
          }
          if (!g) {
            if (!b.wp || hyp6(b.wp[0] - f.x, b.wp[1] - f.y) < 1.5 || this.r() < 0.03) {
              const m = Math.max(1, this.fog - 4);
              b.wp = this.free(c + (this.r() * 2 - 1) * Math.min(m, 18), c + (this.r() * 2 - 1) * Math.min(m, 18));
            }
            g = b.wp;
          }
        }
        b.must = out_;
      }
      const cj = !f.boss && f.hp < f.maxHp * 0.6 && this.items.find((i) => (i.k === "caju" || i.k === "pres" && i.team === f.team) && hyp6(i.x - f.x, i.y - f.y) < 11);
      if (cj && !b.home) g = [cj.x, cj.y];
      else if (low && this.M.team && !this.ball && !f.boss) {
        g = b.home ? g : [f.sx, f.sy];
      } else if (low && this.M.sob && !f.boss) g = this.abrigo(f) || g;
      if (!best && !low && !g?.ob && b.vi && this.time - b.vi.t < 3 && !this.ball && !b.home && !b.must && this.mode !== "fogueira") g = [b.vi.x, b.vi.y];
      b.g = g;
      b.path = g ? this.field(g[0], g[1], f.x, f.y) : null;
      if (!b.path || !b.path.length) b.wp = null;
    }
    b.pw = (b.pw || 0) + dt;
    if (b.pw >= 0.7) {
      if (b.quer && hyp6(f.x - (b.px ?? f.x), f.y - (b.py ?? f.y)) < 0.3 && !(f.stun > 0) && !f.leap) {
        b.desv = 0.55;
        b.da = Math.atan2(f.iy || 0, f.ix || 1) + b.side * 1.9;
        b.side *= -1;
        b.path = null;
        b.t = 0;
      }
      b.px = f.x;
      b.py = f.y;
      b.pw = 0;
    }
    b.desv = Math.max(0, (b.desv || 0) - dt);
    let tg = b.tg;
    if (tg && (!tg.alive || dm3(tg) !== dm3(f) || tg.type === "f" && !this.visible(tg, f.team))) tg = b.tg = null;
    let gx = 0, gy = 0;
    if (b.path && b.path.length) {
      while (b.path.length > 1 && hyp6(b.path[0][0] - f.x, b.path[0][1] - f.y) < 0.45) b.path.shift();
      let k = Math.min(b.path.length - 1, 5);
      while (k > 0 && !this.los(f.x, f.y, b.path[k][0], b.path[k][1], true)) k--;
      const p = b.path[k], d = hyp6(p[0] - f.x, p[1] - f.y);
      if (d > 0.25) {
        gx = (p[0] - f.x) / d;
        gy = (p[1] - f.y) / d;
      }
    }
    const free = f.whirl > 0 && tg;
    if (tg) {
      const dx = tg.x - f.x, dy = tg.y - f.y, d = hyp6(dx, dy) || 1, ux = dx / d, uy = dy / d, ok = f.h.atk.kind === "lob" || this.los(f.x, f.y, tg.x, tg.y);
      let cx = 0, cy = 0;
      if (free) {
        cx = ux;
        cy = uy;
      } else if (tg.type === "c") {
        if (d < R2 * 0.8 && ok) {
          cx = cy = 0;
        } else {
          cx = gx;
          cy = gy;
        }
      } else {
        const id = f.h.ideal, wantIn = d > id + 0.7 ? 1 : d < id - 0.7 ? -1 : 0, str = 0.75;
        const lowk = b.low ? -1.4 : f.ammo < 1 && d < id + 1.5 && f.h.atk.kind !== "melee" ? -1 : wantIn;
        cx = ux * lowk - uy * b.side * str;
        cy = uy * lowk + ux * b.side * str;
        if (!ok && !b.low) {
          const p = this._cp === this.time ? null : (this._cp = this.time, this.field(tg.x, tg.y, f.x, f.y));
          if (p && p.length) {
            const q = p[Math.min(1, p.length - 1)], e = hyp6(q[0] - f.x, q[1] - f.y) || 1;
            cx = (q[0] - f.x) / e;
            cy = (q[1] - f.y) / e;
          }
        }
      }
      const gw = b.must ? 3 : b.chase && this.ball ? 4 : this.mode === "fogueira" ? hyp6(f.x - this.zone.x, f.y - this.zone.y) > this.zone.r * 0.85 ? 1.5 : 0.25 : b.home ? 2.2 : this.mode === "vagalumes" ? 0.8 : d > R2 ? 0.9 : 0.3;
      if (tg.type === "c" && d < R2 * 0.8 && ok && !b.must) {
        gx = gy = 0;
      }
      out.mx = cx + gx * gw;
      out.my = cy + gy * gw;
      const l = hyp6(out.mx, out.my);
      if (l > 0.15) {
        const a = Math.atan2(out.my, out.mx);
        if (this.solid(f.x + Math.cos(a) * 0.75, f.y + Math.sin(a) * 0.75)) {
          b.side *= -1;
          for (const o of [0.8, -0.8, 1.5, -1.5]) if (!this.solid(f.x + Math.cos(a + o) * 0.8, f.y + Math.sin(a + o) * 0.8)) {
            out.mx = Math.cos(a + o);
            out.my = Math.sin(a + o);
            break;
          }
        }
      }
      const inR = d < R2 * (f.h.atk.kind === "melee" ? 1.05 : 0.96);
      const bz = this.ball && (this.ball.dono === f || !this.ball.dono && b.chase && hyp6(this.ball.x - f.x, this.ball.y - f.y) < 2.5);
      const fin = tg.hp < f.h.atk.dmg * 1.6 || d < 2.2, cont = f.h.atk.kind === "agua" || !!f.jet, vale = ok && inR && !bz && f.ammo >= 1;
      const solta2 = () => {
        const L2 = this.lead(f, tg, 0.55 + df * 0.4), er = ((1 - df) * 0.24 + 0.06) * (this.r() - 0.5) * 2 * (d > 3 ? 1.2 : 1);
        out.fire = { ang: L2.ang + er, dist: L2.dist * (1 + (this.r() - 0.5) * (1 - df) * 0.3) };
        b.fcd = (fin || f.h.atk.one ? 0.25 : 0.4 + this.r() * 0.5) + (1 - df) * 0.6;
      };
      if (b.seg > 0) {
        b.seg -= dt;
        if (vale) {
          out.aim = this.lead(f, tg, 0.55 + df * 0.4).ang;
          if (b.seg <= 0) solta2();
        } else if (b.seg <= -0.3 || bz) b.seg = 0;
      } else if (vale && b.fcd <= 0 && (fin || cont || d < R2 * 0.55 || f.ammo >= 1.7)) {
        if (cont) solta2();
        else b.seg = fin ? 0.1 : 0.18 + this.r() * 0.2 + (1 - df) * 0.1;
      }
      if (f.sc >= 1 && this.ball?.dono !== f && tg.type !== "c" && this.r() < dt * (1.4 + df * 4)) {
        const s = f.h.sup, a = Math.atan2(dy, dx);
        let use;
        if (s.kind === "bolha") use = d < 4 || f.hp < f.maxHp * 0.5;
        else if (s.kind === "bicudo") use = d < s.range * 0.7 && ok;
        else if (s.kind === "rei") use = false;
        else if (s.kind === "nova") use = d < s.r * 0.8;
        else if (s.kind === "salto") use = d < s.range * 0.85;
        else if (s.kind === "treno") use = d < 9 && d > 1.5;
        else if (s.kind === "mundo") use = d < 4.6;
        else if (s.kind === "total") use = d < 4 && f.hp < f.maxHp * 0.75;
        else if (s.kind === "prende") use = d < s.range * 0.8;
        else if (s.kind === "uivo") use = d < 4;
        else if (s.kind === "raiva") use = d < 5 || b.low;
        else if (s.kind === "truque") use = d < 6;
        else if (s.kind === "launch") use = d < s.r * 0.85;
        else if (s.kind === "verso") use = d < 7 && d > 1.6 && ok;
        else if (s.kind === "cobra") use = d < 7.5 && ok;
        else if (s.kind === "baile") use = d < 6;
        else if (s.kind === "mergulho") use = d < 6;
        else if (s.kind === "rastro") use = d < 4.5 || b.low;
        else if (s.kind === "dispara") use = d < 5.6 && ok;
        else if (s.kind === "engole") use = d < 2.9 && ok;
        else if (s.kind === "form") use = d < 7;
        else if (s.kind === "caos") {
          const k = CAOS[f.ux ?? 0][1];
          use = k === "pull" ? d < 6.5 && d > 2 : k === "roar" ? d < 4 : d < 6 && ok;
        } else if (s.kind === "charm") use = d < 5.5;
        else if (s.kind === "jet") use = d < 5.6 && ok;
        else if (s.kind === "roar") use = d < 4.4;
        else if (s.kind === "whirl") use = d < 4 || b.low;
        else if (s.kind === "zone") use = d < 2.8;
        else if (s.kind === "eclipse") use = d < 6;
        else if (s.kind === "heal") {
          use = d < 4.5;
          for (const g of this.fs) if (g.alive && g.team === f.team && hyp6(g.x - f.x, g.y - f.y) < s.r && g.hp < g.maxHp * 0.55) use = true;
        } else if (s.kind === "leap") use = d < s.range && !b.low;
        else if (s.kind === "dash") use = d < 6 && !b.low;
        else if (s.kind === "totem") use = d < 7;
        else use = d < s.range * 0.85 && (ok || s.kind === "lobzone");
        if (use) out.sup = { ang: s.kind === "form" ? f.hp < f.maxHp * 0.4 ? 0 : d > 4 ? -1.57 : this.r() < 0.5 ? 3.14 : 1.57 : a, dist: s.kind === "totem" ? 1.6 : d };
      }
      if (f.h.h3 && tg.type === "f" && !f.dim && !(f.s3 > 0) && (f.key === "adapta" ? f.nu > 55 && d < 6 : f.nu > 0 && b.low) && this.r() < dt * (0.6 + df)) out.su3 = 1;
      if (f.key === "adapta" && f.hp < f.maxHp * 0.5 && this.r() < dt * (1 + df * 2)) out.ada = 1;
      if (f.ex & 2 && f.tu > 0 && !(f.tc > 0) && tg.type === "f" && this.r() < dt * (0.3 + df)) {
        const K = f.h.form || f.key, u = { avesso: !f.dim && b.low && d < 7, saci: b.low && d > 3 || d > 3.5 && f.ammo >= 2, iara: d < 5, cuca: d < 7.5, mula: d < 2.6, mago: !f.pen && f.hp > f.maxHp * 0.6 && d < 5, lila: f.hp < f.maxHp * 0.6, goleador: d > 4, curupira: d < 8, boitata: d < 5, mapinguari: d < 2.8, caipora: f.hp < f.maxHp * 0.6, boto: d > 2 && d < 5.5, lobis: d < 4.6, adapta: f.hp < f.maxHp * 0.5, eclipse: b.low || d > 4, rei: d < 3.1 }[K];
        if (u) out.tru = { ang: K === "boto" && b.low ? Math.atan2(-dy, -dx) : Math.atan2(dy, dx), dist: d };
      }
      if (f.dz === 1 && d < 7) out.deus = true;
      if (f.jet) out.aim = Math.atan2(dy, dx);
    } else {
      out.mx = gx;
      out.my = gy;
      if (f.key === "curupira" && f.sc >= 1 && f.hp < f.maxHp * 0.4 && this.r() < dt * 2) out.sup = { ang: 0, dist: 0 };
    }
    if (this.ball?.dono === f) {
      const gx2 = f.team ? 0 : this.W, d = Math.abs(gx2 - f.x);
      b.com = (b.com || 0) + dt;
      if (tg) [out.mx, out.my] = gxy(f, b, this);
      if (b.com > 0.35 && f.ammo >= 1 && f.shootT <= 0) {
        const a = Math.atan2(this.H / 2 + (this.r() - 0.5) * 4 * (1.3 - df) - f.y, gx2 - f.x);
        let p = null;
        if (d < 9.5 && d > 0.8 && this.passa(f.x, f.y, gx2, f.y + Math.tan(a - (gx2 ? 0 : Math.PI)) * (gx2 - f.x))) p = a;
        else if (tg && hyp6(tg.x - f.x, tg.y - f.y) < 3 && this.r() < dt * (1 + df * 2.5)) {
          let bd = 1e9;
          for (const m of this.fs) if (m !== f && m.alive && m.team === f.team) {
            const e = hyp6(m.x - f.x, m.y - f.y), av = Math.abs(gx2 - m.x);
            if (e > 2 && e < 9 && av < d + 1 && av < bd && this.passa(f.x, f.y, m.x, m.y)) {
              bd = av;
              p = Math.atan2(m.y + (m.vy || 0) * 0.4 - f.y, m.x + (m.vx || 0) * 0.4 - f.x);
            }
          }
          if (p == null && df > 0.3 && this.passa(f.x, f.y, f.x + Math.cos(a) * 5, f.y + Math.sin(a) * 5)) p = a;
        }
        if (p != null && (d < 6 || this.r() < dt * (2 + df * 4))) {
          if (f.sc >= 1 && d < 14) out.sup = { ang: p, dist: 8 };
          else out.fire = { ang: p, dist: 8 };
          b.com = 0;
        }
      }
    } else b.com = 0;
    for (const z of this.zones) if (z.team !== f.team && (z.dmg > 0 || z.conf) && hyp6(z.x - f.x, z.y - f.y) < z.r + 0.5 && !(f.whirl > 0)) {
      const a = Math.atan2(f.y - z.y, f.x - z.x);
      if (!this.solid(f.x + Math.cos(a) * 0.8, f.y + Math.sin(a) * 0.8)) {
        out.mx = out.mx * 0.4 + Math.cos(a) * 1.3;
        out.my = out.my * 0.4 + Math.sin(a) * 1.3;
      }
      break;
    }
    if (b.desv > 0) {
      const a = b.da;
      if (!this.solid(f.x + Math.cos(a) * 0.7, f.y + Math.sin(a) * 0.7)) {
        out.mx = Math.cos(a);
        out.my = Math.sin(a);
      } else b.da += 0.9;
    }
    b.quer = hyp6(out.mx, out.my) > 0.5;
    if (f.dodge <= 0 && this.r() < dt * (0.2 + df * 9)) {
      for (const p of this.ps) {
        if (p.team === f.team) continue;
        const dx = f.x - p.x, dy = f.y - p.y, d = hyp6(dx, dy);
        if (d > 3 || d < 0.5) continue;
        const v = hyp6(p.vx, p.vy), al = (dx * p.vx + dy * p.vy) / (d * v);
        if (al > 0.94) {
          const a = Math.atan2(p.vy, p.vx) + b.side * Math.PI / 2;
          if (!this.solid(f.x + Math.cos(a) * 1.4, f.y + Math.sin(a) * 1.4)) out.dodge = a;
          break;
        }
      }
    }
    if (f.key === "rei") reiIA(this, f, out, dt);
    return out;
  }
};
var PODER = ["voa", "cura", "sc", "ko", "rivais", "gelo", "god", "dano", "inf", "moon", "caju", "vento", "raio", "fartura", "vence", "parede", "rapido", "lento", "puxa", "empurra"];
function poder(G, a, f) {
  if (!PODER.includes(a) || G.over) return false;
  G.poder = 1;
  if (G.count > 0) G.count = 0.01;
  const mata = (t) => {
    t.god = 0;
    t.inv = 0;
    t.leap = null;
    t.dodgeT = 0;
    if (t.cas) {
      t.cas.alive = false;
      t.cas.ok = true;
      t.cas = null;
    }
    G.hurt(t, 9999999, null);
  };
  if (a === "moon") G.enluara();
  else if (["caju", "vento", "raio", "fartura"].includes(a)) G.acaso(a);
  else if (!f) return false;
  else if (a === "cura") {
    if (f.alive) G.heal(f, f.maxHp, f);
  } else if (a === "sc") {
    f.s3 = f.trc = 0;
    if (f.key === "adapta") {
      f.dv = 1;
      f.nu = 99;
    } else if (f.key !== "mago") f.nu = S3U;
    f.sc = 1;
    f.fu = 1;
    f.tu = TQU;
    f.tc = 0;
    f.ammo = 3;
  } else if (a === "ko") {
    if (f.alive) mata(f);
  } else if (a === "rivais") {
    for (const t of G.fs) if (t.alive && t.team !== f.team) mata(t);
  } else if (a === "gelo") f.gelo = f.gelo > 0 ? 0 : 15;
  else if (a === "god") f.god = f.god ? 0 : 1;
  else if (a === "dano") f.godD = !f.godD;
  else if (a === "inf") f.inf = !f.inf;
  else if (a === "voa") {
    f.voa = !f.voa;
    f.fan = f.voa;
    if (!f.fan && G.solid(f.x, f.y)) [f.x, f.y] = G.free(f.x, f.y);
  } else if (a === "parede") {
    f.fan = !f.fan;
    if (!f.fan && G.solid(f.x, f.y)) [f.x, f.y] = G.free(f.x, f.y);
  } else if (a === "rapido") f.zap = !f.zap;
  else if (a === "lento") f.lento = f.lento > 0 ? 0 : 12;
  else if (a === "puxa" || a === "empurra") {
    for (const t of G.fs) if (t.alive && t.team !== f.team && !t.boss) {
      let x, y;
      if (a === "puxa") {
        const an = G.r() * Math.PI * 2;
        x = f.x + Math.cos(an) * 1.4;
        y = f.y + Math.sin(an) * 1.4;
      } else {
        const an = Math.atan2(t.y - f.y, t.x - f.x);
        x = t.x + Math.cos(an) * 5;
        y = t.y + Math.sin(an) * 5;
      }
      x = clamp(x, 1, G.W - 1);
      y = clamp(y, 1, G.H - 1);
      if (G.solid(x, y)) [x, y] = G.free(x, y);
      t.x = t.px = x;
      t.y = t.py = y;
      t.dash = t.leap = null;
      t.tp = ((t.tp || 0) + 1) % 1e6;
    }
  } else if (a === "vence") {
    if (G.M.sob) {
      for (const t of G.fs) if (t.team !== f.team && t.alive) {
        t.alive = false;
        t.place = 2;
      }
    }
    if (G.M.team && G.M.goal) G.score[f.team] = G.M.goal;
    G.end(f.team);
  }
  return true;
}

// src/vip.js
var VIPE = 2;
var VIPT = 2;
var vipS = (t = Date.now()) => {
  const d = new Date(t - 108e5);
  return d.getUTCFullYear() + "-" + String(d.getUTCMonth() + 1).padStart(2, "0");
};
var vipOk = (o) => {
  if (!o || typeof o !== "object") return null;
  const s = vipS();
  if (o.s !== s) {
    o.s = s;
    o.e = VIPE;
    o.p = "";
    o.k = "";
  }
  return o;
};
function vipPonto(tr, h, sq, r, vip) {
  let d = trofs(tr, { ...r, sq });
  if (vip && d > 0) d *= VIPT;
  let q = sqN(sq, r), us = 0;
  if (vip && vip.e > 0 && sq > 0 && q < sq) {
    vip.e--;
    q = sq;
    us = 1;
  }
  return { d, sq: q, us };
}

// src/trocas.js
var TRC = { MAX: 5, DIA: 20, JOGOS: 0, HORAS: 72, ITENS: 5, CONTAS: 2, SEM: 2e5, PED: 2e4, ESM: 5e4, VIVO: 3 };
var DIN = ["esm", "sem", "ped"];
var MX = { sem: TRC.SEM, ped: TRC.PED, esm: TRC.ESM };
var trDin = (c) => DIN.includes(c?.t);
var trOk = (c) => !!c && typeof c === "object" && (c.t === "sk" ? ORDER.includes(c.h) && Number.isInteger(c.i) && c.i > 0 && c.i < 10 && skL(c.h).includes(c.i) && skE(c.h, c.i) !== "x" : Object.hasOwn(MX, c.t) && Number.isInteger(c.q) && c.q >= 1 && c.q <= MX[c.t]);
var trLimpa = (c) => c.t === "sk" ? { t: "sk", h: c.h, i: c.i } : { t: c.t, q: c.q };
var trIgual = (a, b) => a.t === b.t && a.h === b.h && a.i === b.i;
var trArr = (x) => Array.isArray(x) ? x : x ? [x] : [];
var trLista = (L2, vazia) => Array.isArray(L2) && L2.length <= TRC.ITENS && (vazia || L2.length > 0) && L2.every(trOk) && L2.every((a, i) => !L2.some((b, j) => j < i && trIgual(a, b)));
var trCruza = (A, B) => A.some((a) => B.some((b) => trIgual(a, b)));
var BN = { m: "Melhoria", a: "Engrenagens", s: "Visual" };
var trNome = (c) => c.t === "bau" ? (c.q > 1 ? c.q + " ba\xFAs de " : "Ba\xFA de ") + BN[c.k] : c.t === "tkv" ? c.q > 1 ? c.q + " tokens de visual" : "Token de visual" : c.t === "brl" ? "R$ " + (c.q / 100).toFixed(2).replace(".", ",") : c.t === "sk" ? c.i < 5 ? HEROES[c.h].name + " " + SKN[c.i] : skN(c.h, c.i) + " (" + HEROES[c.h].name + ")" : c.q.toLocaleString("pt-BR") + (c.t === "sem" ? " de ouro" : c.t === "esm" ? c.q === 1 ? " gema" : " gemas" : c.q === 1 ? " alma" : " almas");
var trNomes = (L2) => trArr(L2).map(trNome).join(" + ") || "nada";
var ob = (v) => v && typeof v === "object" && !Array.isArray(v) ? v : {};
var nu = (v) => Math.max(0, Math.floor(+v) || 0);
var trTem = (d, c) => c.t === "sk" ? !!ob(ob(d.sk)[c.h])[c.i] : nu(d[c.t]) >= c.q;
var trTemL = (d, L2) => trArr(L2).every((c) => trTem(d, c));
var trJa = (d, L2) => trArr(L2).some((c) => c.t === "sk" && trTem(d, c));
var trCabe = (d, A, B) => DIN.every((t) => {
  const q = (L2) => trArr(L2).reduce((a, c) => a + (c.t === t ? c.q : 0), 0);
  return nu(d[t]) - q(A) + q(B) <= 999e3;
});
function trAplica(d, A, B) {
  for (const c of trArr(A)) if (c.t === "sk") {
    if (d.sk?.[c.h]) delete d.sk[c.h][c.i];
    if (ob(d.skin)[c.h] === c.i) d.skin[c.h] = 0;
  } else d[c.t] = Math.max(0, nu(d[c.t]) - c.q);
  for (const c of trArr(B)) if (c.t === "bau") {
    d.bau = ob(d.bau);
    d.bau[c.k] = nu(d.bau[c.k]) + c.q;
  } else if (c.t === "sk") {
    d.sk = ob(d.sk);
    (d.sk[c.h] = ob(d.sk[c.h]))[c.i] = 1;
  } else d[c.t] = Math.max(0, nu(d[c.t]) + c.q);
  d.tv = (d.tv | 0) + 1;
  return d;
}
var ctFoto = (d, tr) => {
  const sk = [];
  for (const h of ORDER) for (const i in ob(ob(d.sk)[h])) if (+i > 0 && ob(d.sk)[h][i] && trOk({ t: "sk", h, i: +i })) sk.push(h + ":" + i);
  const lv = {};
  for (const h of ORDER) if ((ob(d.lv)[h] | 0) > 1) lv[h] = d.lv[h] | 0;
  return { nick: String(d.nick || "").slice(0, 14), esm: nu(d.esm), sem: nu(d.sem), ped: nu(d.ped), games: nu(d.games), best: nu(d.best), sk, hx: ORDER.concat("noel").filter((h, i, a) => a.indexOf(h) === i && ob(d.hx)[h] > 0), lv, tt: Object.values(ob(tr)).reduce((a, b) => a + Math.max(0, +b || 0), 0) };
};
var ctVale = (f, d, tr) => {
  const g = ctFoto(d, tr);
  return g.esm >= f.esm && g.sem >= f.sem && g.ped >= f.ped && g.best >= f.best && f.sk.every((x) => g.sk.includes(x)) && f.hx.every((x) => g.hx.includes(x)) && Object.entries(f.lv).every(([h, l]) => (g.lv[h] | 0) >= l) && g.tt >= f.tt * 0.9 - 20;
};

// src/passe.js
var PSN = 30;
var PSX = 100;
var psItem = (c) => !!c && typeof c === "object" && (c.t === "bau" ? ["m", "a", "s"].includes(c.k) && c.q >= 1 && c.q <= 10 && Number.isInteger(c.q) : c.t === "tkv" ? Number.isInteger(c.q) && c.q >= 1 && c.q <= 5 : trOk(c));
var psLimpa = (c) => c.t === "bau" ? { t: "bau", k: c.k, q: c.q } : c.t === "tkv" ? { t: "tkv", q: c.q } : trLimpa(c);
var psPro = (n2) => {
  if (n2 % 10 === 0) return { t: "sk", h: n2 === 10 ? "saci" : n2 === 20 ? "iara" : "lobis", i: n2 === 10 ? 3 : 4 };
  if (n2 % 5 === 0) return { t: "tkv", q: 1 };
  const r = n2 % 4;
  return r === 1 ? { t: "sem", q: 800 + n2 * 40 } : r === 2 ? { t: "ped", q: 40 + n2 * 2 } : r === 3 ? { t: "bau", k: n2 % 8 === 7 ? "s" : "a", q: n2 > 20 ? 2 : 1 } : { t: "esm", q: 30 };
};
var psPad = () => Array.from({ length: PSN }, (_, i) => {
  const n2 = i + 1;
  return [n2 === 25 ? { t: "bau", k: "m", q: 1 } : n2 % 5 === 0 ? { t: "esm", q: n2 === 30 ? 20 : 5 } : n2 % 2 ? { t: "sem", q: 150 + n2 * 10 } : { t: "ped", q: 8 + n2 }, psPro(n2)];
});
var psTab = (l) => Array.isArray(l) && l.length === PSN && l.every((x) => Array.isArray(x) && x.length === 2 && x.every((c) => c === null || psItem(c))) ? l.map((x) => x.map((c) => c && psLimpa(c))) : null;
var psOk = (o) => {
  const s = vipS();
  if (!o || typeof o !== "object" || o.s !== s) return { s, xp: 0, g: [], p: [] };
  return o;
};
var psNv = (xp) => Math.min(PSN, Math.floor(Math.max(0, +xp || 0) / PSX));
var psPt = (r) => (r?.win || r?.p && r.p <= 3 ? 35 : 18) + Math.min(10, 2 * Math.max(0, r?.k | 0));
var MISD = [["j", 3, 30, "Jogue 3 partidas"], ["v", 1, 30, "Ven\xE7a 1 partida"], ["k", 5, 30, "Derrube 5 rivais"]];
var MISS = [["j", 20, 100, "Jogue 20 partidas"], ["v", 10, 100, "Ven\xE7a 10 partidas"], ["k", 40, 100, "Derrube 40 rivais"]];
var MISPD = [["j", 5, 50, "Jogue 5 partidas"], ["v", 3, 50, "Ven\xE7a 3 partidas"], ["k", 12, 50, "Derrube 12 rivais"]];
var MISPS = [["j", 35, 150, "Jogue 35 partidas"], ["v", 20, 150, "Ven\xE7a 20 partidas"], ["k", 80, 150, "Derrube 80 rivais"]];
var misDia = (t = Date.now()) => Math.floor((t - 108e5) / 864e5);
var misSem = (t = Date.now()) => Math.floor((misDia(t) + 3) / 7);
var misOk = (m, t = Date.now()) => {
  const d = misDia(t), s = misSem(t);
  const z = () => [0, 0, 0];
  return { d, s, dv: m?.d === d && m.dv || z(), sv: m?.s === s && m.sv || z(), pd: m?.d === d && m.pd || z(), ps: m?.s === s && m.ps || z() };
};
function misSoma(o, r, pro, t) {
  const m = o.mi = misOk(o.mi, t), q = { j: 1, v: r?.win || r?.p === 1 ? 1 : 0, k: Math.max(0, Math.min(30, r?.k | 0)) };
  let xp = 0;
  for (const [L2, v] of [[MISD, m.dv], [MISS, m.sv], ...pro ? [[MISPD, m.pd], [MISPS, m.ps]] : []]) L2.forEach(([c, meta, pt], i) => {
    if (v[i] < meta) {
      v[i] = Math.min(meta, v[i] + q[c]);
      if (v[i] >= meta) xp += pt;
    }
  });
  return xp;
}

// src/net.js
var AB = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";
var code = (n2) => Array.from(crypto.getRandomValues(new Uint8Array(n2)), (b) => AB[b % AB.length]).join("");
var clean = (v, n2) => String(v ?? "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, n2);
var ART = ["gust", "bubble", "spark", "spear", "flame", "hat", "boar", "jaca", "jar", "seed", "lua", "rocha", "folha", "raio", "nota", "cobra", "esp", "barro", "pocao0", "pocao1", "pocao2", "caldeirao", "cipo", "claw", "espada", "bolaroxa", "bola", "bolao", "sabao", "magma"];
var ZK = ["pool", "fire", "void", "trail", "song", "tracks", "stench", "ember", "pisada", "redemoinho", "mistura", "lava"];
var B64 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_";
var X2 = (v) => Math.round(v * 100);
var R = Math.round;
var num = (v, a, b, d = 0) => {
  v = +v;
  return Number.isFinite(v) ? clamp(v, a, b) : d;
};
ART.push("corrente", "correnteR", "presente");
var cap = (m) => MODES[m].per ? 2 : m === "chefe" ? 3 : MODES[m].team ? 6 : 10 * (MODES[m].sob || 1);
var okPat = (k) => typeof k === "string" && Object.hasOwn(PAT, k) ? k : null;
var okArm = okPat;
var okSkin = (v) => num(v, 0, 29) | 0;
var okEx = (v) => num(v, 0, 7) | 0;
var okHero = (k, d = "saci") => typeof k === "string" && Object.hasOwn(HEROES, k) && !HEROES[k].form ? k : d;
var okName = (n2) => String(n2 ?? "").replace(/[\u0000-\u001f​-‏‪-‮⁦-⁩]/g, "").trim().slice(0, 14) || "Jogador";
function setSlot(G, V2, i, p, full) {
  const f = G.fs[i];
  if (!f) return;
  f.name = p.name;
  if (p.level && p.level !== f.level && !f.boss) {
    const lm = 1 + 0.025 * (p.level - 1), k = lm / (f.lm || 1);
    f.level = p.level;
    f.lm = lm;
    f.hp *= k;
    f.maxHp *= k;
    if (f.hpBase) f.hpBase *= k;
  }
  if (p.pat !== void 0) f.pat = p.pat;
  if (p.ex !== void 0) f.ex = exA(p.hero, p.ex);
  if (p.hero !== void 0 && p.hero !== "avesso" && f.clone) {
    f.clone.alive = false;
    f.clone = null;
  }
  const ar = p.arm === void 0 ? f.arm : p.arm;
  if (f.key === p.hero && f.skin === p.skin && f.arm === ar) return;
  f.arm = ar;
  const hp = f.hp, mx = f.maxHp, fm = f.h.form === p.hero || HEROES[p.hero].form === f.key;
  f.key = p.hero;
  f.nu = p.hero === "adapta" ? 0 : 3;
  f.ux = 0;
  f.ad = f.lama = null;
  f.skin = p.skin;
  if (!f.boss) {
    f.h = armar(HEROES[p.hero], f.arm);
    f.r = [0, 0.38, 0.42, 0.5][f.h.w];
    f.gal = 0;
    f.hpBase = f.maxHp = f.h.hp * f.lm * HPK * (f.pat === "epico" || f.arm === "epico" ? EPI_V(p.hero) : 1);
    if (full) f.hp = f.maxHp * Math.min(1, hp / mx || 1);
  }
  f.dash = f.leap = f.wind = null;
  f.whirl = 0;
  f.q = [];
  if (fm) {
    f.hp = hp;
    f.maxHp = mx;
  }
  V2.refit(f);
}
function semEcl(G, V2, f) {
  if (!soAdm(f.key) && !soAdm(f.h.form)) return;
  const lg = ordG();
  Object.assign(f, { form: 0, ml: 0, dz: null, dq: false, jet: null, charm: null, spin: null, sc: 0 });
  setSlot(G, V2, f.i, { hero: lg[Math.random() * lg.length | 0], skin: 0, arm: null, name: f.name }, true);
}
function pack(G, meta, log, LIM2 = 3900) {
  const ix = new Map(G.fs.map((f, i) => [f, i]));
  const s = {
    v: 1,
    m: meta,
    t: R(G.left * 10),
    c: R(Math.max(0, G.count) * 10),
    s: G.score.map(R),
    o: G.over ? [G.over.w] : 0,
    mo: G.moon ? 1 + (G.ecl || 0) : 0,
    f: G.fs.map((f) => [X2(f.x), X2(f.y), R(f.ang * 50), R(f.hp), R(f.maxHp), R(f.sc * 100), R(f.ammo * 10), (f.alive ? 1 : 0) | (f.inv > 0 ? 2 : 0) | (f.stun > 0 ? 4 : 0) | (f.whirl > 0 ? 8 : 0) | (f.dash ? 16 : 0) | (f.merg ? 32 : 0) | (f.reveal > 0 ? 64 : 0) | (f.burn ? 128 : 0) | (f.haste > 0 ? 256 : 0) | (f.dance > 0 ? 512 : 0) | (f.face > 0 ? 1024 : 0) | (f.wind ? 2048 : 0) | (f.jet ? 4096 : 0) | (f.charm ? 8192 : 0) | (f.conf > 0 ? 16384 : 0) | (f.armor > 0 ? 32768 : 0) | (f.ven ? 65536 : 0) | (f.sumi > 0 ? 131072 : 0) | (f.gig > 0 ? 262144 : 0) | (f.preso > 0 ? 524288 : 0) | (f.kazo ? 1048576 : 0) | (f.raiva > 0 ? 2097152 : 0) | (f.eng ? 4194304 : 0) | (f.boca ? 8388608 : 0) | (f.cego > 0 ? 16777216 : 0) | (f.fur > 0 ? 33554432 : 0) | (f.gelo > 0 ? 67108864 : 0) | (f.corte ? 134217728 : 0) | (f.faca > 0 ? 268435456 : 0) | (f.lama ? 536870912 : 0) | (f.tot > 0 ? 1073741824 : 0) | (f.fan ? -2147483648 : 0), f.carry, f.power, R(Math.max(0, f.resp) * 10), f.st.k, f.st.d, f.place, f.leap ? R(f.leap.t / f.leap.T * 100) + 1 : 0, R(Math.max(0, f.dodge) * 10), f.air ? R(f.air.t / f.air.T * 100) + 1 : 0, f.spin ? X2(f.spin.R || 1.3) : 0, f.ux || 0, R(Math.min(99, f.form || 0)), f.ml || 0, (f.dz || 0) + (f.rp ? 64 : 0) + (f.dim ? 4 * (1 + G.fs.findIndex((g) => g.mundo === f.dim)) : 0), ...f.ctl ? [f.tu, R(Math.max(0, f.tc) * 10), R((f.fu || 0) * 100), ...f.h.h3 ? [R(Math.max(0, f.s3) * 10), R(Math.max(0, f.trc) * 10), f.nu] : []] : [], f.tp || 0]),
    p: G.ps.slice(-60).map((p) => [p.id, ART.indexOf(p.art), p.team, X2(p.x), X2(p.y), R(p.vx * 10), R(p.vy * 10), X2(p.r), ix.get(p.src) ?? -1]),
    l: G.lobs.map((l) => [l.id, ART.indexOf(l.art), l.team, X2(l.x0), X2(l.y0), X2(l.x1), X2(l.y1), X2(l.t), X2(l.T), X2(l.r)]),
    z: G.zones.filter((z) => z.kind !== "trail").concat(G.zones.filter((z) => z.kind === "trail").slice(-14)).map((z) => [z.id, ZK.indexOf(z.kind), z.team, X2(z.x), X2(z.y), X2(z.r), R(z.left * 10), R(z.t * 10), ...z.a != null ? [R(z.a * 20)] : []]),
    w: G.totems.map((t) => [t.id, t.team, X2(t.x), X2(t.y), R(t.hp / t.maxHp * 100), R(t.ang * 50), t.dom ? 4 : t.av ? 3 : t.cp ? 8 : t.gu ? 7 : t.zb ? 6 : t.rm ? 5 : t.mk ? 1 : t.cas ? 2 : 0, ...t.av || t.rm || t.gu || t.cp ? [ix.get(t.owner) ?? -1] : t.zb ? [ix.get(t.owner) ?? -1, Object.keys(HEROES).indexOf(t.hk), t.sk] : []]),
    i: G.items.map((i) => [i.id, i.k === "pres" ? 5 : i.k === "alma" ? 4 : i.k === "luz" ? 0 : i.k === "caju" ? 2 : i.k === "faca" ? 3 : 1, X2(i.x), X2(i.y), ...i.k === "pres" ? [i.team] : []]),
    bk: G.broken || ""
  };
  const dz = G.fs.flatMap((f, i) => f.mundo ? [[i, X2(f.mundo.x), X2(f.mundo.y), f.mundo.so || 0]] : []);
  if (dz.length) s.dm = dz;
  if (G.bolhas?.length) s.bo = G.bolhas.map((q) => [X2(q.x), X2(q.y), X2(q.r), R(q.t * 10), q.team, q.de]);
  const bc = G.fs.flatMap((f, i) => f.bic ? [[i, f.bic.fz ? 1 : 0]] : []);
  if (bc.length) s.bc = bc;
  const pn = G.fs.flatMap((f, i) => f.pen ? [[i, X2(f.pen.x), X2(f.pen.y)]] : []);
  if (pn.length) s.pn = pn;
  reiPack(G, s);
  domPack(G, s);
  if (G.crates.length || G.M.sob) s.k = G.crates.map((c) => [c.n, R(c.hp / c.maxHp * 100)]);
  if (G.zone) s.zn = [X2(G.zone.x), X2(G.zone.y), G.zone.own ?? -1];
  if (G.M.sob) s.fg = X2(G.fog);
  if (G.ball) s.b = [...[G.ball.x, G.ball.y, G.ball.vx, G.ball.vy].map(X2), G.ball.dono ? G.ball.dono.i + 1 : 0];
  if (G.over) s.st = G.fs.map((f) => [R(f.st.dmg), f.st.gol || 0, R(f.st.heal), f.st.dep]);
  s.ev = log.map((x) => x.j);
  let j, L2;
  const enc = () => {
    j = JSON.stringify(s);
    L2 = j.length * 3 > LIM2 ? BLEN(j) : j.length;
  };
  enc();
  while (L2 > LIM2 && s.ev.length > 6) {
    s.ev.splice(0, 4);
    enc();
  }
  while (L2 > LIM2 && s.p.length) {
    s.p.splice(0, 5);
    enc();
  }
  while (L2 > LIM2 && s.i.length) {
    s.i.splice(0, 4);
    enc();
  }
  if (L2 > LIM2) {
    s.z = [];
    j = null;
  }
  if (j) Object.defineProperty(s, "_j", { value: j });
  return s;
}
var BLEN = globalThis.Buffer ? (x) => Buffer.byteLength(x) : (x) => new TextEncoder().encode(x).length;
var LK = ["f", "p", "l", "z", "w", "i", "k"];
var NOD = /* @__PURE__ */ new Set(["m", "ev", "d", "q", "tk", "kf", "x", "D", "hs"]);
var eqv = (a, b) => a === b || a == null && b == null;
function dRow(o, a, from) {
  if (!o || o.length !== a.length || a.length > 31 + from) return null;
  let m = 0;
  const v = [];
  for (let j = from; j < a.length; j++) if (!eqv(o[j], a[j])) {
    m |= 1 << j - from;
    v.push(a[j]);
  }
  return m ? [m, ...v] : 0;
}
function dList(P, C, f) {
  if (f) {
    if (!P || P.length !== C.length) return null;
    const o2 = [];
    for (let i = 0; i < C.length; i++) {
      const r = dRow(P[i], C[i], 0);
      if (r === 0) continue;
      o2.push(r ? [i, ...r] : [i, -1, ...C[i]]);
    }
    return o2;
  }
  const M2 = /* @__PURE__ */ new Map();
  for (const r of P || []) M2.set(r[0], r);
  let ch = !P || P.length !== C.length;
  const o = C.map((a, i) => {
    const r = dRow(M2.get(a[0]), a, 1);
    if (r === 0) {
      if (!ch && P[i][0] !== a[0]) ch = true;
      return a[0];
    }
    ch = true;
    return r ? [a[0], ...r] : [a[0], -1, ...a.slice(1)];
  });
  return ch ? o : 0;
}
function dpack(P, s) {
  const d = { d: 1 };
  let x = null;
  for (const k in s) {
    if (NOD.has(k)) continue;
    const a = s[k], b = P[k];
    if (LK.includes(k) && Array.isArray(a) && Array.isArray(b)) {
      const r = dList(b, a, k === "f");
      if (r === 0 || r && !r.length && k === "f") continue;
      if (r) (d.D ||= {})[k] = r;
      else d[k] = a;
      continue;
    }
    if (a === b || a !== null && typeof a === "object" && JSON.stringify(a) === JSON.stringify(b)) continue;
    d[k] = a;
  }
  for (const k in P) if (!NOD.has(k) && !(k in s)) (x ||= []).push(k);
  if (x) d.x = x;
  if (s.m) d.m = s.m;
  if (s.ev) d.ev = s.ev;
  return d;
}
function uRow(o, e, from) {
  if (e[1] === -1) return from ? [e[0], ...e.slice(2)] : e.slice(2);
  const r = o.slice();
  let m = e[1], k = 2;
  for (let j = 0; m; j++, m >>>= 1) if (m & 1) r[j + from] = e[k++];
  return r;
}
function undelta(B, d) {
  const o = {};
  for (const k in B) if (!NOD.has(k)) o[k] = B[k];
  for (const k of d.x || []) delete o[k];
  for (const k in d) if (!NOD.has(k)) o[k] = d[k];
  for (const k in d.D || {}) {
    const e = d.D[k], P = Array.isArray(B[k]) ? B[k] : [];
    if (!Array.isArray(e)) continue;
    if (k === "f") {
      const r = P.slice();
      for (const q of e) if (Array.isArray(q) && r[q[0]]) r[q[0]] = uRow(r[q[0]], q, 0);
      o.f = r;
    } else {
      const M2 = /* @__PURE__ */ new Map();
      for (const r of P) if (Array.isArray(r)) M2.set(r[0], r);
      o[k] = e.map((q) => Array.isArray(q) ? M2.has(q[0]) || q[1] === -1 ? uRow(M2.get(q[0]), q, 1) : [q[0]] : M2.get(q) || [q]);
    }
  }
  return o;
}
var DROP = /* @__PURE__ */ new Set(["fade", "puff", "bnc", "miss", "brk", "count"]);
function logEvents(G, log, now2, seq) {
  for (const e of G.ev) {
    if (e.e === "brk") {
      const k = e.j * G.W + e.i;
      G.broken = (G.broken || "") + B64[k >> 6] + B64[k & 63];
      continue;
    }
    if (DROP.has(e.e) || e.e === "hit" && e.dot && e.d < 60) continue;
    const o = { n: ++seq.n, ...e };
    for (const k of ["x", "y", "ang", "lx", "ly", "r", "arc", "v"]) if (o[k] != null) o[k] = R(o[k] * 100) / 100;
    for (const k of ["id", "src", "by"]) if (o[k] != null) {
      const i = G.fs.findIndex((f) => f.id === o[k]);
      if (i < 0) delete o[k];
      else o[k] = i;
    }
    log.push({ t: now2, j: o });
  }
  while (log.length && now2 - log[0].t > 0.6) log.shift();
}
function readInput(f, pr, dt, G) {
  const q = Array.isArray(pr?.q) ? pr.q : null;
  const c = f.rin || (f.rin = { mx: 0, my: 0 });
  if (!q) return;
  {
    const mv = !!(f.dodgeT > 0 || f.dash || f.leap || f.stun || f.eng || f.air || f.preso || f.whirl || f.spin || f.jet || hyp6(f.kx || 0, f.ky || 0) > 0.2);
    if (mv && !f.mvS) f.tp = ((f.tp || 0) + 1) % 1e6;
    f.mvS = mv;
  }
  {
    const v = f.spd || f.h.speed * SPD;
    f.qb = Math.min(v * 0.3 + 0.3, (f.qb ?? 0.5) + v * 0.25 * dt);
  }
  if (G && !(G.count > 0) && !f.mvS && (q[18] | 0) === (f.tp || 0) && q[16] != null && (q[16] !== f.qx || q[17] !== f.qy)) {
    f.qx = q[16];
    f.qy = q[17];
    const x = num(q[16], 0, 1e5) / 100, y = num(q[17], 0, 1e5) / 100, d = hyp6(x - f.x, y - f.y), lim2 = f.qb + 0.12;
    if (f.alive && d > 0.02 && d < lim2 && !f.dash && !f.leap && !f.stun && !f.eng && !f.boca && !f.air && !f.preso && !f.whirl && !f.spin && !f.charm && !f.jet && !(f.gelo > 0) && hyp6(f.kx || 0, f.ky || 0) < 0.2 && x > 0.3 && y > 0.3 && x < G.W - 0.3 && y < G.H - 0.3 && (f.fan || !G.solid(x, y) && G.los(f.x, f.y, x, y) && (f.h.swim || !G.solid((f.x + x) / 2, (f.y + y) / 2)))) {
      f.x = f.px = x;
      f.y = f.py = y;
      f.qb = Math.max(-0.12, f.qb - d);
    } else if (f.alive && d > 0.02 && !f.dash && !f.leap && !f.stun && !f.eng && !f.boca && !f.air && !f.preso && !f.whirl && !f.spin && !f.charm && !f.jet && !(f.gelo > 0) && hyp6(f.kx || 0, f.ky || 0) < 0.2) {
      const an = f.an || (f.an = { v: 0, p: 0, t: 0 });
      if (d >= lim2 * 1.6) an.v++;
      else if (!f.fan && (G.solid(x, y) || !G.los(f.x, f.y, x, y))) an.p++;
    }
  }
  {
    const n2 = q[21] | 0;
    if (f.emn == null) f.emn = n2;
    else if (n2 !== f.emn) {
      f.emn = n2;
      f.emq = q[22] | 0;
    }
  }
  c.mx = num(q[0], -100, 100) / 100;
  c.my = num(q[1], -100, 100) / 100;
  c.aim = q[10] == null || q[10] === 9999 ? null : num(q[10], -1e4, 1e4) / 100;
  const l = f.sq || (f.sq = [q[2], q[5], q[8], q[11], q[12], q[15]]);
  if ((q[19] || 0) !== (f.sqa || 0)) {
    f.sqa = q[19] || 0;
    c.ada = q[19] ? 1 : null;
    f.ta = 0.3;
  }
  if ((f.ta -= dt) <= 0) c.ada = null;
  if (q[15] !== l[5]) {
    l[5] = q[15];
    c.su3 = q[15] ? q[20] == null || q[20] === 9999 ? 1 : { a: num(q[20], -1e4, 1e4) / 100 } : null;
    f.t3 = 0.3;
  }
  if ((f.t3 -= dt) <= 0) c.su3 = null;
  if (q[12] !== l[4]) {
    l[4] = q[12];
    c.tru = q[12] ? { ang: num(q[13], -1e4, 1e4) / 100, dist: num(q[14], 0, 3e3) / 100 } : null;
    f.tq = 0.3;
  }
  if ((f.tq -= dt) <= 0) c.tru = null;
  if (q[11] !== l[3]) {
    l[3] = q[11];
    c.deus = q[11] ? true : null;
    f.tz = 0.4;
  }
  if ((f.tz -= dt) <= 0) c.deus = null;
  if (q[2] !== l[0]) {
    l[0] = q[2];
    c.fire = { ang: num(q[3], -1e4, 1e4) / 100, dist: num(q[4], 0, 3e3) / 100 };
    f.tf = 0.3;
  }
  if (q[5] !== l[1]) {
    l[1] = q[5];
    c.sup = { ang: num(q[6], -1e4, 1e4) / 100, dist: num(q[7], 0, 3e3) / 100 };
    f.ts = 0.3;
  }
  if (q[8] !== l[2]) {
    l[2] = q[8];
    c.dodge = num(q[9], -1e4, 1e4) / 100;
    f.td = 0.2;
  }
  if ((f.tf -= dt) <= 0) c.fire = null;
  if ((f.ts -= dt) <= 0) c.sup = null;
  if ((f.td -= dt) <= 0) c.dodge = null;
}

// src/balance.js
var BF = [["hp", "Vida", 25, 400], ["dm", "Dano do ataque", 25, 400], ["sp", "Velocidade", 50, 200], ["rl", "Rapidez da recarga", 25, 400], ["rg", "Alcance", 50, 200], ["su", "For\xE7a do especial (dano do ult; na Lila e no Adaptador, a dura\xE7\xE3o)", 25, 400], ["ch", "Carga do especial", 25, 400]];
var BTR = [["td", "Transforma\xE7\xE3o: dano base", 25, 400], ["th", "Transforma\xE7\xE3o: vida", 25, 400], ["tr", "Transforma\xE7\xE3o: alcance do ataque", 50, 300], ["tt", "Transforma\xE7\xE3o: tempo", 50, 300]];
var BTL = ["tl", "Transforma\xE7\xE3o: dist\xE2ncia do corpo", 50, 300];
var bfK = (k) => k === "mago" ? [...BF, ...BTR, BTL] : k === "rei" ? BF.filter((x) => x[0] !== "su") : Object.values(HEROES).some((h) => h.form === k) ? [...BF, ...BTR] : BF;
var B0 = JSON.parse(JSON.stringify(HEROES));
var KEYS = [...ORDER, SECRET];
var FO = Object.keys(HEROES).filter((k) => HEROES[k].form);
function cleanBal(o) {
  const r = {};
  if (o && typeof o === "object") for (const k of KEYS) {
    const a = Object.hasOwn(o, k) ? o[k] : null;
    if (!a || typeof a !== "object") continue;
    for (const [f, , lo, hi] of bfK(k)) {
      const v = Math.round(+a[f]);
      if (Number.isFinite(v) && v !== 100) (r[k] ??= {})[f] = Math.min(hi, Math.max(lo, v));
    }
  }
  return r;
}
function applyBal(o) {
  const b = cleanBal(o);
  for (const k of [...KEYS, ...FO]) {
    const h = HEROES[k], z = B0[k], m = (f) => (b[HEROES[k].form || k]?.[f] ?? 100) / 100;
    h.tb = { su: m("su"), td: m("td"), th: m("th"), tr: m("tr"), tt: m("tt"), tl: m("tl") };
    const dT = z.form ? m("td") : 1, aT = z.form ? m("tr") : 1;
    h.hp = z.hp * m("hp");
    h.speed = +(z.speed * m("sp")).toFixed(2);
    h.reload = z.reload / m("rl");
    h.superCost = z.superCost / m("ch");
    for (const f of ["dmg", "heal", "burn", "ven"]) if (z.atk[f]) h.atk[f] = z.atk[f] * m("dm") * dT;
    h.atk.range = +(z.atk.range * m("rg") * aT).toFixed(1);
    for (const f of ["dmg", "hp", "fall", "tot"]) if (z.sup[f]) h.sup[f] = z.sup[f] * m("su");
    if (z.sup.zone) {
      for (const f of ["dmg", "heal"]) if (z.sup.zone[f]) h.sup.zone[f] = z.sup.zone[f] * m("su");
    }
  }
  return b;
}

// src/ajuste.js
var nu2 = (v, x) => Math.max(0, Math.min(x, Math.floor(+v) || 0));
var ob2 = (v) => v && typeof v === "object" && !Array.isArray(v) ? v : {};
var tab = (d, k) => d[k] = ob2(d[k]);
var MOE = ["esm", "sem", "ped", "best"];
function poe(d, tr, m) {
  m = ob2(m);
  const s = (a, v, x) => m.mais ? nu2((+a || 0) + (Math.floor(+v) || 0), x) : nu2(v, x);
  for (const k of MOE) if (Number.isFinite(+ob2(m.m)[k]) && ob2(m.m)[k] !== null) d[k] = s(d[k], m.m[k], 999999);
  const b = tab(d, "bau");
  for (const k of ["m", "a", "s"]) if (ob2(m.b)[k] != null && Number.isFinite(+m.b[k])) b[k] = s(b[k], m.b[k], 999);
  for (const h of ORDER) {
    const x = ob2(m.h)[h];
    if (!x || typeof x !== "object") continue;
    if (x.lv != null) tab(d, "lv")[h] = Math.max(1, nu2(x.lv, MAXLV));
    if (x.on != null) tab(d, "hx")[h] = x.on ? 1 : -1;
    if (x.ex != null) tab(d, "ex")[h] = m.mais ? tab(d, "ex")[h] | 0 | nu2(x.ex, 7) : nu2(x.ex, 7);
    if (x.tr != null && tr) tr[h] = nu2(x.tr, 99999);
    const li = (k, l, ok) => {
      const t = tab(d, k), o = m.mais ? { ...ob2(t[h]) } : {};
      for (const i of Array.isArray(l) ? l.slice(0, 12) : []) if (ok(i)) o[i] = 1;
      t[h] = o;
    };
    if (x.sk) li("sk", x.sk, (i) => i > 0 && i < 10 && Number.isInteger(i));
    if (x.eg) li("eng", x.eg, (i) => typeof i === "string" && Object.hasOwn(PAT, i));
  }
  if (typeof m.nick === "string") {
    const v = m.nick.replace(/[^\p{L}\p{N} _.-]/gu, "").trim().slice(0, 14);
    if (v) d.nick = v;
  }
  if (typeof m.hero === "string" && (ORDER.includes(m.hero) || m.hero === "eclipse")) d.hero = m.hero;
  for (const h in ob2(d.skin)) if (d.skin[h] && !ob2(ob2(d.sk)[h])[d.skin[h]]) d.skin[h] = 0;
  for (const h in ob2(d.eq)) if (Array.isArray(d.eq[h])) d.eq[h] = d.eq[h].map((e) => e && ob2(ob2(d.eng)[h])[e] ? e : null);
  d.v34 = 1;
  return d;
}

// src/loja.js
var BC = { m: 150, a: 400, s: 40 };
var BM = { m: "sem", a: "sem", s: "esm" };
var ob3 = (v) => v && typeof v === "object" && !Array.isArray(v) ? v : {};
var heroAberto = (d, k) => k === "saci" || ob3(d.hx)[k] === 1 || ob3(d.hx)[k] !== -1 && (TROF[k] ? (+d.tmx || 0) >= TROF[k] : (+d.best || 0) >= UNLOCK[k]);
function ofertasConta(d) {
  const o = [];
  for (const h of ORDER) {
    if (!heroAberto(d, h)) continue;
    for (const i of skL(h)) if (skE(h, i) === "l" && !ob3(ob3(d.sk)[h])[i]) o.push({ id: "v" + h + i, tp: "v", h, i, m: "esm", p: skP(h, i) });
  }
  o.push({ id: "alma", tp: "p", n: 25, m: "sem", p: 250 });
  o.push({ id: "ouro", tp: "o", n: 400, m: "esm", p: 10 });
  return o;
}
var hoje = () => (/* @__PURE__ */ new Date()).toLocaleDateString("sv");

// src/contas.js
var import_fs = __toESM(require("fs"), 1);
var import_crypto3 = require("crypto");

// node_modules/pg/esm/index.mjs
var import_lib = __toESM(require_lib2(), 1);
var Client = import_lib.default.Client;
var Pool = import_lib.default.Pool;
var Connection = import_lib.default.Connection;
var types = import_lib.default.types;
var Query = import_lib.default.Query;
var DatabaseError = import_lib.default.DatabaseError;
var escapeIdentifier = import_lib.default.escapeIdentifier;
var escapeLiteral = import_lib.default.escapeLiteral;
var Result = import_lib.default.Result;
var TypeOverrides = import_lib.default.TypeOverrides;
var defaults = import_lib.default.defaults;
var esm_default = import_lib.default;

// src/contas.js
var sc = (p, s) => new Promise((r, j) => (0, import_crypto3.scrypt)(p, s, 32, { N: 16384, r: 8, p: 1 }, (e, k) => e ? j(e) : r(k)));
var sha2 = (t) => (0, import_crypto3.createHash)("sha256").update(t).digest("hex");
var tokOk = (l, tok) => {
  if (typeof tok !== "string") return false;
  const h = sha2(tok), hb = Buffer.from(h);
  let ok = false;
  for (const x of l || []) if (typeof x === "string" && x.length === h.length && (0, import_crypto3.timingSafeEqual)(Buffer.from(x), hb)) ok = true;
  return ok;
};
var nomeOk = (n2) => typeof n2 === "string" && /^[\p{L}\p{N}_ .-]{3,14}$/u.test(n2) && n2 !== "retsuko" && n2 !== "__proto__" && n2 !== "constructor";
var dadosOk = (d) => d && typeof d === "object" && !Array.isArray(d) && JSON.stringify(d).length <= 12e3;
var ob4 = (v) => v && typeof v === "object" && !Array.isArray(v) ? v : {};
var nn = (v, x = 999999) => Math.max(0, Math.min(x, Math.floor(+v) || 0));
var chv = (o) => Object.keys(ob4(o)).length;
var valor = (d) => {
  let o = nn(d.sem), a = nn(d.ped), g = nn(d.esm), sk = 0;
  for (const h of ORDER) {
    const l = nn(ob4(d.lv)[h], MAXLV) || 1;
    for (let i = 1; i < l; i++) {
      o += lvCost(i);
      a += lvPed(i);
    }
    const x = nn(ob4(d.ex)[h], 7);
    for (let i = 0; i < 3; i++) if (x >> i & 1) o += EXC[i];
    o += PATC * chv(ob4(d.eng)[h]);
    sk += chv(ob4(d.sk)[h]);
  }
  const b = ob4(d.bau);
  o += 150 * nn(b.m, 999) + 400 * nn(b.a, 999);
  return { o, a, g: g + 40 * nn(b.s, 999) + 40 * sk, sk };
};
var zera = (c) => {
  if (c.zg1) return;
  c.zg1 = 1;
  if (c.d) {
    c.d.esm = 0;
    c.d.zg1 = 1;
    c.d.t = Math.max(Date.now(), (+c.d.t || 0) + 1);
    c.d.sv = (c.d.sv | 0) + 1;
  }
};
function confere(v, d, tt = 0) {
  const eraAdm = (x) => x && (x.sec === true || nn(x.sem) >= 999990 && nn(x.esm) >= 999990);
  delete d.pend;
  delete d.adm;
  d.sec = false;
  if (eraAdm(v)) v = null;
  if (eraAdm(d)) {
    for (const k of ["sem", "esm", "ped"]) d[k] = 0;
    for (const k of ["lv", "ex", "sk", "hx", "eng", "eq", "skin"]) d[k] = {};
    d.bau = { m: 0, a: 0, s: 0 };
    d.best = d.pen = Math.min(240, nn(d.games) * 8);
    d.cam = 0;
    d.tmx = nn(tt);
  }
  for (const k of ["lv", "own", "hx", "ex", "sk", "skin", "eng", "eq", "tr"]) if (d[k] && typeof d[k] === "object") delete d[k].eclipse;
  if (d.hero === "eclipse" || !ORDER.includes(d.hero)) d.hero = "saci";
  for (const k of ["sem", "esm", "ped", "best", "pen", "tmx", "games", "wins"]) d[k] = nn(d[k]);
  for (const h of ORDER) {
    if (ob4(d.lv)[h] != null) d.lv[h] = Math.max(1, nn(d.lv[h], MAXLV));
    if (ob4(d.ex)[h] != null) d.ex[h] = nn(d.ex[h], 7);
  }
  const novo2 = !v;
  v = v || { sem: 0, esm: 0, ped: 0, best: 0, tmx: 0, games: 0, bau: {} };
  d.tkv = nn(v.tkv);
  const seg = novo2 ? 0 : Math.max(0, Math.min(604800, (Date.now() - (v.ct || v.t || Date.now())) / 1e3)), jg = Math.max(0, d.games - nn(v.games)), j = novo2 ? Math.min(jg, 3e3) : Math.min(jg, seg / 25 + 4), A = valor(v), B = valor(d), sus = [];
  if (B.o > A.o + 9e3 + 2600 * j) {
    sus.push("ouro");
    d.sem = Math.min(d.sem, nn(v.sem) + 3e3 + 900 * j);
    for (const k of ["lv", "ex", "eng"]) d[k] = v[k] || {};
    d.bau = { ...ob4(d.bau), m: nn(ob4(v.bau).m, 999), a: nn(ob4(v.bau).a, 999) };
  }
  if (B.a > A.a + 260 + 90 * j) {
    sus.push("almas");
    d.ped = Math.min(d.ped, nn(v.ped) + 60 + 20 * j);
    d.lv = v.lv || {};
  }
  if (B.g > A.g + 420 + 60 * j + 160 * Math.max(0, B.sk - A.sk) || B.sk > A.sk + 6 + j * 0.2) {
    sus.push("gemas");
    d.esm = Math.min(d.esm, nn(v.esm) + 60 + 12 * j);
    d.sk = v.sk || {};
    d.bau = { ...ob4(d.bau), s: nn(ob4(v.bau).s, 999) };
  }
  if (d.best > nn(v.best) + 60 + 30 * j) {
    sus.push("folhas");
    d.best = nn(v.best) + Math.floor(20 + 12 * j);
    d.pen = Math.min(d.pen, d.best);
  }
  if (!novo2 && typeof d.nick === "string" && d.nick !== v.nick && v.nick && !["Voc\xEA", "Jogador"].includes(v.nick) && !((+d.esm || 0) <= (+v.esm || 0) - 50)) d.nick = v.nick;
  {
    const tj = Math.max(0, Math.min(9e12, Math.floor(+d.tj) || 0)), tv = Math.max(0, Math.floor(+v.tj) || 0);
    d.tj = novo2 ? Math.min(tj, 36e5) : Math.min(tj, tv + seg * 1e3 + 12e4);
    if (d.tj < tv) d.tj = tv;
  }
  const mt = Math.max(nn(v.tmx), nn(tt)) + (novo2 ? 14 * j : 30);
  if (d.tmx > mt) {
    sus.push("trof\xE9us");
    d.tmx = Math.floor(mt);
  }
  const hx = {};
  for (const h of ORDER) {
    const x = ob4(v.hx)[h];
    if (x === 1 || x === -1) hx[h] = x;
    else if (novo2 && ob4(d.hx)[h] === -1) hx[h] = -1;
  }
  if (d.nev || v.nev) {
    d.nev = nevConfere(v.nev, d.nev || v.nev, j);
    for (const k of d.nev.g) if (hx[k] !== -1) hx[k] = 1;
  }
  if (!hx.noel && (ob4(v.lv).noel || ob4(v.tr).noel)) hx.noel = 1;
  d.hx = hx;
  for (const h in ob4(d.skin)) if (d.skin[h] && !ob4(ob4(d.sk)[h])[d.skin[h]]) d.skin[h] = 0;
  d.ct = Date.now();
  return sus;
}
async function contas(arq) {
  let get, put, tx, top, busca, nomes, snap, hist, velha, geral = null, tipo = "arquivo";
  const sb = String(process.env.SENHA_BANCO || "").trim().replace(/^\[(.*)\]$/, "$1"), bc = String(process.env.BANCO || "").trim();
  let cru = process.env.DATABASE_URL || "";
  if (sb && bc) cru = bc.replace("@", ":" + encodeURIComponent(sb) + "@");
  const url = cru.match(/postgres(?:ql)?:\/\/[^\s'"`]+/)?.[0];
  if (cru.trim() && !url) throw Error("DATABASE_URL precisa come\xE7ar com postgresql://");
  if (url) {
    const local = /localhost|127\.0\.0\.1/.test(url) || !/\./.test(new URL(url).hostname);
    const P = new esm_default.Pool({ connectionString: url, max: 4, ssl: local ? false : { rejectUnauthorized: false }, connectionTimeoutMillis: 1e4 });
    P.on("error", (e) => console.error("Banco:", e.message));
    await P.query("create table if not exists flocorios_contas(nome text primary key,c jsonb not null,em timestamptz default now())").catch((e) => {
      P.end().catch(() => {
      });
      throw e;
    });
    await P.query("create table if not exists flocorios_geral(chave text primary key,v jsonb not null)");
    await P.query("create table if not exists flocorios_hist(id bigserial primary key,nome text not null,c jsonb not null,motivo text,em timestamptz default now())");
    await P.query("create index if not exists flocorios_hist_nome on flocorios_hist(nome,id desc)");
    snap = async (n2, motivo, ja) => {
      try {
        const r = await P.query("insert into flocorios_hist(nome,c,motivo) select nome,c,$2 from flocorios_contas where nome=$1 and ($3 or not exists(select 1 from flocorios_hist where nome=$1 and em>now()-interval '10 minutes'))", [n2, motivo || "jogo", !!ja]);
        if (r.rowCount) await P.query("delete from flocorios_hist where nome=$1 and id not in(select id from flocorios_hist where nome=$1 order by id desc limit 40) and id not in(select min(id) from flocorios_hist where nome=$1 and em>now()-interval '30 days' group by em::date)", [n2]);
      } catch (e) {
        console.error("Hist\xF3rico:", e.message);
      }
    };
    hist = async (n2) => (await P.query("select id,em,motivo,c from flocorios_hist where nome=$1 order by id desc limit 70", [n2])).rows.map((r) => ({ id: +r.id, t: +r.em, motivo: r.motivo, c: r.c }));
    velha = async (n2, id) => (await P.query("select c from flocorios_hist where nome=$1 and id=$2", [n2, id])).rows[0]?.c || null;
    for (const t of ["flocorios_contas", "flocorios_geral", "flocorios_hist"]) await P.query("alter table " + t + " enable row level security").catch(() => {
    });
    geral = { ler: async () => (await P.query("select v from flocorios_geral where chave='servidor'")).rows[0]?.v || null, por: (v) => P.query("insert into flocorios_geral(chave,v) values('servidor',$1) on conflict(chave) do update set v=$1", [JSON.stringify(v)]), pk: (k, v) => P.query("insert into flocorios_geral(chave,v) values($1,$2) on conflict(chave) do update set v=$2", [k, JSON.stringify(v)]), lk: async (k) => (await P.query("select v from flocorios_geral where chave=$1", [k])).rows[0]?.v ?? null, dk: (k) => P.query("delete from flocorios_geral where chave=$1", [k]), lp: async (p) => (await P.query("select chave,v from flocorios_geral where starts_with(chave,$1)", [p])).rows.map((r) => ({ k: r.chave, v: r.v })) };
    get = async (n2) => (await P.query("select c from flocorios_contas where nome=$1", [n2])).rows[0]?.c || null;
    put = async (n2, c, novo2) => (novo2 || await snap(n2), await P.query(novo2 ? "insert into flocorios_contas(nome,c) values($1,$2) on conflict do nothing" : "update flocorios_contas set c=$2,em=now() where nome=$1 and coalesce((c->'d'->>'tv')::int,0)<=coalesce(($2::jsonb->'d'->>'tv')::int,0)", [n2, JSON.stringify(c)])).rowCount > 0;
    tx = async (ns, f) => {
      for (const n2 of ns) await snap(n2);
      const k = await P.connect();
      let er;
      try {
        await k.query("begin");
        const R2 = {};
        for (const n2 of [...ns].sort()) R2[n2] = (await k.query("select c from flocorios_contas where nome=$1 for update", [n2])).rows[0]?.c || null;
        const x = f(R2);
        if (!x.ok) {
          await k.query("rollback");
          return x;
        }
        for (const n2 of ns) await k.query("update flocorios_contas set c=$2,em=now() where nome=$1", [n2, JSON.stringify(R2[n2])]);
        await k.query("commit");
        return x;
      } catch (e) {
        er = e;
        await k.query("rollback").catch(() => {
        });
        throw e;
      } finally {
        k.release(er);
      }
    };
    top = async () => (await P.query("select nome,c->'tr' tr,(c->>'tt')::int tt,c->'d'->>'tj' tj,c->'d'->>'nick' nk from flocorios_contas where coalesce((c->>'tt')::int,0)>0 order by 3 desc limit 200")).rows;
    busca = async (q, p) => {
      const L2 = "%" + q.replace(/[%_\\]/g, "") + "%", r = await P.query(`select nome,c from flocorios_contas where nome like $1 and nome<>'#dono' order by em desc limit 30 offset $2`, [L2, p * 30]), t = await P.query(`select count(*)::int n from flocorios_contas where nome like $1 and nome<>'#dono'`, [L2]);
      return { l: r.rows, t: t.rows[0].n };
    };
    nomes = async () => (await P.query(`select nome from flocorios_contas where nome<>'#dono' limit 20000`)).rows.map((r) => r.nome);
    tipo = "banco de dados";
  } else {
    let A = /* @__PURE__ */ Object.create(null), t = null;
    try {
      Object.assign(A, JSON.parse(import_fs.default.readFileSync(arq, "utf8")));
    } catch {
    }
    get = async (n2) => A[n2] ? JSON.parse(JSON.stringify(A[n2])) : null;
    const grava2 = () => {
      t = null;
      try {
        import_fs.default.writeFileSync(arq + ".tmp", JSON.stringify(A));
        import_fs.default.renameSync(arq + ".tmp", arq);
      } catch (e) {
        console.error("Contas:", e.message);
      }
    };
    put = async (n2, c, novo2) => {
      if (novo2 && A[n2]) return false;
      if (!novo2 && A[n2] !== c) await snap(n2);
      A[n2] = c;
      t ??= setTimeout(grava2, 400);
      return true;
    };
    tx = async (ns, f) => {
      const R2 = {};
      for (const n2 of ns) R2[n2] = A[n2] ? JSON.parse(JSON.stringify(A[n2])) : null;
      const x = f(R2);
      if (x.ok) {
        for (const n2 of ns) A[n2] = R2[n2];
        t ??= setTimeout(grava2, 400);
      }
      return x;
    };
    const H = /* @__PURE__ */ Object.create(null);
    let hid = 0;
    snap = async (n2, motivo, ja) => {
      if (!A[n2]) return;
      const l = H[n2] ||= [];
      if (!ja && l[0] && Date.now() - l[0].t < 6e5) return;
      l.unshift({ id: ++hid, t: Date.now(), motivo: motivo || "jogo", c: JSON.parse(JSON.stringify(A[n2])) });
      l.length = Math.min(l.length, 70);
    };
    hist = async (n2) => H[n2] || [];
    velha = async (n2, id) => H[n2]?.find((x) => x.id === id)?.c || null;
    top = async () => Object.entries(A).filter(([, c]) => c.tt > 0).sort((a, b) => b[1].tt - a[1].tt).slice(0, 200).map(([nome, c]) => ({ nome, tr: c.tr, tt: c.tt, tj: c.d?.tj, nk: c.d?.nick }));
    busca = async (q, p) => {
      const l = Object.entries(A).filter(([n2]) => n2 !== "#dono" && n2.includes(q)).sort((a, b) => (b[1].d?.t || 0) - (a[1].d?.t || 0));
      return { l: l.slice(p * 30, p * 30 + 30).map(([nome, c]) => ({ nome, c })), t: l.length };
    };
    nomes = async () => Object.keys(A).filter((n2) => n2 !== "#dono");
    process.on("exit", () => t && grava2());
    for (const s of ["SIGTERM", "SIGINT"]) process.on(s, () => process.exit(0));
  }
  const fila = /* @__PURE__ */ new Map(), uma = (n2, f) => {
    const p = (fila.get(n2) || Promise.resolve()).then(f, f);
    fila.set(n2, p);
    p.finally(() => fila.get(n2) === p && fila.delete(n2)).catch(() => {
    });
    return p;
  };
  const trava = (l, f) => [...new Set(l)].sort().reverse().reduce((g, n2) => () => uma(n2, g), f)(), marca2 = (c, id) => {
    c.d.t = Math.max(Date.now(), (+c.d.t || 0) + 1);
    c.d.sv = (c.d.sv | 0) + 1;
    if (id) c.tid = [...c.tid || [], id].slice(-60);
  };
  const DN2 = "#dono", novoTok = (c) => {
    const t = (0, import_crypto3.randomBytes)(24).toString("hex");
    c.tk = [...c.tk || [], sha2(t)].slice(-6);
    return t;
  };
  let rk = null, rkT = 0;
  const lista = async () => {
    if (!rk || Date.now() - rkT > 8e3) {
      rk = (await top()).map((x) => {
        const b = Object.entries(x.tr || {}).sort((a, b2) => b2[1] - a[1])[0] || ["saci", 0];
        const tr = {};
        for (const k in x.tr || {}) if (+x.tr[k] > 0) tr[k] = +x.tr[k] | 0;
        return [x.nome, x.tt, b[0], b[1], tr, Math.max(0, +x.tj || 0), typeof x.nk === "string" ? x.nk.slice(0, 14) : ""];
      });
      rkT = Date.now();
    }
    return rk;
  };
  return {
    tipo,
    geral,
    async dono(n2, tok) {
      n2 = typeof n2 === "string" ? n2.toLowerCase() : "";
      if (!nomeOk(n2) || typeof tok !== "string") return null;
      const c = await get(n2);
      return c && !c.bl && tokOk(c.tk, tok) ? n2 : null;
    },
    // igual ao dono(), mas também devolve o total de troféus de verdade da conta (c.tt), para
    // o encaixe da ranqueada considerar o nível de quem está entrando — nunca o que o cliente alega
    async donoTt(n2, tok) {
      n2 = typeof n2 === "string" ? n2.toLowerCase() : "";
      if (!nomeOk(n2) || typeof tok !== "string") return null;
      const c = await get(n2);
      return c && !c.bl && tokOk(c.tk, tok) ? { n: n2, tt: c.tt || 0 } : null;
    },
    // se a conta foi bloqueada durante a partida (alguém baniu no meio do jogo), não soma troféu nem XP:
    // sem isso, quem é banido no meio de uma partida ainda saía ganhando quando ela termina.
    // usa tx() (select ... for update + transação de verdade), não só get/put: antes, duas partidas
    // terminando quase junto para a mesma conta podiam ler o mesmo saldo antigo e uma delas sobrescrevia
    // o troféu/XP que a outra tinha acabado de somar. tx() trava a linha no banco até gravar.
    ponto(n2, h, r, vip) {
      if (!ORDER.includes(h) && h !== "eclipse") return Promise.resolve(null);
      return uma(n2, () => tx([n2], (R2) => {
        const c = R2[n2];
        if (!c || c.bl) return { ok: 0 };
        const tr = c.tr ||= {}, { d, sq, us } = vipPonto(tr[h] || 0, h, c.sq | 0, r, vip);
        c.sq = sq;
        c.pas = psOk(c.pas);
        c.pas.xp = Math.min(PSN * PSX, c.pas.xp + psPt(r) + misSoma(c.pas, r, !!vip));
        tr[h] = Math.max(0, (tr[h] || 0) + d);
        c.tt = Object.values(tr).reduce((a, b) => a + b, 0);
        return { ok: 1, v: { h, d, tr, sq: c.sq, us } };
      })).then((x) => x.v || null);
    },
    // só o dono, com pedido assinado. A senha nunca aparece: só dá para trocar por outra
    // troca entre duas contas, tudo ou nada: a dá A e recebe B; b dá B e recebe A. O número id só vale uma vez por conta
    troca(a, b, A, B, id) {
      if (a === b) return Promise.resolve({ erro: "mesma" });
      return trava([a, b], () => tx([a, b], (R2) => {
        const p = R2[a], q = R2[b];
        if (!p?.d || !q?.d || p.bl || q.bl) return { erro: "nao" };
        if (p.av || q.av) return { erro: "venda" };
        if ((p.tid || []).includes(id) || (q.tid || []).includes(id)) return { erro: "feita" };
        if (a !== DN2 && (p.d.games | 0) < TRC.JOGOS || b !== DN2 && (q.d.games | 0) < TRC.JOGOS) return { erro: "nova" };
        if (!trTemL(p.d, A)) return { erro: "dono" };
        if (!trTemL(q.d, B)) return { erro: "falta" };
        if (trJa(p.d, B) || trJa(q.d, A)) return { erro: "ja" };
        if (a !== DN2 && !trCabe(p.d, A, B) || b !== DN2 && !trCabe(q.d, B, A)) return { erro: "cheia" };
        trAplica(p.d, A, B);
        trAplica(q.d, B, A);
        for (const c of [p, q]) marca2(c, id);
        return { ok: 1, tv: [p.d.tv, q.d.tv] };
      }));
    },
    // espelho da conta do dono: só o que dá para trocar. Aparelho com número de troca velho recebe o que vale
    espelho(n2, x) {
      return uma(n2, async () => {
        x = x && typeof x === "object" ? x : {};
        const c = await get(n2), d = { sk: {}, skin: {}, games: 0, tv: nn(x.tv), t: Date.now() };
        for (const k of ["sem", "esm", "ped"]) d[k] = nn(x[k], 999999);
        for (const h of ORDER) for (const i in ob4(ob4(x.sk)[h])) if (/^\d$/.test(i) && ob4(x.sk)[h][i]) (d.sk[h] ??= {})[i] = 1;
        if (c && (c.d?.tv | 0) > (d.tv | 0)) return { velho: 1, d: c.d };
        if (!c) await put(n2, { d, tk: [], zg1: 1 }, true);
        else {
          c.d = d;
          if (!await put(n2, c)) {
            const w = await get(n2);
            return { velho: 1, d: w?.d };
          }
        }
        return { ok: 1 };
      });
    },
    // passe: progresso e pegar prêmio (o servidor confere nível, fileira e se já foi pego)
    async passe(n2) {
      const c = await get(n2);
      return c ? psOk(c.pas) : null;
    },
    // gasta um token de visual: o servidor confere o token e o visual e entrega na conta
    usaToken(n2, h, i) {
      const x = { t: "sk", h, i };
      return trava([n2], () => tx([n2], (R2) => {
        const c = R2[n2];
        if (!c?.d || c.bl) return { erro: "nao" };
        if (!(c.d.tkv > 0)) return { erro: "semtk" };
        if (!(i >= 1 && i <= 4) || !trOk(x)) return { erro: "nao" };
        if (trTemL(c.d, [x])) return { erro: "tem" };
        const L2 = [{ t: "tkv", q: -1 }, x];
        trAplica(c.d, [], L2);
        marca2(c, "");
        return { ok: 1, tv: c.d.tv, l: L2 };
      }));
    },
    pegaPasse(n2, l, tab2, pro) {
      return trava([n2], () => tx([n2], (R2) => {
        const c = R2[n2];
        if (!c?.d || c.bl) return { erro: "nao" };
        const o = c.pas = psOk(c.pas), nv = psNv(o.xp), L2 = [];
        for (const [i, k] of l) {
          const q = k ? o.p : o.g, x = tab2[i]?.[k];
          if (!Number.isInteger(i) || i < 0 || i >= nv || k && !pro || q.includes(i) || !x) continue;
          q.push(i);
          L2.push(x.t === "sk" && (trTemL(c.d, [x]) || L2.some((y) => y.t === "sk" && y.h === x.h && y.i === x.i)) ? { t: "esm", q: 40 } : x);
        }
        if (!L2.length) return { erro: "nada" };
        const J = [];
        for (const x of L2) {
          const y = x.t === "sk" ? null : J.find((y2) => y2.t === x.t && y2.k === x.k);
          if (y) y.q += x.q;
          else J.push({ ...x });
        }
        if (!trCabe(c.d, [], J)) return { erro: "cheia" };
        trAplica(c.d, [], J);
        marca2(c, "");
        return { ok: 1, tv: c.d.tv, l: J, pas: o };
      }));
    },
    // anunciar a conta n: fica marcada (não troca, não vende duas vezes). tirar: volta ao normal
    anuncia(n2, av) {
      return trava([n2], () => tx([n2], (R2) => {
        const c = R2[n2];
        if (!c?.d || c.bl) return { erro: "nao" };
        if (av) {
          if (c.av && c.av !== av) return { erro: "venda" };
          if (c.mp || chv(c.esc)) return { erro: "mp" };
          if ((c.d.games | 0) < TRC.JOGOS) return { erro: "nova" };
          c.av = av;
        } else {
          delete c.av;
          delete c.avr;
        }
        return { ok: 1, d: c.d, tr: c.tr || {}, foto: ctFoto(c.d, c.tr) };
      }));
    },
    // ---------- vendas em reais: o item sai da carteira e fica guardado na própria conta (c.esc) até vender ou voltar ----------
    mpMarca(n2, v) {
      return trava([n2], () => tx([n2], (R2) => {
        const c = R2[n2];
        if (!c?.d || c.bl || c.av) return { erro: "nao" };
        if (v) c.mp = 1;
        else delete c.mp;
        return { ok: 1 };
      }));
    },
    guarda(n2, id, L2) {
      return trava([n2], () => tx([n2], (R2) => {
        const c = R2[n2];
        if (!c?.d || c.bl) return { erro: "nao" };
        if (c.av) return { erro: "venda" };
        if ((c.d.games | 0) < TRC.JOGOS) return { erro: "nova" };
        if (ob4(c.esc)[id]) return { erro: "feita" };
        if (!trTemL(c.d, L2)) return { erro: "dono" };
        trAplica(c.d, L2, []);
        (c.esc = ob4(c.esc))[id] = { L: L2 };
        marca2(c, "");
        return { ok: 1, tv: c.d.tv };
      }));
    },
    solta(n2, id, k) {
      return trava([n2], () => tx([n2], (R2) => {
        const c = R2[n2], ag = Date.now();
        if (!c?.d) return { erro: "feita" };
        if (k === "ct") {
          if (c.av !== id) return { erro: "feita" };
          if (c.avr?.ate > ag) return { erro: "uso" };
          delete c.av;
          delete c.avr;
          return { ok: 1 };
        }
        const e = ob4(c.esc)[id];
        if (!e) return { erro: "feita" };
        if (e.r?.ate > ag) return { erro: "uso" };
        const L2 = [];
        for (const x of e.L) L2.push(trTemL(c.d, [x]) ? { t: "esm", q: 40 } : x);
        const g = L2.filter((x) => x.t === "esm").length, V2 = [...L2.filter((x) => x.t !== "esm"), ...g ? [{ t: "esm", q: 40 * g }] : []];
        delete c.esc[id];
        trAplica(c.d, [], V2);
        marca2(c, "");
        return { ok: 1, L: V2, tv: c.d.tv };
      }));
    },
    reserva(n2, id, b, ref, ate, foto) {
      return trava([n2, b], () => tx([n2, b], (R2) => {
        const c = R2[n2], B = R2[b], ag = Date.now();
        if (!c?.d || c.bl) return { erro: "feita" };
        if (!B?.d || B.bl) return { erro: "nao" };
        if (B.av) return { erro: "venda" };
        if ((B.d.games | 0) < TRC.JOGOS) return { erro: "nova" };
        if (foto) {
          if (c.av !== id) return { erro: "feita" };
          if (c.avr?.ate > ag) return { erro: "uso" };
          if (!ctVale(foto, c.d, c.tr)) return { erro: "mudou" };
          c.avr = { ref, ate };
          return { ok: 1 };
        }
        const e = ob4(c.esc)[id];
        if (!e) return { erro: "feita" };
        if (e.r?.ate > ag) return { erro: "uso" };
        if (trJa(B.d, e.L)) return { erro: "ja" };
        e.r = { ref, ate };
        return { ok: 1 };
      }));
    },
    livra(n2, id, ref, k) {
      return trava([n2], () => tx([n2], (R2) => {
        const c = R2[n2];
        if (!c) return { erro: "nao" };
        if (k === "ct") {
          if (c.avr?.ref !== ref) return { erro: "nao" };
          delete c.avr;
        } else {
          const e = ob4(c.esc)[id];
          if (e?.r?.ref !== ref) return { erro: "nao" };
          delete e.r;
        }
        return { ok: 1 };
      }));
    },
    // pago: entrega uma vez só. Se já entregou esse mesmo pagamento, só confirma
    entregaVis(n2, b, id, ref) {
      return trava([n2, b], () => tx([n2, b], (R2) => {
        const c = R2[n2], B = R2[b], e = ob4(c?.esc)[id];
        if ((B?.tid || []).includes(ref)) return { ok: 1, ja: 1 };
        if (!e || !B?.d || B.bl || e.r && e.r.ref !== ref && e.r.ate > Date.now()) return { erro: "feita" };
        if (B.av) return { erro: "venda" };
        if (trJa(B.d, e.L)) return { erro: "ja" };
        trAplica(B.d, [], e.L);
        delete c.esc[id];
        marca2(B, ref);
        return { ok: 1, L: e.L, tv: B.d.tv };
      }));
    },
    async cifra(p) {
      if (typeof p !== "string" || !/^[0-9a-f]{64}$/.test(p)) return null;
      const s = (0, import_crypto3.randomBytes)(16).toString("hex");
      return { s, h: (await sc(p, s)).toString("hex") };
    },
    vendeReal(n2, b, id, ref, foto, sh2) {
      return trava([n2, b], () => tx([n2, b], (R2) => {
        const C = R2[n2], B = R2[b];
        if ((C?.tid || []).includes(ref)) return { ok: 1, ja: 1 };
        if (!C?.d || !B?.d || C.bl || B.bl || C.av !== id || C.avr && C.avr.ref !== ref && C.avr.ate > Date.now()) return { erro: "feita" };
        if (!ctVale(foto, C.d, C.tr)) return { erro: "mudou" };
        if (!sh2?.s || !sh2?.h) return { erro: "senha" };
        C.s = sh2.s;
        C.h = sh2.h;
        C.tk = [];
        delete C.av;
        delete C.avr;
        delete C.d.fr;
        delete C.d.pend;
        C.d.tv = (C.d.tv | 0) + 1;
        marca2(C, ref);
        return { ok: 1 };
      }));
    },
    // vender a conta n inteira: comprador b paga QR, que vai para a conta v de quem vendeu. A conta ganha senha nova e perde todos os acessos antigos
    async vende(v, n2, b, QR, id, foto, p) {
      if ((/* @__PURE__ */ new Set([v, n2, b])).size < 3) return { erro: "mesma" };
      if (typeof p !== "string" || !/^[0-9a-f]{64}$/.test(p)) return { erro: "senha" };
      const s = (0, import_crypto3.randomBytes)(16).toString("hex"), h = (await sc(p, s)).toString("hex");
      return trava([v, n2, b], () => tx([v, n2, b], (R2) => {
        const V2 = R2[v], C = R2[n2], B = R2[b];
        if (!V2?.d || !C?.d || !B?.d || V2.bl || C.bl || B.bl) return { erro: "nao" };
        if (C.av !== id) return { erro: "feita" };
        if (V2.av || B.av) return { erro: "venda" };
        if (b !== DN2 && (B.d.games | 0) < TRC.JOGOS) return { erro: "nova" };
        if (!ctVale(foto, C.d, C.tr)) return { erro: "mudou" };
        if (!trTemL(B.d, QR)) return { erro: "falta" };
        if (v !== DN2 && !trCabe(V2.d, [], QR)) return { erro: "cheia" };
        trAplica(B.d, QR, []);
        trAplica(V2.d, [], QR);
        marca2(B, id);
        marca2(V2, id);
        C.s = s;
        C.h = h;
        C.tk = [];
        delete C.av;
        delete C.d.fr;
        delete C.d.pend;
        C.d.tv = (C.d.tv | 0) + 1;
        marca2(C, id);
        const tok = novoTok(C);
        return { ok: 1, tv: [V2.d.tv, B.d.tv], tok, d: C.d, tr: C.tr || {} };
      }));
    },
    ver_: async (n2) => {
      const c = await get(n2);
      return c?.d || null;
    },
    nomes: () => nomes(),
    async dono_(m) {
      const nu3 = (v, x) => Math.max(0, Math.min(x, Math.floor(+v) || 0)), res = (nome, c) => {
        const d = c.d || {};
        return { sus: c.sus || 0, n: nome, nick: String(d.nick || "").slice(0, 14), games: d.games || 0, wins: d.wins || 0, best: d.best || 0, esm: d.v34 ? d.esm || 0 : 0, sem: d.v34 ? d.sem || 0 : 0, ped: d.v34 ? d.ped || 0 : 0, tt: c.tt || 0, hero: d.hero, t: d.t || 0, bl: c.bl ? 1 : 0, ap: (c.tk || []).length };
      };
      if (m.op === "lista") {
        const r = await busca(String(m.q || "").toLowerCase().slice(0, 14), nu3(m.p, 1e4));
        return { ok: 1, tot: r.t, l: r.l.map((x) => res(x.nome, x.c)) };
      }
      if (m.op === "todos") {
        let q = 0;
        const x = { ...m.x, mais: 1 };
        for (const n3 of await nomes()) await uma(n3, async () => {
          const c = await get(n3);
          if (!c) return;
          await snap(n3, "antes de dar para todos", true);
          c.d ||= {};
          poe(c.d, null, x);
          if (!dadosOk(c.d)) return;
          c.d.t = Math.max(Date.now(), (c.d.t || 0) + 1);
          await put(n3, c);
          q++;
        });
        return { ok: 1, q, x };
      }
      const n2 = typeof m.n === "string" ? m.n.toLowerCase() : "";
      if (!nomeOk(n2)) return { erro: "nome" };
      return uma(n2, async () => {
        const c = await get(n2);
        if (!c) return { erro: "nao" };
        let aj = null;
        if (m.op === "hist") return { ok: 1, h: (await hist(n2)).map((x) => ({ id: x.id, t: x.t, motivo: x.motivo, tt: x.c.tt || 0, games: x.c.d?.games || 0, lv: x.c.d?.lv || {} })) };
        if (m.op === "volta") {
          const o = await velha(n2, Math.floor(+m.id) || 0);
          if (!o?.d) return { erro: "nao" };
          await snap(n2, "antes de voltar", true);
          const tv = Math.max(c.d?.tv | 0, o.d.tv | 0) + 1, sv2 = (c.d?.sv | 0) + 1, t = Math.max(Date.now(), (+c.d?.t || 0) + 1);
          c.d = { ...o.d, tv, sv: sv2, t };
          c.tr = o.tr || {};
          c.tt = o.tt || 0;
          c.pas = o.pas;
          c.sq = o.sq;
          if (!await put(n2, c)) return { erro: "fora" };
          return { ok: 1 };
        }
        if (m.op === "ajusta") {
          await snap(n2, "antes do painel", true);
          c.d ||= {};
          c.tr ||= {};
          poe(c.d, c.tr, m.x);
          if (!dadosOk(c.d)) return { erro: "dados" };
          aj = m.x;
          c.tt = Object.values(c.tr).reduce((a, b) => a + b, 0);
          c.d.t = Math.max(Date.now(), (c.d.t || 0) + 1);
          c.d.sv = (c.d.sv | 0) + 1;
        } else if (m.op === "senha") {
          if (typeof m.p !== "string" || !/^[0-9a-f]{64}$/.test(m.p)) return { erro: "senha" };
          c.s = (0, import_crypto3.randomBytes)(16).toString("hex");
          c.h = (await sc(m.p, c.s)).toString("hex");
          c.tk = [];
        } else if (m.op === "sair") c.tk = [];
        else if (m.op === "bloq") c.bl = m.v ? 1 : 0;
        else if (m.op !== "ver") return { erro: "op" };
        if (m.op !== "ver") await put(n2, c);
        const d = c.d || {};
        return { ok: 1, tr: c.tr || {}, c: { ...res(n2, c), lv: d.lv || {}, tr: c.tr || {}, eng: d.eng || {}, sk: d.sk || {}, hx: d.hx || {}, ex: d.ex || {}, tmx: d.tmx || 0, bau: d.bau || {}, amigos: d.fr?.l?.length || 0, cod: d.fr?.id || "" }, aj, d: aj ? c.d : null };
      });
    },
    // o que a conta tem agora (para o servidor saber quais personagens e visuais ela pode usar)
    async pos(n2) {
      const c = await get(String(n2 || "").toLowerCase());
      const d = c?.d;
      return d ? { hx: d.hx, tmx: d.tmx, best: d.best, sk: d.sk, ex: d.ex, lv: d.lv } : null;
    },
    async fazer(m, vip) {
      if (m.op === "rank") return { ok: 1, l: await lista() };
      const n2 = typeof m.n === "string" ? m.n.toLowerCase() : "";
      if (!nomeOk(n2)) return { erro: "nome" };
      return uma(n2, async () => {
        if (m.op === "novo" || m.op === "entrar") {
          if (typeof m.p !== "string" || !/^[0-9a-f]{64}$/.test(m.p)) return { erro: "senha" };
          const c3 = await get(n2);
          if (m.op === "novo") {
            if (c3) return { erro: "existe" };
            if (!dadosOk(m.d)) return { erro: "dados" };
            confere(null, m.d);
            const s = (0, import_crypto3.randomBytes)(16).toString("hex"), x = { s, h: (await sc(m.p, s)).toString("hex"), d: m.d, zg1: 1, tk: [] }, t2 = novoTok(x);
            return await put(n2, x, true) ? { ok: 1, tok: t2, d: x.d } : { erro: "existe" };
          }
          if (!c3) {
            await sc(m.p, "00");
            return { erro: "nao" };
          }
          zera(c3);
          if (!(0, import_crypto3.timingSafeEqual)(await sc(m.p, c3.s), Buffer.from(c3.h, "hex"))) return { erro: "senha" };
          if (c3.bl) return { erro: "bloq" };
          if (c3.d?.sec || nn(c3.d?.sem) >= 999990) {
            confere(null, c3.d, c3.tt || 0);
            c3.d.t = Date.now();
          }
          const t = novoTok(c3);
          await put(n2, c3);
          return { ok: 1, tok: t, d: c3.d, tr: c3.tr || {} };
        }
        const c = await get(n2);
        if (c) zera(c);
        if (!c) return { erro: "nao" };
        if (!tokOk(c.tk, m.tok)) return { erro: "tok" };
        if (c.bl && m.op !== "sair") return { erro: "bloq" };
        if (m.op === "ver") {
          if (c.d?.sec || nn(c.d?.sem) >= 999990) {
            confere(null, c.d, c.tt || 0);
            c.d.t = Date.now();
            c.d.sv = (c.d.sv | 0) + 1;
            await put(n2, c);
          }
          return { ok: 1, d: c.d, tr: c.tr || {}, av: c.av ? 1 : void 0 };
        }
        if (m.op === "salvar") {
          if (!dadosOk(m.d)) return { erro: "dados" };
          if ((m.d.tv | 0) < (c.d?.tv | 0) || (m.d.sv | 0) !== (c.d?.sv | 0)) return { ok: 1, d: c.d, velho: 1 };
          const sus = confere(c.d, m.d, c.tt || 0);
          m.d.sv = (c.d?.sv | 0) + 1;
          if (sus.length) {
            c.sus = (c.sus || 0) + 1;
            m.d.t = Math.max(Date.now(), (+m.d.t || 0) + 1);
            console.log("TRAVA", n2, sus.join(", "));
          }
          c.d = m.d;
          if (!await put(n2, c)) {
            const w = await get(n2);
            return { ok: 1, d: w?.d, velho: 1 };
          }
          return sus.length ? { ok: 1, d: c.d, velho: 1, g: c.d } : { ok: 1, g: c.d };
        }
        if (m.op === "bot") {
          const l = Array.isArray(m.l) ? m.l.slice(0, 12) : [], ag = Date.now(), tr = c.tr ||= {};
          let cr = Math.min(12, (c.bq ?? 3) + (ag - (c.bt || 0)) / 4e4);
          c.bt = ag;
          let ult = null, usd = 0;
          for (const r of l) {
            if (cr < 1) break;
            const h = r?.h;
            if (!ORDER.includes(h) && h !== "eclipse") continue;
            cr--;
            const rr = { win: !!r.win, draw: !!r.draw, k: Math.max(0, Math.min(30, +r.k || 0)), p: r.p ? Math.max(1, Math.min(10, +r.p | 0)) : 0, n: 10, bot: 1 }, { d, sq, us } = vipPonto(tr[h] || 0, h, c.sq | 0, rr, vip);
            c.sq = sq;
            c.pas = psOk(c.pas);
            c.pas.xp = Math.min(PSN * PSX, c.pas.xp + psPt(rr) + misSoma(c.pas, rr, !!vip));
            usd += us;
            tr[h] = Math.max(0, (tr[h] || 0) + d);
            ult = { h, d };
          }
          c.bq = cr;
          c.tt = Object.values(tr).reduce((a, b) => a + b, 0);
          await put(n2, c);
          return { ok: 1, tr, ult, sq: c.sq | 0, us: usd };
        }
        if (m.op === "sair") {
          c.tk = c.tk.filter((t) => t !== sha2(m.tok));
          await put(n2, c);
          return { ok: 1 };
        }
        if (m.op === "loja") {
          c.d ||= {};
          const d = c.d, k = String(m.k || "");
          if (k === "presente") {
            const h = hoje();
            if (d.dia === h) return { erro: "ja" };
            d.bau = ob4(d.bau);
            d.bau.m = nn(d.bau.m, 999) + 1;
            d.dia = h;
            marca2(c);
            await put(n2, c);
            return { ok: 1, d };
          }
          if (k === "bau") {
            const t = String(m.bt || "");
            if (!Object.hasOwn(BC, t)) return { erro: "item" };
            const custo = BC[t], moeda = BM[t];
            if (nn(d[moeda]) < custo) return { erro: "caro" };
            d[moeda] = nn(d[moeda]) - custo;
            d.bau = ob4(d.bau);
            d.bau[t] = nn(d.bau[t], 999) + 1;
            marca2(c);
            await put(n2, c);
            return { ok: 1, d };
          }
          if (k === "of") {
            const h = hoje();
            if (d.ofd !== h) {
              d.ofd = h;
              d.ofc = [];
            }
            const id = String(m.id || "");
            if ((d.ofc || []).includes(id)) return { erro: "ja" };
            const x = ofertasConta(d).find((o) => o.id === id);
            if (!x) return { erro: "item" };
            if (nn(d[x.m]) < x.p) return { erro: "caro" };
            d[x.m] = nn(d[x.m]) - x.p;
            d.ofc = [...d.ofc || [], id];
            if (x.tp === "v") {
              d.sk = ob4(d.sk);
              (d.sk[x.h] = ob4(d.sk[x.h]))[x.i] = 1;
            } else if (x.tp === "p") d.ped = nn(d.ped) + x.n;
            else if (x.tp === "o") d.sem = nn(d.sem) + x.n;
            marca2(c);
            await put(n2, c);
            return { ok: 1, d };
          }
          return { erro: "op" };
        }
        return { erro: "op" };
      });
    }
  };
}

// src/afiliado.js
var import_crypto4 = require("crypto");
var AF_ESPERA = 7 * 864e5;
var naHora = (t) => {
  const d = new Date(t - 3 * 36e5), m = d.getUTCHours() * 60 + d.getUTCMinutes();
  return m >= 720 && m <= 810 || m >= 1080 && m <= 1200;
};
var mes = (t) => new Date(t - 3 * 36e5).toISOString().slice(0, 7);
var LETRAS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
var c2 = (v) => Math.round(v * 100) / 100;
function juntaAf(a, b) {
  if (!b) return a;
  if (!a) return b;
  const cfg = (a.cfgT || 0) > (b.cfgT || 0) ? a : b, por = (x, y, f) => {
    const m = new Map((y || []).map((o) => [o.id, o]));
    for (const o of x || []) m.set(o.id, m.has(o.id) ? f(o, m.get(o.id)) : o);
    return [...m.values()].sort((p, q) => p.t - q.t);
  };
  const r = { ...cfg, m: { ...b.m, ...a.m }, p: { ...b.p, ...a.p }, v: por(a.v, b.v, (o, n2) => ({ ...n2, ...o, est: o.est || n2.est, sq: o.sq || n2.sq })), s: por(a.s, b.s, (o, n2) => ({ ...n2, ...o, pago: o.pago || n2.pago })) };
  for (const k in r.m) delete r.p[k];
  return r;
}
function afiliados({ S: S2, persist: persist2, agora = () => Date.now() }) {
  const A = () => S2.af || (S2.af = { on: 0, desc: 15, com: 10, taxa: 50, meta: 0, bonus: 0, m: {}, p: {}, v: [], s: [] });
  const codigo = () => {
    let c;
    do
      c = Array.from({ length: 6 }, () => LETRAS[(0, import_crypto4.randomInt)(LETRAS.length)]).join("");
    while (dono(c));
    return c;
  };
  const dono = (cod) => {
    const k = String(cod || "").toUpperCase().trim();
    return k && Object.keys(A().m).find((n2) => A().m[n2].cod === k) || "";
  };
  const saldo = (ct) => {
    const l = A().v.filter((x) => x.af === ct && !x.est && !x.sq), t = agora();
    return { livre: c2(l.filter((x) => t - x.t >= AF_ESPERA).reduce((s, x) => s + x.g, 0)), preso: c2(l.filter((x) => t - x.t < AF_ESPERA).reduce((s, x) => s + x.g, 0)) };
  };
  function aplica(cod, comprador, p) {
    const a = A(), menos = () => Math.max(1, c2(p * (100 - a.desc) / 100)), socio = a.on && !!a.m[comprador];
    if (!String(cod || "").trim() || socio && dono(cod) === comprador) return { v: socio ? menos() : p };
    if (!A().on) return { erro: "Os c\xF3digos de afiliado est\xE3o desligados agora." };
    const af = dono(cod);
    if (!af) return { erro: "Esse c\xF3digo de afiliado n\xE3o existe." };
    if (af === comprador) return { erro: "Voc\xEA n\xE3o pode usar o seu pr\xF3prio c\xF3digo." };
    return { v: menos(), af };
  }
  function venda(id, af, comprador, v, item) {
    const a = A();
    if (!a.m[af] || a.v.some((x) => x.id === id)) return;
    const t = agora();
    a.v.push({ id, af, de: comprador, v, g: c2(v * a.com / 100), item, t });
    const bid = "bonus-" + af + "-" + mes(t);
    if (a.meta > 0 && a.bonus > 0 && !a.v.some((x) => x.id === bid) && a.v.filter((x) => x.af === af && !x.est && x.v > 0 && mes(x.t) === mes(t)).reduce((s, x) => s + x.v, 0) >= a.meta) a.v.push({ id: bid, af, de: "", v: 0, g: a.bonus, item: "Bonifica\xE7\xE3o da meta", t });
    persist2();
  }
  function entrar(ct, m) {
    const k = String(m.pix || "").trim().slice(0, 80);
    if (!A().on) return "O programa de afiliados est\xE1 desligado agora.";
    if (m.ok !== 1) return "\xC9 preciso ter 18 anos, ou um respons\xE1vel autorizar.";
    if (k.length < 5 || /[<>\n]/.test(k)) return "Escreva uma chave Pix v\xE1lida.";
    const a = A(), x = a.m[ct];
    if (x) x.pix = k;
    else if (a.taxa > 0) {
      a.p[ct] = k;
      persist2();
      return "PAGAR";
    } else a.m[ct] = { cod: codigo(), pix: k, t: agora() };
    persist2();
    return "";
  }
  function paga(ct, v) {
    const a = A();
    if (a.m[ct]) return false;
    a.m[ct] = { cod: codigo(), pix: a.p[ct] || "", t: agora(), taxa: v };
    delete a.p[ct];
    persist2();
    return true;
  }
  const taxaDe = (ct) => {
    const a = A();
    return a.on && a.taxa > 0 && a.p[ct] && !a.m[ct] ? a.taxa : 0;
  };
  function sacar(ct) {
    const x = A().m[ct];
    if (!x) return { erro: "Entre no programa primeiro." };
    const t = agora(), l = A().v.filter((y) => y.af === ct && !y.est && !y.sq), v = c2(l.reduce((s2, y) => s2 + y.g, 0));
    if (v < 1) return { erro: "O saque \xE9 a partir de R$ 1,00." };
    const s = { id: (0, import_crypto4.randomBytes)(6).toString("hex"), af: ct, t, ja: naHora(t) ? 1 : 0 };
    for (const y of l) y.sq = s.id;
    A().s.push(s);
    persist2();
    return { v, ja: s.ja };
  }
  const valor2 = (s) => c2(A().v.filter((y) => y.sq === s.id && !y.est).reduce((n2, y) => n2 + y.g, 0));
  function meu(ct) {
    const a = A(), x = a.m[ct];
    return { on: a.on, desc: a.desc, com: a.com, taxa: a.taxa, meta: a.meta, bonus: a.bonus, pend: a.p[ct] || "", eu: x ? { cod: x.cod, pix: x.pix, ...saldo(ct), vendas: a.v.filter((y) => y.af === ct).slice(-30).reverse().map((y) => ({ v: y.v, g: y.g, t: y.t, item: y.item, est: y.est ? 1 : 0 })), saques: a.s.filter((s) => s.af === ct).slice(-10).reverse().map((s) => ({ v: valor2(s), t: s.t, pago: s.pago || 0 })) } : null };
  }
  function painel() {
    const a = A();
    return { n: Object.keys(a.m).length, abertos: a.s.filter((s) => !s.pago && valor2(s) > 0).map((s) => ({ id: s.id, nome: s.af, pix: a.m[s.af]?.pix || "", v: valor2(s), cedo: c2(a.v.filter((y) => y.sq === s.id && !y.est && agora() - y.t < AF_ESPERA).reduce((n2, y) => n2 + y.g, 0)), t: s.t, ja: s.ja })), vendas: a.v.slice(-30).reverse().map((y) => ({ id: y.id, nome: y.af, de: y.de, item: y.item, v: y.v, g: y.g, t: y.t, est: y.est ? 1 : 0, pg: a.s.find((s) => s.id === y.sq)?.pago ? 1 : 0 })) };
  }
  function cfg(m) {
    const a = A(), d = Math.round(+m.desc), c = Math.round(+m.com);
    if (!(d >= 0 && d <= 50 && c >= 0 && c <= 50)) return "Desconto e comiss\xE3o v\xE3o de 0 a 50%.";
    const tx = m.taxa === void 0 ? a.taxa : Math.round(+m.taxa);
    if (!(tx >= 0 && tx <= 100)) return "A taxa vai de R$ 0 a R$ 100.";
    const me = m.meta === void 0 ? a.meta : Math.round(+m.meta), bo = m.bonus === void 0 ? a.bonus : Math.round(+m.bonus);
    if (!(me >= 0 && me <= 1e5 && bo >= 0 && bo <= 1e3)) return "Meta ou bonifica\xE7\xE3o fora do limite.";
    a.meta = me;
    a.bonus = bo;
    a.taxa = tx;
    a.desc = d;
    a.com = c;
    a.on = m.on ? 1 : 0;
    a.cfgT = agora();
    persist2();
    return "";
  }
  function pago(id) {
    const s = A().s.find((x) => x.id === id && !x.pago);
    if (!s) return false;
    s.pago = agora();
    persist2();
    return true;
  }
  function estorna(id) {
    const y = A().v.find((x) => x.id === id);
    if (!y || y.est || A().s.find((s) => s.id === y.sq)?.pago) return false;
    y.est = 1;
    persist2();
    return true;
  }
  return { aplica, venda, paga, taxaDe, entrar, sacar, meu, painel, cfg, pago, estorna, dono, ligado: () => A().on, dados: A };
}

// src/afiliados.html
var afiliados_default = `<!doctype html><html lang="pt-BR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Afiliados Flocorios</title>
<style>body{margin:0;background:#14100f;color:#fff1d2;font:17px/1.45 system-ui,sans-serif}main{max-width:520px;margin:0 auto;padding:20px}h1{color:#ffb23e;margin:8px 0}input[type=text],input[type=password],input:not([type]){width:100%;box-sizing:border-box;padding:12px;margin:6px 0;border-radius:10px;border:2px solid #6d5a44;background:#fff1d2;color:#14100f;font:inherit}button{width:100%;padding:13px;margin:8px 0;border:0;border-radius:10px;background:#ffb23e;color:#14100f;font:800 17px system-ui,sans-serif}button.n{background:#3a302a;color:#fff1d2}button:disabled{opacity:.45}label{display:block;margin:8px 0}.m{background:#5a3a16;padding:10px;border-radius:10px}a{color:#ffb23e}pre{white-space:pre-wrap;word-break:break-all;background:#2a221d;padding:10px;border-radius:10px;user-select:all}img{display:block;width:240px;margin:10px auto;background:#fff;padding:8px}</style></head><body><main>
<h1>Afiliados Flocorios</h1><p id="msg" class="m" role="status" hidden></p>
<form id="lg"><p>Entre com a sua conta do jogo.</p><input id="ln" placeholder="Nome da conta" autocomplete="username" required maxlength="14"><input id="ls" type="password" placeholder="Senha" autocomplete="current-password" required><button>Entrar</button></form>
<div id="in"></div><p><a href="/">Baixar o jogo</a></p></main>
<script>
(()=>{const $=i=>document.getElementById(i),esc=s=>String(s).replace(/[&<>"']/g,c=>'&#'+c.charCodeAt(0)+';'),rs=v=>'R$ '+(+v||0).toFixed(2).replace('.',','),dia=t=>new Date(t).toLocaleDateString('pt-BR'),say=t=>{$('msg').textContent=t||'';$('msg').hidden=!t};
const hx=b=>[...new Uint8Array(b)].map(x=>x.toString(16).padStart(2,'0')).join('');
let ws,abre,n='',tok='',X=null,pix=null,rq=0;const W=new Map;
const liga=()=>abre||(abre=new Promise((ok,no)=>{ws=new WebSocket(location.origin.replace(/^http/,'ws')+'/jogo');ws.onopen=()=>ws.send(JSON.stringify({t:'hi',sid:'afil'+hx(crypto.getRandomValues(new Uint8Array(20))),v:9999,p:{}}));
ws.onmessage=e=>{const m=JSON.parse(e.data);if(m.t==='id')ok();else if(m.t==='conta'&&W.has(m.r)){W.get(m.r)(m);W.delete(m.r)}else if(m.t==='af'){X=m;say(m.erro||m.aviso);tela()}else if(m.t==='pix'){if(!m.ok)return say(m.erro||'N\xE3o deu para gerar o Pix.');pix=m;say('');tela()}else if(m.t==='pixok'){pix=null;say('Pagamento confirmado!');manda({t:'af',a:'ver'})}};
ws.onclose=()=>{abre=null;no();for(const f of W.values())f({erro:'fora'});W.clear()}}));
const pede=async o=>{try{await liga()}catch{return{erro:'fora'}}return new Promise(r=>{const i=++rq;W.set(i,r);ws.send(JSON.stringify({t:'conta',r:i,...o}))})};
// se a conex\xE3o caiu, liga a conta de novo antes de pedir
const manda=async m=>{if(ws?.readyState!==1){abre=null;const r=await pede({op:'ver',n,tok});if(!r.ok)return say('Sem conex\xE3o. Tente de novo.')}ws.send(JSON.stringify(m))};
const ERR={senha:'Senha errada.',nao:'N\xE3o achei essa conta.',nome:'Nome de conta inv\xE1lido.',muitas:'Muitas tentativas. Espere um pouco.',bloq:'Essa conta est\xE1 bloqueada.',fora:'Sem conex\xE3o com o servidor.'};
const REGRA='Saque pedido das 12h \xE0s 13h30 ou das 18h \xE0s 20h sai na hora. Fora desses hor\xE1rios, s\xF3 no pr\xF3ximo dia.';
function tela(){$('lg').hidden=!!X;const d=$('in');if(!X){d.innerHTML='';return}const e=X.eu;let h=\`<p>Conta: <b>\${esc(n)}</b></p>\`;if(e)h+=\`<p style="color:#7be08a;font:800 30px system-ui;margin:4px 0">Saldo: \${rs(e.livre+e.preso)}</p>\`;
if(pix){h+=\`<h2>\${pix.url?'Cart\xE3o':'Pix'}: \${rs(pix.v)}</h2>\${pix.url?\`<p><a href="\${esc(pix.url)}">Abrir o pagamento</a></p>\`:\`\${pix.img?\`<img src="data:image/png;base64,\${pix.img}" alt="QR code do Pix">\`:''}<p>Pix copia e cola:</p><pre>\${esc(pix.cod)}</pre><button data-a="copia">Copiar c\xF3digo</button>\`}<p>Depois de pagar, espere aqui a confirma\xE7\xE3o.</p><button class="n" data-a="volta">Voltar</button>\`}
else if(!X.on)h+='<p>O programa de afiliados ainda n\xE3o est\xE1 aberto.</p>';
else{h+=\`<p><b>Para quem \xE9 afiliado os itens saem muito mais baratos: \${X.desc}% menos.</b>\${X.meta&&X.bonus?\` Vendeu \${rs(X.meta)} no m\xEAs, ganha bonifica\xE7\xE3o de \${rs(X.bonus)}.\`:''}</p><p>\${REGRA}</p><p>Quem compra com o seu c\xF3digo paga <b>\${X.desc}% menos</b>, e voc\xEA ganha <b>\${X.com}%</b> do que a pessoa pagar.\${X.taxa&&!e?\` Para entrar h\xE1 uma taxa \xFAnica de <b>\${rs(X.taxa)}</b>. O ganho vem s\xF3 de venda de item, nunca de trazer outro afiliado. D\xE1 para desistir em at\xE9 7 dias.\`:''}</p>\`;
if(e)h+=\`<h2>Seu c\xF3digo: \${e.cod}</h2><pre>\${location.origin}/a/\${e.cod}</pre><p>Liberado: <b>\${rs(e.livre)}</b><br>Ainda nos 7 dias: \${rs(e.preso)}</p><button data-a="sacar" \${e.livre+e.preso>=1?'':'disabled'}>Pedir saque de \${rs(e.livre+e.preso)}</button>\`;
h+=\`<input id="pix" placeholder="Sua chave Pix" maxlength="80" value="\${esc(e?.pix||X.pend||'')}"><label><input type="checkbox" id="ok" \${e?'checked':''}> Tenho 18 anos ou mais, ou um respons\xE1vel autorizou.</label><button data-a="entrar">\${e?'Trocar a chave':'Virar afiliado'}</button>\`;
if(!e&&X.taxa&&X.pend)h+=\`<button data-a="taxa">Pagar a taxa de \${rs(X.taxa)} com Pix</button>\`;
if(e?.saques.length)h+='<h3>Saques</h3>'+e.saques.map(s=>\`<p>\${dia(s.t)}: \${rs(s.v)}, \${s.pago?'pago':'aguardando o Pix'}</p>\`).join('');
if(e?.vendas.length)h+='<h3>Vendas</h3>'+e.vendas.map(v=>\`<p>\${dia(v.t)}: \${esc(v.item)} por \${rs(v.v)}, voc\xEA ganha \${rs(v.g)}\${v.est?' (reembolsada)':''}</p>\`).join('')}
d.innerHTML=h+'<button class="n" data-a="sair">Sair</button>'}
$('in').onclick=ev=>{const a=ev.target.dataset?.a;if(!a)return;if(a==='entrar')manda({t:'af',a:'entrar',pix:$('pix').value,ok:$('ok').checked?1:0});else if(a==='sacar')manda({t:'af',a:'sacar'});else if(a==='taxa'){if(!$('ok').checked)return say('Marque a autoriza\xE7\xE3o.');say('Gerando o Pix\u2026');manda({t:'vaq',a:'compra',aft:1,ok:1})}else if(a==='copia')navigator.clipboard?.writeText(pix.cod).then(()=>say('Copiado!'));else if(a==='volta'){pix=null;tela()}else if(a==='sair'){X=pix=null;tok='';sessionStorage.removeItem('flaf');say('');tela()}};
$('lg').onsubmit=async e=>{e.preventDefault();say('Entrando\u2026');n=$('ln').value.trim().toLowerCase();const k=await crypto.subtle.importKey('raw',new TextEncoder().encode($('ls').value),'PBKDF2',false,['deriveBits']),p=hx(await crypto.subtle.deriveBits({name:'PBKDF2',hash:'SHA-256',salt:new TextEncoder().encode('flocorios|'+n),iterations:120000},k,256));const r=await pede({op:'entrar',n,p});$('ls').value='';if(!r.ok)return say(ERR[r.erro]||'N\xE3o deu para entrar.');tok=r.tok;sessionStorage.setItem('flaf',JSON.stringify([n,tok]));say('');manda({t:'af',a:'ver'})};
(async()=>{let v;try{v=JSON.parse(sessionStorage.getItem('flaf'))}catch{}if(!v)return;[n,tok]=v;const r=await pede({op:'ver',n,tok});if(r.ok)manda({t:'af',a:'ver'})})();
})();
</script></body></html>
`;

// src/server.js
var gunzipP = (0, import_util.promisify)(import_zlib.gunzip);
var PORT = +process.env.PORT || 3e3;
var DIR = import_path.default.dirname(process.argv[1] || ".");
var DATA = process.env.DADOS || import_path.default.join(DIR, "dados.json");
var PUB0 = "BKPNBCwVIwDONc4rQIyQmoKtT4iMd47Ec04M2E/FkD6IXhCtgTl7TY/iOxotY4orFcimQeaTtM9eyqTE3sg8fc4=";
var LIM = +process.env.MAX_JOGADORES || 200;
var ctT = "ligando";
var CT = (async () => {
  for (let n2 = 0; ; n2++) try {
    if (n2 >= 3) {
      delete process.env.DATABASE_URL;
      delete process.env.BANCO;
      console.log("Banco recusou: usando arquivo por enquanto");
    }
    const c = await contas(process.env.CONTAS || import_path.default.join(DIR, "contas.json"));
    if (n2 >= 3) c.tipo = "arquivo (banco com erro)";
    ctT = c.tipo;
    console.log("Contas guardadas em", c.tipo);
    return c;
  } catch (e) {
    ctT = "erro no banco";
    console.error("Contas fora do ar:", e.message);
    await new Promise((f) => setTimeout(f, 5e3));
  }
})();
var tries = /* @__PURE__ */ new Map();
setInterval(() => tries.clear(), 6e4);
var S = { mapas: {}, cl: {}, mudo: {}, ab: { n: 0, meta: 1e3, pr: "adapta", fim: 0, id: 1 }, mail: [], man: 0, bal: {}, balT: 0, evt: null, est: null, adl: null, fcs: {}, cofre: null, papo: { g: [] } };
try {
  S = { ...S, ...JSON.parse(import_fs2.default.readFileSync(DATA, "utf8")) };
  S.bal = cleanBal(S.bal);
} catch {
}
S.papo ||= { g: [] };
setLan(S.lan);
setSke(S.ske);
var estN = () => ({ desde: Date.now(), n: 0, seg: 0, pico: 0, bar: 0, mod: {}, her: {}, ult: [], ten: [], ap: {} });
var E = S.est = { ...estN(), ...S.est || {} };
var soma = (a, b) => {
  const o = { ...estN(), ...a };
  o.desde = Math.min(a.desde || b.desde, b.desde);
  for (const k of ["n", "seg", "bar"]) o[k] = (a[k] || 0) + b[k];
  o.pico = Math.max(a.pico || 0, b.pico);
  for (const k of ["mod", "her"]) {
    o[k] = { ...a[k] || {} };
    for (const q in b[k]) o[k][q] = b[k][q].map((v, i) => v + (a[k]?.[q]?.[i] || 0));
  }
  o.ult = [...a.ult || [], ...b.ult].slice(-40);
  o.ten = [...a.ten || [], ...b.ten].slice(-30);
  o.ap = { ...a.ap || {}, ...b.ap };
  return o;
};
var disp = (c) => (0, import_crypto5.createHash)("sha256").update("flocorios|" + c).digest("hex").slice(0, 10);
var evP = () => ({ id: S.evt.id, n: S.evt.n, p: S.evt.p, t: S.evt.t });
var sv = null;
var salvaArq = () => {
  sv = null;
  import_fs2.default.writeFile(DATA + ".tmp", JSON.stringify(S), (e) => e ? console.error("N\xE3o deu para salvar:", e.message) : import_fs2.default.rename(DATA + ".tmp", DATA, () => {
  }));
};
var persist = () => {
  if (!sv) sv = setTimeout(salvaArq, 4e3);
  grava();
};
process.on("exit", () => {
  if (!sv) return;
  clearTimeout(sv);
  sv = null;
  try {
    import_fs2.default.writeFileSync(DATA + ".tmp", JSON.stringify(S));
    import_fs2.default.renameSync(DATA + ".tmp", DATA);
  } catch {
  }
});
var gv = null;
var gp = false;
var fcsM = true;
var semFcs = () => {
  const o = { ...S };
  delete o.fcs;
  return o;
};
var sobe = async (c) => {
  if (!c.geral) return;
  const at = await c.geral.ler();
  if (at) {
    if (at.trDel) for (const id in at.trDel) {
      (S.trDel || (S.trDel = {}))[id] = 1;
      for (const k of ["tro", "trc"]) if (S[k]?.some((o) => o.id === id)) S[k] = S[k].filter((o) => o.id !== id);
    }
    trJunta("tro", at.tro);
    trJunta("trc", at.trc);
    if (at.af) S.af = juntaAf(S.af, at.af);
  }
  const l = [c.geral.por(semFcs())];
  if (fcsM) {
    fcsM = false;
    l.push(Promise.resolve(c.geral.pk("fcs", S.fcs)).catch((e) => {
      fcsM = true;
      throw e;
    }));
  }
  return Promise.all(l);
};
var grava = () => {
  if (!gp || gv) return;
  gv = setTimeout(() => {
    gv = null;
    CT.then(sobe).catch((e) => {
      console.error("Banco:", e.message);
      setTimeout(grava, 5e3);
    });
  }, 1e4);
};
CT.then(async (c) => {
  if (!c.geral) return;
  let x;
  for (; ; ) try {
    x = await c.geral.ler();
    break;
  } catch (e) {
    console.error("Banco:", e.message);
    await new Promise((f) => setTimeout(f, 5e3));
  }
  let m = !x;
  if (x) {
    if (x.est) {
      E = S.est = soma(x.est, E);
      m = true;
    }
    if (x.adl && (!S.adl || x.adl.t > S.adl.t)) S.adl = x.adl;
    else if (S.adl) m = true;
    S.fcs = { ...S.fcs, ...x.fcs || {}, ...await c.geral.lk?.("fcs").catch(() => null) || {} };
    travaFcs();
    if (x.cofre) S.cofre = x.cofre;
    if ((x.balT || 0) > S.balT) {
      S.bal = cleanBal(x.bal);
      S.balT = x.balT;
      for (const y of users.values()) send(y, { t: "bal", b: S.bal, ts: S.balT });
    } else if (S.balT > (x.balT || 0)) m = true;
    if (x.evt && (!S.evt || x.evt.t > S.evt.t)) {
      S.evt = x.evt;
      for (const y of users.values()) send(y, { t: "evt", e: evP() });
    } else if (S.evt && S.evt.t > (x.evt?.t || 0)) m = true;
    const vazio = (v) => v == null || (Array.isArray(v) ? !v.length : typeof v === "object" ? !Object.keys(v).length : false);
    for (const k in x) {
      if (["est", "adl", "fcs", "cofre", "bal", "balT", "evt"].includes(k)) continue;
      if (k === "cl" || k === "vip" || k === "ant" || k === "chv" || k === "tmp" || k === "mapas" || k === "csk" || k === "mudo") {
        S[k] = { ...x[k] || {}, ...S[k] || {} };
        if (!vazio(S[k])) m = true;
        continue;
      }
      if (k === "vq") {
        S.vq = somaVq(S.vq, x.vq);
        continue;
      }
      if (k === "af") {
        S.af = juntaAf(S.af, x.af);
        continue;
      }
      if (k === "tro" || k === "trc") {
        trJunta(k, x[k]);
        continue;
      }
      if (k === "mail") {
        const ids = new Set((S.mail || []).map((q) => q.id));
        S.mail = [...(x.mail || []).filter((q) => !ids.has(q.id)), ...S.mail || []];
        continue;
      }
      if (vazio(S[k]) || k === "ab" && (S[k]?.n || 0) < (x[k]?.n || 0) && (S[k]?.id || 1) <= (x[k]?.id || 1)) S[k] = x[k];
      else m = true;
    }
    if (S.csk) try {
      setCsk(S.csk);
    } catch {
    }
    setLan(S.lan);
    setSke(S.ske);
    persist();
  }
  gp = true;
  anotaAlfa();
  cartasVq();
  for (const y of users.values()) if (y.ws) {
    y.abS = 0;
    papel(y);
    send(y, VQ.pub(ehDono(y)));
    send(y, vdPub(ehDono(y)));
  }
  if (m) grava();
  for (const g of ["SIGTERM", "SIGINT"]) process.once(g, () => {
    const fim = () => process.exit(0);
    if (!gv) return fim();
    clearTimeout(gv);
    gv = null;
    Promise.race([sobe(c), new Promise((f) => setTimeout(f, 4e3))]).then(fim, fim);
  });
});
var now = () => performance.now() / 1e3;
var users = /* @__PURE__ */ new Map();
var rooms = /* @__PURE__ */ new Map();
var V = { refit() {
}, event() {
} };
var ub = (s) => Buffer.from(s, "base64");
var impK = (p) => import_crypto5.webcrypto.subtle.importKey("raw", ub(p), { name: "ECDSA", namedCurve: "P-256" }, false, ["verify"]);
var SD = String(process.env.SENHA_DONO || "").trim();
var dn = null;
var key = (async () => {
  if (!SD) return impK(PUB0);
  if (SD.length < 12 || !/\d/.test(SD) || !/[a-z]/i.test(SD)) {
    console.log("SENHA_DONO fraca: use 12 letras e n\xFAmeros ou mais");
    return impK(PUB0);
  }
  const a = (await new Promise((f, x) => (0, import_crypto5.pbkdf2)(SD, "flocorios-dono|cofre", 1e6, 32, "sha256", (e, k2) => e ? x(e) : f(k2)))).toString("hex"), h = (k2, x) => (0, import_crypto5.createHmac)("sha256", k2).update(x).digest(), seg = h(a, "flocorios|segredo").toString("hex"), ec = (0, import_crypto5.createECDH)("prime256v1");
  let d;
  for (let i = 0; ; i++) try {
    d = h(seg, "chave-dono|" + a + "|" + i);
    ec.setPrivateKey(d);
    break;
  } catch {
  }
  const pk = ec.getPublicKey(), b = (x) => x.toString("base64url"), der = (0, import_crypto5.createPrivateKey)({ key: { kty: "EC", crv: "P-256", d: b(d), x: b(pk.subarray(1, 33)), y: b(pk.subarray(33)) }, format: "jwk" }).export({ type: "pkcs8", format: "der" }), k = h(seg, "chave|" + a).toString("hex"), iv = (0, import_crypto5.randomBytes)(12), c = (0, import_crypto5.createCipheriv)("aes-256-gcm", (0, import_crypto5.createHash)("sha256").update(a + "|" + k).digest(), iv);
  const ct = Buffer.concat([c.update(der), c.final(), c.getAuthTag()]);
  dn = { v: h(seg, "ver|" + a), seg, k, iv: iv.toString("base64"), c: ct.toString("base64"), pk: pk.toString("base64") };
  console.log("Conta do dono pronta");
  return impK(dn.pk);
})();
var check = async (txt, sig) => {
  try {
    return await import_crypto5.webcrypto.subtle.verify({ name: "ECDSA", hash: "SHA-256" }, await key, ub(sig), new TextEncoder().encode(txt));
  } catch {
    return false;
  }
};
var LATv = +process.env.LAT || 0;
var atr = (o, f) => {
  const t = Math.max(o._lt || 0, Date.now() + LATv / 2 + Math.random() * LATv * 0.3);
  o._lt = t;
  setTimeout(f, t - Date.now());
};
var send = (u, m) => {
  if (m && typeof m === "object" && m.t === "contaN" && u.ct && !u.posP) {
    u.posP = 1;
    setTimeout(() => {
      u.posP = 0;
      CT.then((c) => c.pos(u.ct)).then((p) => {
        if (p) u.pos = p;
      }).catch(() => {
      });
    }, 800);
  }
  const w = u.ws;
  if (w && w.readyState === 1 && w.bufferedAmount < 2e5) {
    const x = typeof m === "string" ? m : JSON.stringify(m);
    if (LATv) atr(w, () => w.readyState === 1 && w.send(x));
    else w.send(x);
  }
};
var semfim = (r, o) => {
  if (o.semfim) {
    const s = Math.max(0, Math.floor(now() - (r.c0 ?? now())));
    if (r.rap) o.rap = s;
    if (r.rk) o.rk = s;
  }
  return o;
};
var L = (r) => (vagas(r), semfim(r, { mode: r.mode, own: r.own, pl: r.mem.map((u) => {
  const h = rh(r, u);
  return [u.id, okName(u.rp.n), h, temS(u, h, okSkin(u.rp.k)), u.fc, u.vg ?? -1];
}), pv: r.pv ? 1 : 0, srv: 1, ...r.rap ? { rap: Math.max(0, Math.ceil(r.esp ? (r.c0 ?? 0) + (+process.env.ESPERA_MAX || 60) - now() : r.t0 - now())), ...r.esp ? { esp: 1 } : {} } : {}, nb: r.nb ? 1 : 0, ...(r.rap || r.rk) && !r.velho ? { semfim: 1, ask: r.ask || 0, soz: r.soz || 0, nq: r.mem.filter((u) => u.quer === r.name).length } : {}, ...r.rk ? { rk: Math.max(0, Math.ceil(r.esp ? (r.c0 ?? 0) + (+process.env.ESPERA_MAX || 60) - now() : r.t0 - now())), ...r.esp ? { esp: 1 } : {} } : {} }));
var FIXO = 4242;
var SEMFIM = 177;
var VMIN = 30;
var sh = (t) => (0, import_crypto5.createHash)("sha256").update(t).digest("hex").slice(0, 20);
var segOk = (x) => typeof x === "string" && /^[0-9a-f]{32}$/.test(x);
var travaFcs = () => {
  if (!S.adl?.l) return;
  let m = false;
  for (const g of S.adl.l) if (Array.isArray(g) && clean(g[0], 6) === g[0] && /^[0-9a-f]{20}$/.test(g[1]) && S.fcs[g[0]] !== g[1]) {
    S.fcs[g[0]] = g[1];
    m = true;
  }
  if (m) fcsM = true;
};
var cteq = (a, b) => typeof a === "string" && typeof b === "string" && a.length === b.length && (0, import_crypto5.timingSafeEqual)(Buffer.from(a), Buffer.from(b));
var prOk = (p) => typeof p === "string" && (p === "egito" || HEROES[p] && p !== "eclipse" || /^s:[a-z]+$/.test(p) && HEROES[p.slice(2)]);
var prX = (p) => p === "egito" ? { h: Object.fromEntries([...ORDER, "eclipse"].map((k) => [k, { sk: [6] }])), mais: 1 } : p.startsWith("s:") ? { h: { [p.slice(2)]: { sk: [6] } }, mais: 1 } : { h: { [p]: { on: 1 } }, mais: 1 };
var prT = (p) => p === "egito" ? "a cole\xE7\xE3o Egito inteira" : p.startsWith("s:") ? "o visual do Egito de " + HEROES[p.slice(2)].name : HEROES[p].name;
var abT = 0;
var abInfo = () => ({ t: "ab", n: S.ab?.n || 0, meta: S.ab?.meta || 1e3, pr: S.ab?.pr || "egito", fim: S.ab?.fim || 0, id: S.ab?.id || 1, q: (S.abq || []).slice(0, 20) });
var abManda = () => {
  const x = JSON.stringify(abInfo());
  for (const y of users.values()) if (y.ws) send(y, x);
};
function abAdd(k) {
  const a = S.ab || (S.ab = { n: 0, meta: 1e3, pr: "adapta", fim: 0, id: 1 });
  if (a.fim || !(k > 0)) return;
  a.n = Math.min(a.meta, a.n + k);
  if (a.n >= a.meta) {
    a.fim = 1;
    const pr = prOk(a.pr) ? a.pr : "egito", x = prX(pr);
    (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: "*", tx: "Evento Ca\xE7a aos Bots completo! Todo mundo ganhou " + prT(pr) + ".", x, t: Date.now(), pg: [], cta: 1 });
    const nx = (S.abq || []).shift();
    if (nx) setTimeout(() => {
      S.ab = { n: 0, meta: nx.meta, pr: nx.pr, fim: 0, id: (a.id || 1) + 1 };
      persist();
      abManda();
    }, 4e3);
    CT.then((c) => c.dono_({ op: "todos", x })).then((r) => {
      for (const y of users.values()) if (y.ct) {
        send(y, { t: "contaN", n: y.ct, aj: x });
        CT.then((c) => c.pos(y.ct)).then((p) => {
          if (p) y.pos = p;
        }).catch(() => {
        });
      }
    }).catch(() => {
    });
    for (const y of users.values()) if (y.ws) mailMan(y);
    console.log("Evento Anti-bot completo");
  }
  persist();
  const t = Date.now();
  if (a.fim || t - abT > 2e3) {
    abT = t;
    abManda();
  } else if (!abManda.p) {
    abManda.p = setTimeout(() => {
      abManda.p = 0;
      abT = Date.now();
      abManda();
    }, 2100);
  }
}
var meuCl = (u) => {
  for (const id in S.cl || {}) if (S.cl[id].m.some((m) => m.fc === u.fc)) return id;
  return null;
};
var clInfo = (id) => {
  const c = S.cl?.[id];
  return c && { id, n: c.n, d: c.d, m: c.m.map((m) => [m.fc, m.n, [...users.values()].some((y) => y.ws && y.fc === m.fc) ? 1 : 0]), t: c.t };
};
var clManda = (id) => {
  const c = S.cl?.[id];
  if (!c) return;
  const info = clInfo(id);
  for (const y of users.values()) if (y.ws) {
    const mm = c.m.find((z) => z.fc === y.fc);
    if (!mm) continue;
    send(y, { t: "cl", c: info, h: (S.papo["c" + id] || []).filter((it) => it[0] >= (mm.j || 0)).slice(-40) });
  }
};
function papo(u, m) {
  if (!u.fc) return;
  const ag = Date.now();
  if (S.mudo?.[u.fc] > ag) return send(u, { t: "aviso", tx: "Voc\xEA est\xE1 sem poder falar no chat por um tempo." });
  if (ag - (u.pt || 0) < 1500) return;
  u.pt = ag;
  const tx = limpaPapo(m.tx);
  if (!tx) return;
  const nome = okName(u.p?.n), c = m.c === "c" ? meuCl(u) : "g";
  if (!c) return;
  const k = c === "g" ? "g" : "c" + c, l = S.papo[k] || (S.papo[k] = []), it = [ag, nome, u.fc, tx, papel(u)];
  l.push(it);
  if (l.length > 60) l.shift();
  persist();
  const x = JSON.stringify({ t: "pp", c: c === "g" ? "g" : "c", it });
  for (const y of users.values()) if (y.ws && (c === "g" || S.cl[c]?.m.some((z) => z.fc === y.fc))) send(y, x);
}
function clube(u, m) {
  if (!u.fc) return;
  const my = meuCl(u), ok = (x) => send(u, { t: "clr", ...x });
  if (m.a === "cria") {
    if (my) return ok({ erro: "Saia do seu clube antes de criar outro." });
    const n2 = limpaPapo(m.n).replace(/\*/g, "").trim().slice(0, 20);
    if (n2.length < 3) return ok({ erro: "Escolha um nome com pelo menos 3 letras." });
    if (Object.values(S.cl || {}).some((c) => c.n.toLowerCase() === n2.toLowerCase())) return ok({ erro: "J\xE1 existe um clube com esse nome." });
    if (Object.keys(S.cl || {}).length > 3e3) return ok({ erro: "cheio" });
    let id;
    do
      id = code(6);
    while (S.cl?.[id]);
    (S.cl ||= {})[id] = { n: n2, d: u.fc, m: [{ fc: u.fc, n: okName(u.p?.n), j: Date.now() }], t: Date.now() };
    persist();
    ok({ ok: 1 });
    return clManda(id);
  }
  if (m.a === "entra") {
    const id = String(m.id || "").toUpperCase().slice(0, 8), c = S.cl?.[id];
    if (!c) return ok({ erro: "Clube n\xE3o encontrado. Confira o c\xF3digo." });
    if (my) return ok({ erro: "Saia do seu clube antes de entrar em outro." });
    if (c.m.length >= 30) return ok({ erro: "Esse clube est\xE1 cheio (30)." });
    c.m.push({ fc: u.fc, n: okName(u.p?.n), j: Date.now() });
    persist();
    ok({ ok: 1 });
    return clManda(id);
  }
  if (m.a === "sai") {
    if (!my) return ok({ ok: 1 });
    const c = S.cl[my];
    c.m = c.m.filter((x) => x.fc !== u.fc);
    if (!c.m.length) delete S.cl[my];
    else if (c.d === u.fc) c.d = c.m[0].fc;
    persist();
    ok({ ok: 1, sai: 1 });
    return clManda(my);
  }
  if (m.a === "tira") {
    if (!my || S.cl[my].d !== u.fc || m.fc === u.fc) return ok({ erro: "S\xF3 o dono do clube tira algu\xE9m." });
    const c = S.cl[my];
    c.m = c.m.filter((x) => x.fc !== m.fc);
    persist();
    for (const y of users.values()) if (y.fc === m.fc) send(y, { t: "cl", c: null });
    return clManda(my);
  }
  if (m.a === "lista") {
    const q = String(m.q || "").toLowerCase().slice(0, 20);
    return ok({ l: Object.entries(S.cl || {}).filter(([, c]) => !q || c.n.toLowerCase().includes(q)).sort((a, b) => b[1].m.length - a[1].m.length).slice(0, 30).map(([id, c]) => [id, c.n, c.m.length]) });
  }
  if (m.a === "ver") {
    if (my) {
      const mm = S.cl[my].m.find((z) => z.fc === u.fc);
      send(u, { t: "cl", c: clInfo(my), h: (S.papo["c" + my] || []).filter((it) => it[0] >= (mm?.j || 0)).slice(-40) });
    } else send(u, { t: "cl", c: null });
    send(u, { t: "ppg", h: S.papo.g.slice(-40) });
  }
}
var minha = (x, u) => x.to === "#dono" ? ehDono(u) : x.to === "*" ? u.ct ? !!x.cta && !(x.pg || []).includes("c:" + u.ct) : !(x.pg || []).includes(u.fc) : !!u.fc && x.to === u.fc || !!u.ct && x.to === u.ct;
var meuMail = (u) => (S.mail || []).filter((x) => minha(x, u)).map((x) => x.to === "*" && u.ct ? [x.id, x.tx + " O presente j\xE1 est\xE1 na sua conta.", {}, x.t] : [x.id, x.tx, x.x, x.t]);
var mailMan = (u) => {
  const l = meuMail(u), k = JSON.stringify(l);
  if (u.mk === k) return;
  u.mk = k;
  send(u, { t: "mail", l });
};
var usad = /* @__PURE__ */ new Set();
var ehDono = (u) => !!u.dono && u.dono === u.hd;
var achaAdm = (u) => S.adl?.l.find((g) => !!u.fc && g[0] === u.fc && cteq(g[1], u.h)) || (u.ct ? S.adl?.l.find((g) => typeof g[4] === "string" && g[4] === u.ct) : null);
var ehAdm = (u) => ehDono(u) || !!achaAdm(u);
var CARG = { 1: ["sala", "ab", "aviso", "chc", "mapa", "ske", "ant", "lan", "skin", "mudo", "reg"], 2: ["sala"] };
var cgo = (u) => {
  if (ehDono(u)) return 0;
  const g = achaAdm(u);
  return g ? +g[3] >= 1 && +g[3] <= 3 ? +g[3] : 1 : 9;
};
var papel = (u) => {
  const a = ehDono(u) ? 2 : ehAdm(u) ? 1 : 0, cg = cgo(u);
  if (u.pap !== a || u.pcg !== cg) {
    u.pap = a;
    u.pcg = cg;
    u.bar = 0;
    send(u, { t: "pap", a, cg });
  }
  mailMan(u);
  if (!u.abS) {
    u.abS = 1;
    send(u, abInfo());
    send(u, { t: "mapas", m: S.mapas || {} });
    send(u, { t: "csk", m: S.csk || {} });
    send(u, { t: "lan", m: S.lan || {} });
    send(u, { t: "ske", m: SKE });
    send(u, { t: "chc", c: S.chc || CHC0 });
    const vv = (() => {
      try {
        return +JSON.parse(String(VER)).v || 0;
      } catch {
        return 0;
      }
    })();
    if (vv) send(u, { t: "ver", v: vv });
  }
  const mn = S.man && !a ? 1 : 0;
  if (u.mn !== mn) {
    u.mn = mn;
    send(u, { t: "man", on: mn });
  }
};
var precoNovos = () => {
  const v = S.vd || (S.vd = VD0());
  if (v.nv30) return;
  v.nv30 = 1;
  v.ch = { ...v.ch };
  for (const h of ["lila", "goleador"]) v.ch[h] ??= 30;
  persist();
};
var comTemp = (u, h) => !!u.ct && (S.tmp?.[u.ct]?.[h] || 0) > Date.now();
var comprou = (u, h) => !!u.ct && !!S.comp?.[u.ct]?.includes(h) || comTemp(u, h);
var perVenda = () => (precoNovos(), Object.entries(S.vd?.ch || {}).filter(([h, p]) => p > 0 && (LAN[h] === "e" || LAN[h] === "v")).map(([h, p]) => ({ h, p })));
var vipK = (u) => {
  if (!u.ct) return u.fc || "";
  const k = "c:" + u.ct, V2 = S.vip;
  if (V2 && !V2[k] && V2[u.fc]) {
    V2[k] = V2[u.fc];
    delete V2[u.fc];
    persist();
  }
  return k;
};
var vipR = (u) => S.vip?.[vipK(u)];
var vipU = (u) => {
  const o = vipR(u);
  return o && (!(S.pas?.v > 0) || o.pg === vipS()) ? vipOk(o) : null;
};
var acsU = (u, h) => !!u.fc && LAN[h] !== "a" && (LAN[h] === "v" && !!vipU(u) || LAN[h] === "e" && !!S.ant?.[u.fc] || !!vipR(u)?.hs?.includes(h) || comprou(u, h));
var mandaAcs = (u) => {
  const o = vipU(u), m = { t: "acs", v: o ? 1 : 0, e: u.fc && S.ant?.[u.fc] ? 1 : 0, n: o?.e || 0, p: o?.p || "", k: o?.k || "", hs: [...o?.hs || [], ...u.ct && S.comp?.[u.ct] || [], ...Object.keys(u.ct && S.tmp?.[u.ct] || {}).filter((h) => comTemp(u, h))], c: u.ct || "", al: u.ct && S.alf?.includes(u.ct) ? S.pn?.[u.ct] ? 2 : 1 : 0 }, k = JSON.stringify(m) + u.fc;
  if (u.acK === k) return;
  u.acK = k;
  send(u, m);
};
var ABC = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
var novaChave = () => [...(0, import_crypto5.randomBytes)(12)].map((b) => ABC[b % 32]).join("");
var chaves = () => Object.entries(S.chv || {}).sort((a, b) => b[1].t - a[1].t).slice(0, 60).map(([k, c]) => ({ k, hs: c.hs, dias: c.dias, usos: c.usos, m: c.m, n: c.u.length }));
async function resgata(u, m) {
  const diz = (erro, x) => send(u, { t: "chave", erro, ...x }), ag = Date.now();
  if (ag - (u.chT || 0) < 3e3) return diz("Espere um instante e tente de novo.");
  u.chT = ag;
  if (!u.ct) return diz("Entre numa conta para resgatar: o pr\xEAmio fica guardado nela.");
  const k = String(m.k || "").toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 16), c = Object.hasOwn(S.chv || {}, k) ? S.chv[k] : null, ct = u.ct;
  if (!c) return diz("Chave n\xE3o encontrada. Confira as letras.");
  if (c.u.includes(ct)) return diz("Voc\xEA j\xE1 resgatou essa chave.");
  if (c.u.length >= c.usos) return diz("Essa chave j\xE1 foi usada.");
  c.u.push(ct);
  const h = {}, premio = [];
  if (!c.dias) for (const x of c.hs) h[x] = { on: 1 };
  if (Object.keys(h).length || Object.keys(c.m).length) {
    let r;
    try {
      r = await (await CT).dono_({ op: "ajusta", n: ct, x: { h, m: c.m, mais: 1 } });
    } catch (e) {
      console.error("Chave:", e.message);
    }
    if (!r?.ok) {
      c.u = c.u.filter((x) => x !== ct);
      return diz("N\xE3o deu para entregar agora. Tente de novo.");
    }
    for (const y of users.values()) if (y.ws && y.ct === ct) send(y, { t: "contaN", n: ct, aj: r.aj, tr: r.tr });
  }
  if (c.dias) {
    const t = (S.tmp ||= {})[ct] ||= {};
    for (const x of c.hs) {
      t[x] = Math.max(t[x] || 0, ag) + c.dias * 864e5;
      premio.push(HEROES[x].name);
    }
  } else {
    darAcesso(ct, h);
    for (const x of c.hs) premio.push(HEROES[x].name);
  }
  const N = { sem: "de ouro", esm: "gemas", ped: "almas" };
  for (const x in c.m) premio.push(c.m[x] + " " + N[x]);
  persist();
  for (const y of users.values()) if (y.ws && y.ct === ct) mandaAcs(y);
  send(u, { t: "chave", ok: 1, tx: premio.join(", ") + (c.dias && c.hs.length ? " (personagem por " + c.dias + (c.dias === 1 ? " dia)" : " dias)") : "") });
}
setInterval(() => {
  const ag = Date.now();
  for (const ct in S.tmp || {}) {
    let saiu = 0;
    for (const h in S.tmp[ct]) if (S.tmp[ct][h] <= ag) {
      delete S.tmp[ct][h];
      saiu = 1;
    }
    if (!Object.keys(S.tmp[ct]).length) delete S.tmp[ct];
    if (saiu) {
      persist();
      for (const y of users.values()) if (y.ws && y.ct === ct) mandaAcs(y);
    }
  }
}, 6e4).unref?.();
var darAcesso = (ct, h, tira) => {
  if (!ct || !h || typeof h !== "object") return;
  const l = new Set((S.comp ||= {})[ct] || []);
  for (const k in h) {
    if (!ORDER.includes(k)) continue;
    if (h[k]?.on) l.add(k);
    else if (h[k]?.on === 0 && tira) l.delete(k);
  }
  S.comp[ct] = [...l];
  persist();
  for (const y of users.values()) if (y.ws && y.ct === ct) mandaAcs(y);
};
var entrega = (u, x) => u.ct ? CT.then((c) => c.dono_({ op: "ajusta", n: u.ct, x })).then((r) => {
  if (!r.ok) throw 0;
  darAcesso(u.ct, x?.h);
  send(u, { t: "contaN", n: u.ct, aj: r.aj, tr: r.tr });
}) : Promise.resolve(send(u, { t: "mailx", x }));
var DN = "#dono";
var tct = (u) => u.ct || (ehDono(u) ? DN : null);
var trDia = (ct) => {
  if (ct === DN) return 0;
  const h = (/* @__PURE__ */ new Date()).toISOString().slice(0, 10);
  if (S.trd?.h !== h) S.trd = { h, n: {} };
  return S.trd.n[ct] | 0;
};
var trSoma = (...l) => {
  for (const ct of l) {
    if (ct === DN) continue;
    trDia(ct);
    S.trd.n[ct] = (S.trd.n[ct] | 0) + 1;
  }
};
var trNovo = () => (0, import_crypto5.randomBytes)(8).toString("hex");
var trVis = /* @__PURE__ */ new Set();
var trVisAdd = (id) => {
  trVis.add(id);
  if (trVis.size > 2e4) for (const x of trVis) {
    trVis.delete(x);
    if (trVis.size <= 15e3) break;
  }
};
function trJunta(k, l) {
  for (const o of S[k] || []) trVisAdd(o.id);
  const n2 = (Array.isArray(l) ? l : []).filter((o) => o?.id && !trVis.has(o.id) && !S.trDel?.[o.id]);
  for (const o of n2) {
    delete o.uso;
    trVisAdd(o.id);
  }
  if (n2.length) S[k] = [...n2, ...S[k] || []];
  return n2.length;
}
{
  let q = 0;
  const w = setInterval(() => {
    if (++q > 12) return clearInterval(w);
    CT.then(async (c) => {
      if (!c.geral) return;
      const x = await c.geral.ler();
      if (x && trJunta("tro", x.tro) + trJunta("trc", x.trc)) {
        persist();
        for (const y of users.values()) if (y.ws && y.trv) trMostra(y);
      }
    }).catch(() => {
    });
  }, 15e3);
  w.unref?.();
}
var trRm = (k, mant) => {
  const l = S[k] || [];
  S[k] = l.filter((o) => {
    if (mant(o)) return true;
    const d = S.trDel || (S.trDel = {});
    d[o.id] = 1;
    const ks = Object.keys(d);
    if (ks.length > 2e4) for (const x of ks) {
      delete d[x];
      if (Object.keys(d).length <= 15e3) break;
    }
    return false;
  });
};
var trNv = 0;
var trLimpaV = () => {
  const ag = Date.now();
  if (!trNv) {
    trNv = 1;
    for (const o of [...S.tro || [], ...S.trc || []]) delete o.uso;
  }
  trRm("tro", (o) => ag - o.t < TRC.HORAS * 36e5);
  for (const o of S.tro) {
    o.nk ??= o.n;
    o.da = trArr(o.da);
    o.qr = trArr(o.qr);
  }
  const v = (S.trc ||= []).filter((o) => !o.uso && ag - o.t >= 6048e5);
  for (const o of v) {
    trRm("trc", (x) => x !== o);
    CT.then((c) => c.anuncia(o.n, null)).catch(() => {
    });
  }
};
var trPub = (o) => ({ id: o.id, n: o.nk, da: o.da, qr: o.qr, t: o.t, p: o.p ? 1 : 0 });
var tcPub = (o) => ({ id: o.id, n: o.nk, f: o.f, qr: o.qr, t: o.t });
var trMostra = (u) => {
  if (!u.ws) return;
  trLimpaV();
  const ct = tct(u);
  send(u, { t: "tro", g: ct ? S.tro.filter((o) => !o.p).slice(-80).reverse().map((o) => o.ct === ct ? { ...trPub(o), eu: 1 } : trPub(o)) : [], m: S.tro.filter((o) => ct && o.ct === ct).map((o) => ({ ...trPub(o), pn: o.pn })), r: S.tro.filter((o) => o.p && o.p === u.fc && o.ct !== ct).map(trPub), c: ct ? S.trc.slice(-40).reverse().map((o) => o.ct === ct || o.n === ct ? { ...tcPub(o), eu: 1 } : tcPub(o)) : [], mc: S.trc.filter((o) => ct && (o.ct === ct || o.n === ct)).map((o) => ({ ...tcPub(o), cn: o.n })), ct: ct ? 1 : 0, f: ct ? Math.max(0, TRC.DIA - trDia(ct)) : 0 });
};
var trOutros = (u) => {
  for (const y of users.values()) if (y !== u && y.ws && y.trv) trMostra(y);
};
var trCorreio = (to, tx) => {
  (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to, tx: tx.slice(0, 400), x: {}, t: Date.now(), pg: [] });
  for (const y of users.values()) if (y.ws && tct(y) === to) mailMan(y);
};
var TRE = { mesma: "Precisam ser contas diferentes.", dono: "A pessoa n\xE3o tem mais isso. A oferta saiu da lista.", falta: "Voc\xEA n\xE3o tem tudo o que foi pedido.", ja: "Um de voc\xEAs j\xE1 tem um desses visuais.", nova: "Os dois precisam ter jogado " + TRC.JOGOS + " partidas.", mp: "Essa conta tem an\xFAncio em dinheiro ou Mercado Pago ligado. Desligue antes.", venda: "Uma das contas est\xE1 \xE0 venda. Retire o an\xFAncio antes.", feita: "Essa troca j\xE1 acabou.", cheia: "N\xE3o cabe tanto na carteira de um de voc\xEAs.", nao: "Essa conta n\xE3o pode trocar agora.", mudou: "A conta mudou depois do an\xFAncio. Ela saiu da lista.", senha: "A senha nova precisa de 4 letras ou mais." };
var trPronta = (a, b, A, B, tv, na, nb, k) => {
  trSoma(a, b);
  persist();
  console.log("TROCA", k, a, "x", b, trNomes(A), "por", trNomes(B));
  for (const [ct, tira, poe2, v, com] of [[a, A, B, tv[0], nb], [b, B, A, tv[1], na]]) {
    let on = 0;
    for (const y of users.values()) if (y.ws && tct(y) === ct) {
      on = 1;
      send(y, { t: "trk", n: ct, tira, poe: poe2, tv: v, com, k });
      if (ct !== DN) CT.then((c) => c.pos(ct)).then((p) => {
        if (p) y.pos = p;
      }).catch(() => {
      });
    }
    if (!on) trCorreio(ct, k.startsWith("conta ") && ct === a ? "Sua " + k + " foi vendida para " + com + ". Voc\xEA recebeu " + trNomes(poe2) + "." : "Troca feita com " + com + ": voc\xEA deu " + trNomes(tira) + " e recebeu " + trNomes(poe2) + ". J\xE1 est\xE1 na sua conta.");
  }
};
var trMsg = (u, m) => {
  const diz = (tx, ok) => {
    send(u, { t: "tror", tx, ok: ok ? 1 : 0 });
    trMostra(u);
  };
  if (m.a === "ver") {
    u.trv = m.on === 0 ? 0 : 1;
    return trMostra(u);
  }
  if ((u.trN = (u.trT > Date.now() - 1e4 ? u.trN || 0 : 0) + 1) === 1) u.trT = Date.now();
  if (u.trN > 14) return;
  const ct = tct(u), eu = okName(u.p?.n);
  if (!ct) return diz("Entre na sua conta para trocar.");
  trLimpaV();
  if (m.a === "tem") {
    const y = [...users.values()].find((y2) => y2.ws && y2.fc === clean(m.fc, 6) && y2.pos);
    return send(u, { t: "trot", fc: clean(m.fc, 6), sk: y ? y.pos.sk || {} : null });
  }
  if (m.a === "tira") {
    const o = S.tro.find((o2) => o2.id === m.id && (o2.ct === ct || o2.p && o2.p === u.fc));
    if (!o) return diz("Essa troca j\xE1 acabou.");
    if (o.uso) return diz("Algu\xE9m est\xE1 pegando essa troca agora.");
    trRm("tro", (x) => x !== o);
    persist();
    trOutros(u);
    return diz("Troca retirada.", 1);
  }
  if (m.a === "cria") {
    const L2 = (x) => trArr(x).slice(0, 9).map((c) => c && typeof c === "object" ? trLimpa(c) : c), da = L2(m.da), qr = L2(m.qr);
    if (!trLista(da) || !trLista(qr)) return diz("Essa troca n\xE3o pode ser feita.");
    if (trCruza(da, qr)) return diz("A mesma coisa est\xE1 dos dois lados.");
    const cheio2 = () => S.tro.filter((o) => o.ct === ct).length >= TRC.MAX ? "Voc\xEA j\xE1 tem " + TRC.MAX + " ofertas abertas. Retire uma antes." : S.tro.length >= 3e3 ? "Tem oferta demais no momento. Tente mais tarde." : "";
    if (cheio2()) return diz(cheio2());
    const p = m.p ? clean(m.p, 6) : "";
    if (m.p && (p.length !== 6 || p === u.fc || !S.fcs[p])) return diz("N\xE3o achei esse amigo.");
    CT.then((c) => c.ver_(ct)).then((d) => {
      if (tct(u) !== ct) return;
      if (!d) return diz("O servidor n\xE3o achou a sua conta.");
      if (ct !== DN && (d.games | 0) < TRC.JOGOS) return diz("Jogue " + TRC.JOGOS + " partidas para liberar as trocas.");
      if (S.trc.some((o) => o.n === ct)) return diz(TRE.venda);
      if (!trTemL(d, da)) return diz("Voc\xEA n\xE3o tem tudo isso para dar.");
      if (trJa(d, qr)) return diz("Voc\xEA j\xE1 tem um dos visuais que pediu.");
      if (cheio2()) return diz(cheio2());
      S.tro.push({ id: ((k) => (trVisAdd(k), k))(trNovo()), ct, nk: eu, da, qr, t: Date.now(), ...p ? { p, pn: okName(String(m.pn || "").slice(0, 14)) } : {} });
      persist();
      trOutros(u);
      diz(p ? "Oferta enviada para o seu amigo." : qr.every(trDin) && !da.every(trDin) ? "Est\xE1 \xE0 venda." : "Oferta publicada para todo mundo.", 1);
      if (p) {
        for (const y of users.values()) if (y.ws && y.fc === p) {
          send(y, { t: "tror", av: 1, tx: eu + " mandou uma oferta de troca para voc\xEA.", ok: 1 });
          trMostra(y);
        }
      }
    }).catch(() => diz("O servidor n\xE3o respondeu. Tente de novo."));
    return;
  }
  if (m.a === "aceita") {
    const o = S.tro.find((o2) => o2.id === m.id);
    if (!o || o.p && o.p !== u.fc) return diz(TRE.feita);
    if (o.ct === ct) return diz("Essa troca \xE9 sua.");
    if (o.uso) return diz("Outra pessoa est\xE1 pegando essa troca agora.");
    if (trDia(ct) >= TRC.DIA) return diz("Voc\xEA j\xE1 fez " + TRC.DIA + " trocas hoje. Volte amanh\xE3.");
    if (trDia(o.ct) >= TRC.DIA) return diz("Essa pessoa j\xE1 fez todas as trocas de hoje.");
    o.uso = 1;
    CT.then((c) => c.troca(o.ct, ct, o.da, o.qr, o.id)).then((r) => {
      if (!r.ok) {
        delete o.uso;
        if (["dono", "nao", "feita"].includes(r.erro)) {
          trRm("tro", (x) => x !== o);
          persist();
          trOutros(u);
        }
        return diz(TRE[r.erro] || "N\xE3o deu para trocar agora.");
      }
      trRm("tro", (x) => x !== o);
      trPronta(o.ct, ct, o.da, o.qr, r.tv, o.nk, eu, "oferta");
      trOutros(u);
      trMostra(u);
    }).catch((e) => {
      delete o.uso;
      console.error("Troca:", e.message);
      diz("O servidor n\xE3o respondeu. Olhe a sua conta antes de tentar de novo.");
    });
    return;
  }
  if (m.a === "vconta") {
    const n2 = typeof m.n === "string" ? m.n.toLowerCase().slice(0, 14) : "", qr = trArr(m.qr).slice(0, 3).map((c) => c && typeof c === "object" ? trLimpa(c) : c);
    if (!trLista(qr) || !qr.every(trDin)) return diz("Escolha o pre\xE7o em gemas, ouro ou almas.");
    const pa = n2 === ct ? String(m.para || "").toLowerCase().slice(0, 14) : ct;
    if (pa === n2 || !pa) return diz("Escolha outra conta sua para receber o pagamento.");
    if (S.adl?.l.some((g) => g[4] === n2)) return diz("Conta de administrador n\xE3o pode ser vendida.");
    const cheio2 = () => S.trc.filter((o) => o.ct === pa).length >= TRC.CONTAS;
    if (cheio2()) return diz("Voc\xEA j\xE1 tem " + TRC.CONTAS + " contas \xE0 venda.");
    const id = trNovo();
    trVisAdd(id);
    CT.then(async (c) => {
      if (await c.dono(n2, m.tok) !== n2) return diz("Entre nessa conta neste aparelho antes de vender.");
      if (n2 === ct && await c.dono(pa, m.ptok) !== pa) return diz("Entre na conta que vai receber, neste aparelho, antes de vender.");
      if (tct(u) !== ct || cheio2()) return;
      const r = await c.anuncia(n2, id);
      if (!r.ok) return diz(r.erro === "venda" ? "Essa conta j\xE1 est\xE1 \xE0 venda." : r.erro === "nova" ? "A conta precisa ter " + TRC.JOGOS + " partidas para ser vendida." : TRE[r.erro] || "N\xE3o deu para anunciar.");
      trRm("tro", (o) => o.ct !== n2 || o.uso);
      S.trc.push({ id, ct: pa, n: n2, nk: eu, f: ctFoto(r.d, r.tr), qr, t: Date.now() });
      persist();
      trOutros(u);
      diz("Conta anunciada. Ela n\xE3o troca nada enquanto estiver \xE0 venda.", 1);
    }).catch(() => diz("O servidor n\xE3o respondeu. Tente de novo."));
    return;
  }
  if (m.a === "tconta") {
    const o = S.trc.find((o2) => o2.id === m.id && (o2.ct === ct || o2.n === ct));
    if (!o) return diz(TRE.feita);
    if (o.uso) return diz("Algu\xE9m est\xE1 comprando agora.");
    o.uso = 1;
    CT.then((c) => c.anuncia(o.n, null)).then(() => {
      trRm("trc", (x) => x !== o);
      persist();
      trOutros(u);
      diz("An\xFAncio retirado. A conta voltou ao normal.", 1);
    }).catch(() => {
      delete o.uso;
      diz("O servidor n\xE3o respondeu. Tente de novo.");
    });
    return;
  }
  if (m.a === "nomec") {
    const o = S.trc.find((o2) => o2.id === m.id);
    return o ? send(u, { t: "vct", nome: o.n, id: o.id }) : diz(TRE.feita);
  }
  if (m.a === "cconta") {
    const o = S.trc.find((o2) => o2.id === m.id);
    if (!o) return diz(TRE.feita);
    if (o.ct === ct || o.n === ct) return diz("Essa conta j\xE1 \xE9 sua.");
    if (o.uso) return diz("Outra pessoa est\xE1 comprando essa conta agora.");
    if (trDia(ct) >= TRC.DIA) return diz("Voc\xEA j\xE1 fez " + TRC.DIA + " trocas hoje. Volte amanh\xE3.");
    o.uso = 1;
    CT.then((c) => c.vende(o.ct, o.n, ct, o.qr, o.id, o.f, m.p)).then((r) => {
      if (!r.ok) {
        delete o.uso;
        if (["mudou", "nao", "feita"].includes(r.erro)) {
          trRm("trc", (x) => x !== o);
          persist();
          CT.then((c) => c.anuncia(o.n, null)).catch(() => {
          });
          trOutros(u);
        }
        return diz(TRE[r.erro] || "N\xE3o deu para comprar agora.");
      }
      ctTrocaDono(o.n);
      trRm("trc", (x) => x !== o);
      trRm("tro", (x) => x.ct !== o.n);
      for (const y of users.values()) if (tct(y) === o.n && y.ws) {
        send(y, { t: "contaF", n: o.n, e: "vend" });
        vivFim(y, "saiu da conta");
        y.ct = null;
        y.pos = null;
        papel(y);
        mandaAcs(y);
      }
      send(u, { t: "vct", n: o.n, tok: r.tok, d: r.d, tr: r.tr, qr: o.qr });
      trPronta(o.ct, ct, [], o.qr, r.tv, o.nk, eu, "conta " + o.n);
      trOutros(u);
      trMostra(u);
    }).catch((e) => {
      delete o.uso;
      console.error("Conta vendida:", e.message);
      diz("O servidor n\xE3o respondeu. Olhe a sua conta antes de tentar de novo.");
    });
  }
};
var tpDe = (id) => {
  const o = (S.tro || []).find((o2) => o2.id === id && !o2.p) || (S.trc || []).find((o2) => o2.id === id);
  return o ? Promise.resolve({ ct: o.ct, n: o.n && o.f ? o.n : o.ct, nk: o.nk }) : rlLoja.lk("ra:" + id).then((a) => a ? { ct: a.ct, n: a.n, nk: a.nk, rl: 1 } : null);
};
var tpLimpa = async () => {
  for (const id in S.tcv || {}) if (!await tpDe(id)) {
    delete S.tcv[id];
    persist();
  }
};
{
  const t = setInterval(() => tpLimpa().catch(() => {
  }), 6e5);
  t.unref?.();
}
var tpMinhas = (ct) => {
  const l = [];
  for (const [id, T] of Object.entries(S.tcv || {})) for (const [b, c] of Object.entries(T.q)) if (b === ct || T.ct === ct) l.push({ id, b: T.ct === ct ? c.c : "", n: T.ct === ct ? c.n : T.nk, q: c.l.length, u: c.l.at(-1)?.[1] || "", t: c.l.at(-1)?.[2] || 0, nv: T.ct === ct ? c.nv : c.nb, meu: T.ct === ct ? 1 : 0 });
  return l.sort((a, b) => b.t - a.t).slice(0, 60);
};
var tpMsg = async (u, m) => {
  const ct = tct(u);
  if (!ct) return;
  const diz = (tx2) => send(u, { t: "tpc", erro: tx2 });
  if (m.a === "lista") return send(u, { t: "tpc", ls: tpMinhas(ct) });
  const id = String(m.id || "").slice(0, 40);
  if (!id || Object.hasOwn(Object.prototype, id)) return;
  const o = await tpDe(id).catch(() => null);
  if (!o) return diz("Esse an\xFAncio j\xE1 acabou.");
  const meu = o.ct === ct || o.n === ct, T = S.tcv?.[id], b = meu ? Object.keys(T?.q || {}).find((k) => T.q[k].c === m.b) : ct, c = b && T ? T.q[b] : null;
  if (meu && !c) return diz("Essa conversa j\xE1 acabou.");
  let c22 = c;
  const mostra = (y, seu, ev4) => send(y, { t: "tpc", id, b: seu ? c22.c : "", n: seu ? c22.n : o.nk, f: c22.f ? 1 : 0, ev: ev4 ? 1 : 0, l: c22.l.map((x) => [x[0] === (seu ? 1 : 0) ? 1 : 0, x[1], x[2]]) });
  if (m.a === "ver") {
    if (!c) return send(u, { t: "tpc", id, b: "", n: o.nk, f: 0, l: [] });
    if (meu) c.nv = 0;
    else c.nb = 0;
    return mostra(u, meu);
  }
  if (m.a === "fecha") {
    if (!c) return;
    c.f = 1;
    persist();
    mostra(u, meu);
    return;
  }
  if (m.a === "den") {
    if (!c) return;
    return denuncia(u, { al: meu ? c.n : o.nk, mo: "Conversa de troca", tx: c.l.slice(-6).map((x) => (x[0] === (meu ? 1 : 0) ? "Eu: " : "Outro: ") + x[1]).join(" | ") });
  }
  if (m.a !== "diz") return;
  const ag = Date.now();
  if (S.mudo?.[u.fc] > ag) return diz("Voc\xEA est\xE1 sem poder falar no chat por um tempo.");
  if (ag - (u.tpT || 0) < 1500) return diz("Espere um pouquinho para mandar outra.");
  u.tpT = ag;
  if (c?.f) return diz("Essa conversa foi encerrada.");
  const tx = limpaPapo(m.tx);
  if (!tx) return diz("Essa mensagem n\xE3o pode ser enviada.");
  if (!c22) {
    if (o.rl && !await RM.adulto(ct)) return;
    const Q = ((S.tcv ||= {})[id] ||= { ct: o.ct, nk: o.nk, q: {} }).q;
    if (Object.keys(Q).length >= 30) return diz("Esse an\xFAncio j\xE1 tem conversas demais agora.");
    if (Object.values(S.tcv).reduce((s, T2) => s + (T2.q[ct] ? 1 : 0), 0) >= 15) return diz("Voc\xEA j\xE1 tem conversas demais abertas.");
    c22 = Q[ct] ??= { c: trNovo().slice(0, 8), n: okName(u.p?.n), l: [], nv: 0, nb: 0, av: 0 };
  }
  c22.l.push([meu ? 1 : 0, tx, ag]);
  if (c22.l.length > 40) c22.l.shift();
  const pa = meu ? b : o.ct;
  if (meu) c22.nb++;
  else c22.nv++;
  persist();
  mostra(u, meu);
  let on = 0;
  for (const y of users.values()) if (y.ws && y !== u && tct(y) === pa) {
    on = 1;
    mostra(y, !meu, 1);
  }
  if (!on && ag - (c22.av || 0) > 36e5) {
    c22.av = ag;
    trCorreio(pa, (meu ? o.nk + " respondeu voc\xEA" : okName(u.p?.n) + " perguntou sobre o seu an\xFAncio") + ". Veja em Trocas, na aba Minhas.");
  }
};
var VIV = /* @__PURE__ */ new Set();
var vivMeu = (u) => u.viv && VIV.has(u.viv) ? u.viv : null;
var vivManda = (v) => {
  for (const [y, k, o] of [[v.a, "A", "B"], [v.b, "B", "A"]]) send(y, { t: "viv", s: { id: v.id, st: v.st, eu: v[k], ele: v[o], oe: v["ok" + k], ol: v["ok" + o], n: okName((k === "A" ? v.b : v.a).p?.n), me: k === "A" ? 1 : 0, l: (v.l || []).map((x) => [x[0] === k ? 1 : 0, x[1]]), v: v.v, ini: v.tm ? 1 : 0 } });
};
var vivFim = (u, pq) => {
  const v = vivMeu(u);
  if (!v || v.st === "indo") return;
  clearTimeout(v.tm);
  VIV.delete(v);
  for (const y of [v.a, v.b]) {
    y.viv = null;
    send(y, { t: "viv", s: null, tx: y === u ? "Troca ao vivo cancelada." : okName(u.p?.n) + " " + pq + ". A troca foi cancelada e ningu\xE9m perdeu nada." });
  }
};
var vivFaz = (v) => {
  v.tm = null;
  const { a, b, ca, cb, A, B } = v;
  if (!VIV.has(v) || !a.ws || !b.ws || tct(a) !== ca || tct(b) !== cb || !v.okA || !v.okB) return;
  v.st = "indo";
  vivManda(v);
  const fim = (tx) => {
    VIV.delete(v);
    for (const y of [a, b]) {
      if (y.viv === v) y.viv = null;
      send(y, { t: "viv", s: null, tx });
    }
  };
  CT.then((c) => c.troca(ca, cb, A, B, v.id)).then((r) => {
    if (!r.ok) {
      v.st = "on";
      v.okA = v.okB = 0;
      v.v++;
      const tx = { dono: okName(a.p?.n) + " n\xE3o tem tudo o que colocou.", falta: okName(b.p?.n) + " n\xE3o tem tudo o que colocou." }[r.erro] || TRE[r.erro] || "N\xE3o deu para trocar.";
      for (const y of [a, b]) send(y, { t: "tror", av: 1, tx });
      if (!a.ws || !b.ws || tct(a) !== ca || tct(b) !== cb) return fim("A troca foi cancelada.");
      return vivManda(v);
    }
    fim("");
    trPronta(ca, cb, A, B, r.tv, okName(a.p?.n), okName(b.p?.n), "ao vivo");
  }).catch((e) => {
    console.error("Ao vivo:", e.message);
    fim("O servidor n\xE3o respondeu. Olhe a sua conta antes de tentar de novo.");
  });
};
var vivMsg = (u, m) => {
  const no = (tx, c) => send(u, { t: "viv", no: c || "x", tx, fc: m.fc });
  if (m.a === "sai") return vivFim(u, "saiu da troca");
  if ((u.viN = (u.viT > Date.now() - 1e4 ? u.viN || 0 : 0) + 1) === 1) u.viT = Date.now();
  if (u.viN > 40) return;
  if (!tct(u)) return no("Entre na sua conta para trocar.");
  if (m.a === "chama") {
    if (vivMeu(u)) return no("Voc\xEA j\xE1 est\xE1 em uma troca.");
    const fc = clean(m.fc, 6), y = [...users.values()].find((y2) => y2.ws && tct(y2) && y2.fc === fc);
    if (!u.fr.has(fc) || !y || !y.fr.has(u.fc)) return no("Essa pessoa n\xE3o est\xE1 no jogo agora. Mande uma oferta: ela v\xEA quando entrar.", "fora");
    if (tct(y) === tct(u)) return no(TRE.mesma);
    if (vivMeu(y) || y.room) return no(okName(y.p?.n) + (y.room ? " est\xE1 em partida" : " j\xE1 est\xE1 em outra troca") + ". Mande uma oferta: fica guardada para ela.", "ocup");
    if (trDia(tct(u)) >= TRC.DIA || trDia(tct(y)) >= TRC.DIA) return no("Um de voc\xEAs j\xE1 fez todas as trocas de hoje.");
    const v2 = { id: trNovo(), st: "chama", a: u, b: y, ca: tct(u), cb: tct(y), A: [], B: [], okA: 0, okB: 0, v: 0 };
    VIV.add(v2);
    u.viv = y.viv = v2;
    v2.tm = setTimeout(() => {
      if (v2.st === "chama") vivFim(y, "n\xE3o respondeu");
    }, 3e4);
    return vivManda(v2);
  }
  const v = vivMeu(u);
  if (!v) return send(u, { t: "viv", s: null, tx: "" });
  if (v.st === "indo") return;
  const k = v.a === u ? "A" : "B";
  if (v.st === "chama") {
    if (m.a === "aceita" && k === "B") {
      clearTimeout(v.tm);
      v.tm = null;
      v.st = "on";
      vivManda(v);
    }
    return;
  }
  if (m.a === "diz") {
    const ag = Date.now();
    if (S.mudo?.[u.fc] > ag) return no("Voc\xEA est\xE1 sem poder falar no chat por um tempo.");
    if (ag - (u.tpT || 0) < 1e3) return;
    u.tpT = ag;
    const tx = limpaPapo(m.tx);
    if (!tx) return no("Essa mensagem n\xE3o pode ser enviada.");
    (v.l ||= []).push([k, tx]);
    if (v.l.length > 30) v.l.shift();
    return vivManda(v);
  }
  if (m.a === "poe") {
    const L2 = trArr(m.l).slice(0, 9).map((c) => c && typeof c === "object" ? trLimpa(c) : c);
    if (!trLista(L2, 1)) return;
    clearTimeout(v.tm);
    v.tm = null;
    v[k] = L2;
    v.okA = v.okB = 0;
    v.v++;
    return vivManda(v);
  }
  if (m.a === "pronto") {
    if (m.v !== v.v) return vivManda(v);
    if (!v.A.length && !v.B.length) return;
    if (trCruza(v.A, v.B)) return no("A mesma coisa est\xE1 dos dois lados.");
    v["ok" + k] = m.on ? 1 : 0;
    clearTimeout(v.tm);
    v.tm = v.okA && v.okB ? setTimeout(() => vivFaz(v), TRC.VIVO * 1e3) : null;
    vivManda(v);
  }
};
var PNF = Date.parse("2027-01-02T00:00:00-03:00");
var pnMsg = (u) => {
  if (!u.ct || u.pnB || Date.now() >= PNF || !S.alf?.includes(u.ct) || S.pn?.[u.ct]) return mandaAcs(u);
  const n2 = u.ct;
  u.pnB = 1;
  (S.pn ||= {})[n2] = 1;
  persist();
  entrega(u, { h: { noel: { on: 1 } }, mais: 1 }).catch(() => {
    delete S.pn[n2];
    persist();
    send(u, { t: "vipr", tx: "N\xE3o deu para entregar agora. Tente de novo." });
  }).finally(() => {
    u.pnB = 0;
    u.acK = "";
    mandaAcs(u);
  });
};
var anotaAlfa = () => {
  if (S.alf?.length || Date.now() >= PNF) return;
  CT.then((c) => c.nomes()).then((l) => {
    if (S.alf?.length || !l.length) return;
    S.alf = l;
    persist();
    for (const y of users.values()) if (y.ws) mandaAcs(y);
  }).catch(() => {
  });
};
var pasTab = () => psTab(S.pas?.l) || psPad();
var pasMostra = (u) => {
  if (!u.ws) return;
  const e = (pas, erro) => send(u, { t: "pas", pas, pro: vipU(u) ? 1 : 0, v: S.pas?.v || 0, pix: VQ.ativo() ? 1 : 0, l: pasTab(), ...erro ? { erro } : {} });
  if (!u.ct) return e(null);
  CT.then((c) => c.passe(u.ct)).then((p) => e(p)).catch(() => e(null, 1));
};
var pasMsg = (u, m) => {
  if (m.a === "visual") {
    if (!u.ct || u.pasB) return;
    u.pasB = {};
    const ct2 = u.ct;
    return CT.then((c) => c.usaToken(ct2, String(m.h), m.i | 0)).then((r) => {
      if (!r.ok) return send(u, { t: "pasr", erro: r.erro });
      for (const y of users.values()) if (y.ws && y.ct === ct2) send(y, { t: "pasr", n: ct2, l: r.l, tv: r.tv });
    }).catch(() => send(u, { t: "pasr", erro: "fora" })).finally(() => {
      u.pasB = 0;
      pasMostra(u);
    });
  }
  if (m.a !== "pega") return pasMostra(u);
  if (!u.ct || u.pasB) return;
  const l = (Array.isArray(m.l) ? m.l : []).slice(0, PSN * 2).map((x) => [x?.[0], x?.[1] ? 1 : 0]);
  const pbT = u.pasB = {};
  const to = setTimeout(() => {
    if (u.pasB !== pbT) return;
    u.pasB = 0;
    send(u, { t: "pasr", erro: "fora" });
    pasMostra(u);
  }, 12e3);
  const ct = u.ct;
  CT.then((c) => c.pegaPasse(ct, l, pasTab(), !!vipU(u))).then((r) => {
    if (u.pasB !== pbT) return;
    if (!r.ok) return send(u, { t: "pasr", erro: r.erro });
    for (const y of users.values()) if (y.ws && y.ct === ct) send(y, { t: "pasr", n: ct, l: r.l, tv: r.tv });
    CT.then((c) => c.pos(ct)).then((p) => {
      if (p && u.ct === ct) u.pos = p;
    }).catch(() => {
    });
  }).catch(() => {
    if (u.pasB === pbT) send(u, { t: "pasr", erro: "fora" });
  }).finally(() => {
    if (u.pasB === pbT) {
      clearTimeout(to);
      u.pasB = 0;
      pasMostra(u);
    }
  });
};
var hbAdd = (G) => {
  for (const f of G.fs) if (!f.ctl && !f.boss && !f.dummy) {
    const h = f.h.form || f.key, q = (S.hb ||= {})[h] ??= [0, 0, 0, 0];
    q[0]++;
    q[1] += (G.M.sob ? f.place === 1 : G.over?.w === f.team) ? 1 : 0;
    q[2] += f.st.k;
    q[3] += f.st.d;
  }
};
var vipMsg = (u, m) => {
  if (!u.fc || u.vipB) return;
  const diz = (tx) => send(u, { t: "vipr", tx });
  if (!m.a) {
    const k = vipK(u);
    if (S.pas?.v > 0 && !vipU(u)) return diz("O Pro Pass \xE9 comprado na tela do Passe.");
    if (!S.vip?.[k] && Object.keys(S.vip || {}).length < 3e4) {
      (S.vip ||= {})[k] = vipOk({ t: Date.now(), hs: [] });
      persist();
    }
    return mandaAcs(u);
  }
  const o = vipU(u), h = String(m.h);
  if (!o || !ORDER.includes(h) || LAN[h] === "a") return diz("N\xE3o deu para usar o token.");
  if (m.a === "p" && LAN[h] === "e") return diz("Personagem em acesso antecipado n\xE3o sai por token. D\xE1 para comprar na Loja.");
  const tenho = u.pos ? u.pos.hx?.[h] === 1 : false;
  let x;
  if (m.a === "p") {
    if (o.p) return diz("Voc\xEA j\xE1 usou o token de personagem nesta temporada.");
    if (tenho || o.hs?.includes(h) || comprou(u, h)) return diz("Voc\xEA j\xE1 tem esse personagem.");
    o.p = h;
    (o.hs ||= []).push(h);
    x = { h: { [h]: { on: 1 } }, mais: 1 };
  } else if (m.a === "s") {
    const i = m.i | 0;
    if (o.k) return diz("Voc\xEA j\xE1 usou o token de visual nesta temporada.");
    if (i < 1 || i > 9 || !skL(h).includes(i) || skE(h, i) === "x") return diz("Esse visual n\xE3o est\xE1 no jogo agora.");
    if (u.pos?.sk?.[h]?.[i]) return diz("Voc\xEA j\xE1 tem esse visual.");
    o.k = h + ":" + i;
    x = { h: { [h]: { sk: [i] } }, mais: 1 };
  } else return;
  u.vipB = 1;
  persist();
  entrega(u, x).catch(() => {
    if (m.a === "p") {
      o.p = "";
      o.hs = o.hs.filter((k) => k !== h);
    } else o.k = "";
    persist();
    diz("O servidor n\xE3o conseguiu entregar. O token voltou, tente de novo.");
  }).finally(() => {
    u.vipB = 0;
    mandaAcs(u);
  });
};
var semH = (r, u, h) => {
  const t = Date.now();
  if ((u.semT?.[h] || 0) > t - 15e3) return;
  (u.semT ||= {})[h] = t;
  if (u.ct) CT.then((c) => c.pos(u.ct)).then((p) => {
    if (!p) return;
    u.pos = p;
    if (tem2(u, h)) {
      if (u.room && u.room.st === "lobby") lob(u.room);
    } else send(u, { t: "semh", h, c: 1 });
  }).catch(() => {
  });
  else send(u, { t: "semh", h, c: 0 });
};
var nivel = (u, h) => Math.max(1, Math.min(20, (u.pos ? u.pos.lv?.[h] : h === okHero(u.rp.h) ? u.rp.lv : 1) | 0 || 1));
var rh = (r, u) => {
  const h = okHero(u.rp.h);
  if (ehAdm(u)) return h;
  if (h !== "eclipse" && soAdm(h)) {
    if (acsU(u, h)) return h;
    semH(r, u, h);
    return "saci";
  }
  if (h !== "eclipse") {
    if (tem2(u, h)) return h;
    semH(r, u, h);
    return "saci";
  }
  if (!u.bar) {
    u.bar = 1;
    E.bar++;
    E.ten.push([Date.now(), okName(u.rp.n)]);
    E.ten = E.ten.slice(-30);
    persist();
    console.log("ECLIPSE BARRADA", okName(u.rp.n));
    send(u, { t: "sp" });
  }
  return "saci";
};
var tem2 = (u, h) => {
  const p = u.pos;
  if (h === "saci") return true;
  if (!p) return true;
  const x = p.hx?.[h];
  return x === 1 || x !== -1 && (TROF[h] ? (p.tmx || 0) >= TROF[h] : (p.best || 0) >= UNLOCK[h]);
};
var temS = (u, h, k) => {
  if (k >= 10) return k;
  if (k && skE(h, k) === "x" && !ehAdm(u)) return 0;
  if (!k || ehAdm(u) || !u.pos || u.pos.sk?.[h]?.[k]) return k;
  if (u.ct && (u.skT || 0) < Date.now() - 15e3) {
    u.skT = Date.now();
    CT.then((c) => c.pos(u.ct)).then((p) => {
      if (p) {
        u.pos = p;
        if (p.sk?.[h]?.[k] && u.room?.st === "lobby") lob(u.room);
      }
    }).catch(() => {
    });
  }
  return 0;
};
var temX = (u, h, x) => ehAdm(u) || !u.pos ? x : x & (u.pos.ex?.[h] | 0);
async function setAdm(u, g) {
  if (!Array.isArray(g) || !u.hd || (u.ga = (u.ga || 0) + 1) > 20) return;
  const [t, x] = g, d = Date.now();
  if (!Number.isFinite(t) || d - t > 5184e6 || t > d + 864e5 || typeof x !== "string") return;
  const hd = u.hd;
  if (await check("flocorios-ap|" + hd + "|" + t, x)) {
    u.dono = hd;
    papel(u);
  }
}
async function setAdl(u, a) {
  if (!a || typeof a !== "object" || (u.ga = (u.ga || 0) + 1) > 20) return;
  const { t, l, s: x } = a;
  if (!Number.isFinite(t) || t > Date.now() + 864e5 || S.adl && t <= S.adl.t || typeof x !== "string" || !Array.isArray(l) || l.length > 40 || !l.every((g) => Array.isArray(g) && clean(g[0], 6) === g[0] && /^[0-9a-f]{20}$/.test(g[1]))) return;
  if (!await check("flocorios-adl|" + t + "|" + JSON.stringify(l), x) || S.adl && t <= S.adl.t) return;
  S.adl = { t, l, s: x };
  travaFcs();
  persist();
  for (const y of users.values()) papel(y);
  console.log("Lista de admins:", l.length);
}
var SEG = process.env.SEGREDO_DONO || "";
var hm = (x) => (0, import_crypto5.createHmac)("sha256", SEG).update(x).digest("hex");
var cofre = () => {
  const p = String(S.cofre || process.env.COFRE_DONO || "").split(".");
  return SEG.length >= 32 && p.length === 3 ? p : null;
};
var cfN = 0;
setInterval(() => cfN = 0, 36e5);
function abre(u, m, ip) {
  const r = +m.r || 0, no = (e) => send(u, { t: "conta", r, erro: e }), k = "C" + ip, c = (cfT.get(k) || 0) + 1, p = dn ? [dn.v.toString("hex"), dn.iv, dn.c] : SD ? null : cofre();
  if (!p) return no("cofre");
  if (typeof m.a !== "string" || !/^[0-9a-f]{64}$/.test(m.a)) return no("senha");
  if (c > 6 || cfN >= 40) return no("muitas");
  cfT.set(k, c);
  cfN++;
  const v = Buffer.from(dn ? (0, import_crypto5.createHmac)("sha256", dn.seg).update("ver|" + m.a).digest("hex") : hm("ver|" + m.a)), w = Buffer.from(p[0]);
  if (v.length !== w.length || !(0, import_crypto5.timingSafeEqual)(v, w)) {
    console.log("SENHA DE DONO ERRADA", c);
    return no("senha");
  }
  cfT.delete(k);
  cfN--;
  console.log("DONO ENTROU");
  send(u, { t: "conta", r, ok: 1, k: dn ? dn.k : hm("chave|" + m.a), iv: p[1], c: p[2], pk: dn?.pk });
}
var cfT = /* @__PURE__ */ new Map();
setInterval(() => cfT.clear(), 6e5);
function anota(r) {
  const G = r.G, g = G.fs.filter((f) => f.ctl);
  if (!g.length) return;
  const w = G.over.w, ps = g.map((f) => [f.name, f.h.form || f.key, G.M.sob ? f.place === 1 ? 1 : 0 : w === f.team ? 1 : 0, f.st.k, f.st.d]);
  E.n++;
  E.seg += Math.round(G.time);
  const m = E.mod[r.mode] ??= [0, 0];
  m[0]++;
  m[1] += g.length;
  for (const p of ps) {
    const h = E.her[p[1]] ??= [0, 0, 0, 0];
    h[0]++;
    h[1] += p[2];
    h[2] += p[3];
    h[3] += p[4];
  }
  hbAdd(G);
  E.ult.push([Date.now(), r.mode, Math.round(G.time), ps]);
  E.ult = E.ult.slice(-40);
  persist();
  console.log("PARTIDA", JSON.stringify({ modo: r.mode, tipo: r.rk ? "ranqueada" : r.rap ? "procurar" : "sala", segundos: Math.round(G.time), jogadores: ps.map((p) => ({ nome: p[0], personagem: p[1], venceu: !!p[2], ko: p[3], quedas: p[4] })) }));
}
function ponto(r, u, saiu) {
  const x = r.rkp?.get(u.id), G = r.G;
  if (!x || !G) return;
  r.rkp.delete(u.id);
  r.rkf.add(u.id);
  const f = G.fs.find((f2) => f2.ctl === u.id);
  if (!f || G.poder) return;
  const sob = G.M.sob, w = G.over?.w;
  const empateAoSair = saiu && G.M.team && !sob && G.mode !== "chefe" && Array.isArray(G.score) && G.fs.some((g) => g.team !== f.team) && G.score[f.team] >= G.score[1 - f.team];
  const win = !saiu && w === f.team, draw = empateAoSair || !saiu && w < 0, p = sob ? f.place || (saiu ? G.vivos() : 1) : 0;
  if (x.t0 > 25 && (sob ? p > 5 : !win && !draw)) return;
  const bot = !r.rk && !G.fs.some((g) => g.ctl && g.team !== f.team) && !x.gente;
  CT.then((c) => c.ponto(x.n, x.h, { win, draw, k: f.st.k, p, n: sob ? new Set(G.fs.map((g) => g.team)).size : 0, bot }, vipU(u))).then((m) => {
    if (!m) return;
    send(u, { t: "rk", ...m });
    pasMostra(u);
    if (m.us) persist();
    mandaAcs(u);
  }).catch((e) => console.error("Trof\xE9us:", e.message));
}
function manda_g(r, g, dl, t) {
  const own = r.own === void 0 ? "" : ',"own":' + JSON.stringify(r.own);
  if (!dl) {
    r.dk = null;
    return tell(r, null, g._j ? '{"t":"r","p":{"g":' + g._j + own + "}}" : JSON.stringify({ t: "r", p: { g, own: r.own } }));
  }
  const W2 = r.dkW ||= /* @__PURE__ */ new WeakSet();
  let nv = false;
  for (const u of r.mem) if (u.ws && !W2.has(u.ws)) {
    W2.add(u.ws);
    nv = true;
  }
  for (const u of r.vs || []) if (u.ws && !W2.has(u.ws)) {
    W2.add(u.ws);
    nv = true;
  }
  const k = r.dk ||= { q: 0, P: null, kt: -9 }, tk = Math.round((t - (r.tk0 ??= t)) * 1e3);
  k.q++;
  let j;
  if (!k.P || nv || t - k.kt >= 1) {
    k.kt = t;
    j = '{"q":' + k.q + ',"kf":1,"tk":' + tk + "," + (g._j || JSON.stringify(g)).slice(1);
  } else {
    const d = dpack(k.P, g);
    d.q = k.q;
    d.tk = tk;
    j = JSON.stringify(d);
  }
  k.P = g;
  tell(r, { g: 1 }, '{"t":"r","p":{"g":' + j + own + "}}");
}
function tell(r, p, pj) {
  const m = pj || JSON.stringify({ t: "r", p });
  if (r.rec && (pj || p.g) && r.rec.length < 12e3) r.rec.push([now(), m]);
  for (const u of r.mem) send(u, m);
  if (!r.vs?.size) {
    r.fq = null;
    return;
  }
  const t = now();
  let at = false;
  for (const u of r.vs) if (!u.ws && t - u.off > 20) {
    larga2(u);
  } else if (ehAdm(u)) send(u, m);
  else at = true;
  if (!at) {
    r.fq = null;
    return;
  }
  const q = r.fq ||= [];
  q.push([t, m]);
  while (q.length && t - q[0][0] >= 5) {
    const x = q.shift()[1];
    for (const u of r.vs) if (!ehAdm(u)) send(u, x);
  }
}
var larga2 = (u) => {
  const r = u.ve;
  u.ve = null;
  r?.vs?.delete(u);
};
var fecha2 = (r) => {
  rooms.delete(r.name);
  for (const u of [...r.vs || []]) {
    larga2(u);
    send(u, { t: "bye", why: "fimv" });
  }
};
var podeVer = (u, r) => r.st === "play" && !!r.G && (ehAdm(u) || !r.pv || r.mem.some((x) => x.fc && u.fr.has(x.fc) && x.fr?.has(u.fc)));
var lob = (r) => {
  r.lk = "";
};
var eqs = /* @__PURE__ */ new Map();
var eqCabe = (k) => {
  const M2 = MODES[k];
  return M2.per ? 1 : M2.sob ? M2.sob : 3;
};
var eqH = (u) => {
  const h = okHero(u.p.h);
  return ehAdm(u) || h !== "eclipse" && (soAdm(h) ? acsU(u, h) : tem2(u, h) || comTemp(u, h)) ? h : "saci";
};
var eqM = (u) => [u.id, okName(u.p.n), eqH(u), temS(u, eqH(u), okSkin(u.p.k)), u.fc, Math.max(0, Math.min(99999, +u.p.tt || 0)), u.room?.st === "play" ? 1 : 0];
function eqT(e) {
  const k = { cod: e.cod, own: e.own, mode: e.mode, m: e.m.map(eqM) }, s = JSON.stringify({ t: "eq", e: k });
  if (s === e.l) return;
  e.l = s;
  for (const u of e.m) send(u, s);
}
function eqSai(u) {
  const e = u.tm;
  if (!e) return;
  u.tm = null;
  e.m = e.m.filter((x) => x !== u);
  send(u, { t: "eq", e: null });
  if (!e.m.length) return eqs.delete(e.cod);
  if (e.own === u.id) e.own = e.m[0].id;
  eqT(e);
}
var salaRap = (mode, own) => {
  if (rooms.size >= 100) return null;
  let c;
  do
    c = "s" + code(5).toLowerCase();
  while (rooms.has(c));
  const r = { name: c, rap: 1, rn: 0, c0: now(), t0: now() + (+process.env.ESPERA || 12), mode, own, mem: [], ban: /* @__PURE__ */ new Set(), pv: false, st: "lobby", mn: 0, lt: 0 };
  rooms.set(c, r);
  return r;
};
var grupos = (r) => {
  const g = /* @__PURE__ */ new Map();
  for (const u of r.mem) {
    const k = u.tm || u;
    g.set(k, [...g.get(k) || [], u]);
  }
  return [...g.values()].sort((a, b) => b.length - a.length);
};
var lados = (r, s) => {
  const L2 = [[], []];
  for (const g of grupos(r)) {
    const i = L2[0].length <= L2[1].length ? 0 : 1, k = L2[i].length + g.length <= s ? i : L2[1 - i].length + g.length <= s ? 1 - i : -1;
    if (k < 0) return null;
    L2[k].push(...g);
  }
  return L2;
};
function eqVai(u) {
  const e = u.tm, no = (c) => send(u, { t: "eqno", c });
  if (!e || e.own !== u.id) return;
  e.m = e.m.filter((x) => x.ws || now() - x.off < 20);
  const n2 = e.m.length;
  if (n2 > eqCabe(e.mode)) return no("grande");
  if (e.m.some((x) => x.room)) return no("ocupado");
  let r = [...rooms.values()].find((r2) => {
    if (!r2.rap || r2.st !== "lobby" || r2.mode !== e.mode || r2.mem.length + n2 > cap(r2.mode) || e.m.some((x) => r2.ban.has(x.id))) return false;
    if (MODES[r2.mode].sob || r2.mode === "chefe") return true;
    return !!lados({ mem: [...r2.mem, ...e.m] }, cap(r2.mode) / 2);
  });
  r ||= salaRap(e.mode, u.id);
  if (!r) return no("full");
  for (const x of e.m) {
    if (x.ve) larga2(x);
    x.rp = { n: x.p.n, h: x.p.h, k: x.p.k };
    r.mem.push(x);
    x.room = r;
    x.jr = x === u ? r.name : "";
    send(x, { t: "eqgo", rm: r.name });
    if (x !== u) setTimeout(() => {
      if (x.room === r && x.jr !== r.name && r.st === "lobby") {
        leave(x);
        send(u, { t: "aviso", tx: okName(x.p.n) + " n\xE3o conseguiu entrar junto. Chame de novo." });
      }
    }, 12e3);
  }
  r.t0 = Math.max(r.t0, now() + 9);
  lob(r);
  e.l = "";
  eqT(e);
}
function eqMsg(u, m) {
  const a = m.a;
  if (a === "cria") {
    if (!u.tm) {
      let c;
      do
        c = code(5);
      while (eqs.has(c));
      const e = { cod: c, own: u.id, mode: Object.hasOwn(MODES, m.mode) && eqCabe(m.mode) > 1 && m.mode !== "treino" ? m.mode : "rabo", m: [u] };
      eqs.set(c, e);
      u.tm = e;
    }
    u.tm.l = "";
    eqT(u.tm);
  } else if (a === "entra") {
    const e = eqs.get(clean(m.c, 5));
    if (!e) return send(u, { t: "eqno", c: "missing" });
    if (e === u.tm) return;
    if (e.m.length >= 3) return send(u, { t: "eqno", c: "cheia" });
    eqSai(u);
    e.m.push(u);
    u.tm = e;
    eqT(e);
  } else if (a === "sai") eqSai(u);
  else if (a === "rk" && u.tm && u.tm.own === u.id) {
    const e = u.tm;
    e.m = e.m.filter((x) => x.ws || now() - x.off < 20);
    if (e.m.some((x) => x.room)) return send(u, { t: "eqno", c: "ocupado" });
    e.rkT = now();
    for (const x of e.m) if (x.ws) send(x, { t: "eqrk" });
  } else if (u.tm && u.tm.own === u.id) {
    if (a === "modo" && Object.hasOwn(MODES, m.mode) && m.mode !== "treino") {
      u.tm.mode = m.mode;
      eqT(u.tm);
    } else if (a === "tira") {
      const x = u.tm.m.find((x2) => x2.id === m.id);
      if (x && x !== u) eqSai(x);
    } else if (a === "vai") eqVai(u);
  }
}
function bal(r) {
  const b = r ? r.bl : S.bal;
  if (bal.last !== b) {
    applyBal(b);
    bal.last = b;
  }
}
function visto(u, jogou) {
  const fc = u.fc;
  if (!fc || fc.length !== 6) return;
  const V2 = S.vis ||= {}, n2 = okName(u.rp?.n || u.p?.n || "") || "sem nome", v = V2[fc] || (V2[fc] = { n: n2, fc, c0: Date.now(), j: 0 });
  v.n = n2;
  v.t = Date.now();
  if (u.ct) v.ct = u.ct;
  if (jogou) v.j++;
  const k = Object.keys(V2);
  if (k.length > 1500) {
    k.sort((a, b) => V2[a].t - V2[b].t);
    for (const x of k.slice(0, k.length - 1500)) delete V2[x];
  }
}
function begin(r) {
  r.rec = [];
  r.recN = 0;
  r.evN = 0;
  r.dk = null;
  r.tk0 = now();
  if (r.asst) {
    const a = r.mem.find((x) => x.id === r.asst);
    if (a && r.mem.length > 1) {
      r.mem = r.mem.filter((x) => x !== a);
      a.room = null;
      a.ve = r;
      (r.vs ||= /* @__PURE__ */ new Set()).add(a);
      send(a, { t: "virav", rm: r.name });
    }
  }
  for (const x of r.mem) visto(x, 1);
  r.bl = S.bal;
  bal(r);
  const M2 = MODES[r.mode], N = M2.per ? 2 : M2.team ? 6 : 10 * M2.sob, nm = [...BOTNAMES].sort(() => Math.random() - 0.5), pool = ordG().sort(() => Math.random() - 0.5);
  r.nv = r.rk ? 1 : Math.round(r.mem.reduce((a, u) => a + nivel(u, okHero(u.rp.h)), 0) / (r.mem.length || 1)) || 1;
  let pl = [];
  for (let i = 0; i < N; i++) pl.push({ hero: pool[i % pool.length], team: M2.per ? i : M2.team ? i < 3 ? 0 : 1 : i / M2.sob | 0, name: nm[i % nm.length], level: r.nv, skin: 0, pat: Math.random() < 0.5 ? Object.keys(PAT)[Math.random() * 8 | 0] : null, ex: Math.random() < 0.5 ? Math.random() * 8 | 0 : 0 });
  {
    const tt = r.mem.map((u) => u.pos?.tr ? Object.values(u.pos.tr).reduce((a, b) => a + (+b || 0), 0) : +u.tt || 0), md = tt.length ? tt.reduce((a, b) => a + b, 0) / tt.length : 0, df = Math.max(0.25, Math.min(0.85, 0.25 + md / 4e3 * 0.6));
    for (const p of pl) p.df = df;
  }
  if (r.mode === "chefe") {
    pl.length = 3;
    const k = ["mapinguari", "mula", "boitata"][Math.random() * 3 | 0];
    pl.push({ hero: k, team: 1, boss: true, name: okName(HEROES[k].name + " Gigante"), level: 1, skin: 1 });
  }
  if ((r.nb || r.rap) && !r.rk && !(M2.sob && r.rap) && r.mem.length > 1) {
    const n2 = r.mem.length;
    if (r.mode === "chefe") pl = [...pl.slice(0, n2), pl.at(-1)];
    else if (M2.team && !M2.per) {
      let s = Math.min(3, Math.max(Math.ceil(n2 / 2), grupos(r)[0].length));
      while (s < 3 && !lados(r, s)) s++;
      pl.length = s * 2;
      pl.forEach((p, i) => p.team = i % 2);
    } else if (!M2.team && !r.rap) pl.length = n2;
  }
  let seed = 1 + Math.random() * 1e8 | 0, map = Math.random() * 6 | 0;
  r.lado = /* @__PURE__ */ new Map();
  if (M2.team && !M2.per && r.mode !== "chefe") lados(r, pl.filter((p) => !p.team).length)?.forEach((l, i) => l.forEach((u) => r.lado.set(u.id, i)));
  if (!r.rap && !r.rk) {
    vagas(r);
    if (M2.team && !M2.per && r.mode !== "chefe" && r.nb) {
      const s = Math.max(1, ...[0, 1].map((t) => r.mem.filter((u) => vgG(r, u.vg) === t).length));
      pl = pl.filter((p) => !p.boss);
      const a = pl.filter((p) => !p.team).slice(0, s), b = pl.filter((p) => p.team).slice(0, s);
      pl = [...a, ...b];
    }
    for (const u of r.mem) if (u.vg != null) r.lado.set(u.id, vgG(r, u.vg));
  }
  r.bl = S.bal;
  bal(r);
  {
    const cs = r.rk ? [] : (S.mapas?.[r.mode] || []).filter((c) => MAPA_OK(c.h)), ms = !r.rk && MAPA_ESC(r.mapa) ? r.mapa : "r", mi = +ms.slice(1);
    r.cm = null;
    if (ms[0] === "c" && cs[mi]) r.cm = cs[mi];
    else if (ms[0] === "b" && MAPS[r.mode] && mi < MAPS[r.mode].length) map = mi;
    else r.cm = ms[0] !== "s" && cs.length && Math.random() < cs.length / (cs.length + (MAPS[r.mode]?.length || 1)) ? cs[Math.random() * cs.length | 0] : null;
    if (ms[0] === "s" && MODES[r.mode].sob) seed = FIXO + mi;
  }
  r.G = new Game({ mode: r.mode, players: pl, dif: 1, net: true, seed, map, count: 4, rank: !!r.rk, cmap: r.cm?.h, cmn: r.cm?.n });
  r.log = [];
  r.seq = { n: 1 };
  r.meta = { id: ++r.mn, mode: r.mode, map, seed, ...r.cm ? { cm: r.cm.h, cn: r.cm.n } : {}, bl: r.bl, pl: [], rk: r.rk ? 1 : 0, vl: r.rk || r.rap ? 1 : 0 };
  r.rkp = /* @__PURE__ */ new Map();
  r.rkf = /* @__PURE__ */ new Set();
  r.next = 0;
  r.acc = 0;
  r.st = "play";
  seats(r);
  if (r.adm && r.G) {
    for (const u of [...r.mem]) if (!r.G.fs.some((f) => f.ctl === u.id)) {
      r.mem = r.mem.filter((x) => x !== u);
      u.room = null;
      u.ve = r;
      (r.vs ||= /* @__PURE__ */ new Set()).add(u);
      u.admV = r;
      send(u, { t: "virav", rm: r.name });
    }
  }
}
function seats(r) {
  const G = r.G;
  for (const f of G.fs) if (f.ctl && !r.mem.some((u) => u.id === f.ctl)) {
    f.human = false;
    f.ctl = null;
    f.rin = f.sq = null;
    f.name = okName("Bot " + f.name);
    semEcl(G, V, f);
  }
  for (const u of grupos(r).flat()) {
    if (G.over || G.fs.some((f2) => f2.ctl === u.id)) continue;
    const par = u.tm && G.fs.find((f2) => f2.ctl && u.tm.m.some((x) => x.id === f2.ctl)), lad = par ? par.team : r.lado?.get(u.id), gr = G.M.sob > 1 && !par && u.tm && u.tm.m.filter((x) => x.room === r).length > 1, c = (t) => G.fs.filter((f2) => f2.human && f2.team === t).length, fr = G.fs.filter((f2) => !f2.human && !f2.boss && (f2.alive || !G.M.sob)).sort((a, b) => (lad != null ? (b.team === lad) - (a.team === lad) : 0) || (G.M.team ? c(a.team) - c(b.team) : gr ? c(a.team) - c(b.team) : G.M.sob > 1 ? c(b.team) - c(a.team) : 0));
    let f = fr[0];
    if (!f && r.rap && G.M.team && !G.M.per && r.mode !== "chefe" && G.fs.length < 6) {
      for (let z = 0; z < 2; z++) {
        const n2 = (k) => G.fs.filter((f2) => f2.team === k).length, q = G.entra({ hero: ((l) => l[Math.random() * l.length | 0])(ordG()), team: n2(0) > n2(1) ? 1 : 0, name: BOTNAMES[Math.random() * BOTNAMES.length | 0], level: r.nv || 1 });
        q.ctl = null;
        f ??= q;
      }
      r.meta.id = ++r.mn;
    }
    if (!f) continue;
    f.human = true;
    f.ctl = u.id;
    f.st = { k: 0, d: 0, dmg: 0, heal: 0, dep: 0, taken: 0 };
    f.sq = null;
    f.rin = { mx: 0, my: 0 };
    const H0 = rh(r, u);
    setSlot(G, V, f.i, { level: r.rk ? 1 : nivel(u, H0), hero: H0, pat: okPat(u.rp.pt), arm: okArm(u.rp.ar), ex: temX(u, H0, okEx(u.rp.ex)), skin: temS(u, H0, okSkin(u.rp.k)), name: okName(u.rp.n) }, true);
  }
  if (r.rk || r.rap) for (const u of r.mem) {
    const n2 = r.rk ? u.cta : u.ct, f = G.fs.find((f2) => f2.ctl === u.id);
    if (!f) continue;
    const x = r.rkp.get(u.id);
    if (x) {
      x.gente ||= G.fs.some((g) => g.ctl && g.team !== f.team);
      continue;
    }
    if (!n2 || G.over || r.rkf.has(u.id) || [...r.rkp.values()].some((x2) => x2.n === n2)) continue;
    r.rkp.set(u.id, { n: n2, h: f.h.form || f.key, t0: G.time });
  }
  r.meta.pl = G.fs.map((f) => [f.key, f.skin, f.name, f.team, f.boss ? 1 : 0, f.ctl || 0, f.arm || 0, f.ex || 0, f.level || 1]);
}
function leave(u, why) {
  if (u.rv) {
    u.rv = null;
    clearTimeout(u.rvT);
  }
  if (u.ve) larga2(u);
  const r = u.room;
  if (!r) return;
  if (r.st === "play" && !r.G?.over) ponto(r, u, true);
  u.room = null;
  u.rp = {};
  r.mem = r.mem.filter((x) => x !== u);
  if (why) send(u, { t: "bye", why });
  if (!r.rk && r.own === u.id) r.own = r.mem[0]?.id;
  if (!r.mem.length) fecha2(r);
  else lob(r);
}
var vgN = (r) => cap(r.mode);
var vgG = (r, i) => {
  const M2 = MODES[r.mode];
  return M2.per ? i : r.mode === "chefe" ? 0 : M2.team ? i < vgN(r) / 2 ? 0 : 1 : i / M2.sob | 0;
};
function vagas(r) {
  if (r.rap || r.rk) return;
  const n2 = vgN(r), usa = /* @__PURE__ */ new Set();
  for (const u of r.mem) {
    if (!Number.isInteger(u.vg) || u.vg < 0 || u.vg >= n2 || usa.has(u.vg)) u.vg = null;
    else usa.add(u.vg);
  }
  for (const u of r.mem) if (u.vg == null) {
    let i = 0;
    if (MODES[r.mode].team && !MODES[r.mode].per && r.mode !== "chefe") {
      const c = (t2) => r.mem.filter((x) => x.vg != null && vgG(r, x.vg) === t2).length, t = c(0) <= c(1) ? 0 : 1;
      i = t * n2 / 2;
      while (i < n2 && usa.has(i)) i++;
      if (i >= n2) {
        i = 0;
      }
    }
    while (i < n2 && usa.has(i)) i++;
    if (i < n2) {
      u.vg = i;
      usa.add(i);
    }
  }
}
function cmd(r, u, c) {
  if (!Array.isArray(c)) return;
  if (c[0] === "vg" && !r.rap && !r.rk && r.st === "lobby") {
    const i = c[1];
    if (Number.isInteger(i) && i >= 0 && i < vgN(r) && !r.mem.some((x) => x !== u && x.vg === i)) {
      u.vg = i;
      lob(r);
    }
    return;
  }
  if (r.own !== u.id) return;
  const [a, v] = c;
  if (a === "mode" && Object.hasOwn(MODES, v) && v !== "treino" && r.st === "lobby") {
    r.mode = v;
    for (const x of r.mem) x.vg = null;
  } else if (a === "go" && r.st === "lobby" && r.mem.length >= (r.rap || r.adm ? 1 : 2) && (r.adm || r.mem.length <= cap(r.mode))) {
    if (MAPA_ESC(v)) r.mapa = v;
    begin(r);
  } else if (a === "mapa" && MAPA_ESC(v)) r.mapa = v;
  else if (a === "lobby" && r.st === "play" && !r.rap) over(r);
  else if (a === "nb") r.nb = !!v;
  else if (a === "pv" && !r.rap) r.pv = !!v;
  else if (a === "kick") {
    const x = r.mem.find((m) => m.id === v);
    if (x && x !== u) {
      r.ban.add(v);
      leave(x, "kick");
    }
  }
  lob(r);
}
function over(r) {
  if (r.rk) {
    r.st = "fim";
    for (const u of [...r.mem]) leave(u, "fim");
    fecha2(r);
    return;
  }
  r.G = null;
  r.st = "lobby";
  if (r.asst) {
    const a = [...r.vs || []].find((x) => x.id === r.asst);
    if (a?.ws) {
      larga2(a);
      a.room = r;
      r.mem.unshift(a);
    }
  }
  if (r.adm) {
    for (const x of [...r.vs || []]) if (x.admV === r && x.ws) {
      x.admV = null;
      r.vs.delete(x);
      x.ve = null;
      larga2(x);
      x.room = r;
      r.mem.push(x);
    }
  }
  if (r.rap) r.t0 = now() + 10;
  lob(r);
}
var SAUDE = { lag: 0, lagMax: 0, cpu: 0 };
{
  let t0 = now(), c0 = process.cpuUsage(), w0 = now();
  setInterval(() => {
    const t = now(), d = t - t0 - 500;
    t0 = t;
    SAUDE.lag = Math.round(SAUDE.lag * 0.7 + Math.max(0, d) * 0.3);
    SAUDE.lagMax = Math.max(Math.round(Math.max(0, d)), Math.round(SAUDE.lagMax * 0.97));
    if (t - w0 > 5e3) {
      const c = process.cpuUsage(c0);
      SAUDE.cpu = Math.round((c.user + c.system) / 1e3 / (t - w0) * 100);
      c0 = process.cpuUsage();
      w0 = t;
    }
  }, 500).unref?.();
}
function painelDados() {
  const us = [...users.values()].filter((x) => x.ws), nm = (x) => okName(x.rp?.n || x.p?.n || "");
  return {
    t: "pnl",
    ag: Date.now(),
    on: us.length,
    pl: us.filter((x) => x.room && x.room.st === "play").length,
    sl: us.filter((x) => x.room && x.room.st !== "play").length,
    rs: [...rooms.values()].slice(0, 30).map((r) => ({
      m: r.mode,
      st: r.st,
      tp: r.rk ? "rk" : r.rap ? "rap" : "sala",
      h: r.mem.filter((x) => x.ws).map(nm).slice(0, 10),
      t: r.G ? Math.round(r.G.time) : 0,
      b: r.G ? r.G.fs.filter((f) => !f.ctl).length : 0,
      bl: !!r.bl,
      sc: r.G?.score || null,
      j: r.G ? r.G.fs.filter((f) => f.ctl).slice(0, 10).map((f) => [okName(f.name), f.h.form || f.key, f.alive ? Math.round(f.hp / f.maxHp * 100) : 0, f.st?.k | 0, Math.round(f.st?.dmg || 0), f.team, f.an ? f.an.v + f.an.p : 0]) : []
    })),
    lag: SAUDE.lag,
    lagMax: SAUDE.lagMax,
    cpu: SAUDE.cpu,
    mem: Math.round(process.memoryUsage().rss / 1048576),
    up: Math.round(process.uptime()),
    an: [...rooms.values()].flatMap((r) => r.G ? r.G.fs.filter((f) => f.ctl && f.an && f.an.v + f.an.p >= 8).map((f) => ({ n: okName(f.name), rm: r.name, v: f.an.v, p: f.an.p, dmg: Math.round(f.st.dmg / Math.max(10, r.G.time)) })) : []).slice(0, 12),
    livres: us.filter((x) => !x.room).slice(0, 30).map((x) => [nm(x) || "sem nome", x.fc || ""]),
    rid: [...rooms.values()].slice(0, 30).map((r) => r.name),
    bal: S.bal || null,
    balT: S.balT || 0,
    ab: S.ab ? { n: S.ab.n, meta: S.ab.meta } : null,
    man: !!S.man,
    mapas: Object.values(S.mapas || {}).reduce((a, l) => a + l.length, 0),
    rec: S.rec || {},
    recN: REC_N,
    fpsAg: (() => {
      const l = [...users.values()].filter((x) => x.ws && x.fpsA && x.room?.st === "play");
      return l.length ? [Math.min(...l.map((x) => x.fpsA)), Math.max(...l.map((x) => x.fpsA))] : null;
    })(),
    nrep: (S.rep || []).length
  };
}
var REC_N = { on: "Pessoas online", pl: "Jogando ao mesmo tempo", sa: "Partidas ao mesmo tempo", cpu: "Uso do processador (%)", lag: "Atraso do servidor (ms)", mem: "Mem\xF3ria (MB)", fps: "FPS no aparelho", ping: "Ping (ms)" };
var agoraCtx = () => {
  const m = {};
  for (const r of rooms.values()) if (r.st === "play" && r.G) {
    const n2 = r.G.fs.filter((f) => f.ctl).length;
    m[r.mode] = (m[r.mode] || 0) + n2;
  }
  const l = Object.entries(m).map(([k, n2]) => n2 + " em " + (MODES[k]?.name || k));
  return l.length ? l.join(", ") : "ningu\xE9m em partida";
};
var recT = 0;
var recOlha = (k, v, ctx, soMax) => {
  if (!Number.isFinite(v)) return;
  const R2 = (S.rec ||= {})[k] || (S.rec[k] = {}), t = Date.now(), c = ctx || agoraCtx();
  let mud = 0;
  if (!R2.max || v > R2.max.v) {
    R2.max = { v, t, c };
    mud = "max";
  }
  if (!soMax && (!R2.min || v < R2.min.v)) {
    R2.min = { v, t, c };
    mud = mud || "min";
  }
  if (mud) {
    (S.rech ||= []).unshift([k, mud, v, t, c]);
    S.rech.length = Math.min(S.rech.length, 150);
    if (t - recT > 2e4) {
      recT = t;
      persist();
    }
  }
};
setInterval(() => {
  const us = [...users.values()].filter((x) => x.ws);
  const pl = us.filter((x) => x.room && x.room.st === "play").length, sa = [...rooms.values()].filter((r) => r.st === "play").length;
  recOlha("on", us.length, 0, 1);
  recOlha("pl", pl, 0, 1);
  recOlha("sa", sa, 0, 1);
  recOlha("cpu", SAUDE.cpu, 0, 1);
  recOlha("lag", SAUDE.lag, 0, 1);
  recOlha("mem", Math.round(process.memoryUsage().rss / 1048576), 0, 1);
}, 5e3).unref?.();
function fpsMsg(u, m) {
  const ag = Date.now();
  if (ag - (u.fpsT || 0) < 8e3) return;
  u.fpsT = ag;
  const a = Math.round(+m.a), mn = Math.round(+m.mn), mx = Math.round(+m.mx);
  if (!(a > 0 && a < 500)) return;
  const md = String(m.md || "").replace(/[^\w .,()+\-]/g, "").slice(0, 40) || "aparelho sem nome", r = u.room, q = r && r.G ? r.G.fs.filter((f) => f.ctl).length + " pessoas em " + (MODES[r.mode]?.name || r.mode) : "fora de partida", c = okName(u.rp?.n || u.p?.n || "") + " \xB7 " + md + " \xB7 " + q;
  u.fpsA = a;
  u.md = md;
  if (mn > 0) recOlha("fps", mn, c);
  if (mx > 0) recOlha("fps", mx, c);
  if (+m.pg > 0) recOlha("ping", Math.round(+m.pg), c);
}
var RP = /* @__PURE__ */ new Map();
var RPD = import_path.default.join(DIR, "replays");
try {
  import_fs2.default.mkdirSync(RPD, { recursive: true });
} catch {
}
var gzAos = (q) => new Promise((ok, no) => {
  const z = (0, import_zlib.createGzip)({ level: 1, chunkSize: 65536 }), out = [];
  z.on("data", (b) => out.push(b));
  z.on("error", no);
  z.on("end", () => ok(Buffer.concat(out).toString("base64")));
  let i = 0;
  const vez = () => {
    let t = i ? "" : "[";
    while (i < q.length && t.length < 131072) {
      t += (i ? "," : "") + (JSON.stringify(q[i]) ?? "null");
      i++;
    }
    if (i < q.length) {
      z.write(t);
      setTimeout(vez, 75);
    } else z.end(t + "]");
  };
  vez();
});
function grava_rp(r) {
  const G = r.G, q = r.rec;
  r.rec = null;
  if (!G || !q || q.length < 20) return null;
  const id = Date.now().toString(36) + (0, import_crypto5.randomBytes)(2).toString("hex"), p = gzAos(q);
  RP.set(id, p);
  while (RP.size > 12) RP.delete(RP.keys().next().value);
  p.then((gz) => {
    if (RP.get(id) === p) RP.set(id, gz);
    if (!(S.hist || []).some((h) => h.id === id)) return;
    try {
      import_fs2.default.writeFile(import_path.default.join(RPD, id + ".gz64"), gz, () => {
      });
    } catch {
    }
    if (gz.length < 3e6) CT.then((c) => c.geral?.pk?.("rp:" + id, gz)).catch(() => {
    });
  }, (e) => {
    if (RP.get(id) === p) RP.delete(id);
    console.error("Replay:", e.message);
  });
  return id;
}
function histAnota(r) {
  const G = r.G;
  if (!G) return;
  const w = G.over?.w, id = grava_rp(r), ps = G.fs.filter((f) => f.type === "f" && !f.boss).map((f) => {
    const x = f.ctl && r.mem.find((y) => y.id === f.ctl);
    return [okName(f.name), f.h.form || f.key, G.M.sob ? f.place === 1 ? 1 : 0 : w === f.team ? 1 : 0, f.st?.k | 0, f.st?.d | 0, x?.fc || "", f.ctl ? 1 : 0, f.team, f.skin | 0];
  }), it = { id: id || "", t: Date.now(), m: r.mode, s: Math.round(G.time), tp: r.rk ? "rk" : r.rap ? "rap" : "sala", ps };
  (S.hist ||= []).unshift(it);
  const fora = S.hist.slice(60);
  S.hist.length = Math.min(S.hist.length, 60);
  const rpd = S.hist.filter((h) => h.id).slice(25);
  for (const h of [...fora, ...rpd]) if (h.id) {
    const k = h.id;
    h.id = "";
    RP.delete(k);
    try {
      import_fs2.default.unlink(import_path.default.join(RPD, k + ".gz64"), () => {
      });
    } catch {
    }
    CT.then((c) => c.geral?.dk?.("rp:" + k)).catch(() => {
    });
  }
  persist();
}
var podeRever = (u, h) => ehAdm(u) || h.ps.some((p) => p[5] && (p[5] === u.fc || u.fr?.has(p[5]) && [...users.values()].some((y) => y.fc === p[5] && y.fr?.has(u.fc))));
function histMsg(u) {
  const l = (S.hist || []).filter((h) => podeRever(u, h)).slice(0, 40);
  send(u, { t: "hist", l });
}
function velho(x, st) {
  if (!x.includes('"q":')) return x;
  let m;
  try {
    m = JSON.parse(x);
  } catch {
    return null;
  }
  const g = m.p?.g;
  if (!g || g.q == null) return x;
  if (g.kf) {
    const B = { ...g };
    for (const k of ["q", "kf", "tk", "m", "ev"]) delete B[k];
    st.B = B;
  } else if (g.d && st.B) st.B = undelta(st.B, g);
  else return null;
  const o = { ...st.B };
  if (g.m) o.m = g.m;
  if (g.ev) o.ev = g.ev;
  m.p.g = o;
  return JSON.stringify(m);
}
async function rever(u, id) {
  if (Date.now() - (u.rvP || 0) < 5e3) return send(u, { t: "no", c: "missing" });
  u.rvP = Date.now();
  const h = (S.hist || []).find((x) => x.id && x.id === String(id));
  if (!h || !podeRever(u, h)) return send(u, { t: "no", c: "missing" });
  let gz = RP.get(h.id);
  if (gz && typeof gz !== "string") gz = await gz.catch(() => null);
  if (!gz) try {
    gz = import_fs2.default.readFileSync(import_path.default.join(RPD, h.id + ".gz64"), "utf8");
  } catch {
  }
  if (!gz) gz = await CT.then((c) => c.geral?.lk?.("rp:" + h.id)).catch(() => null);
  if (!gz || !u.ws) return send(u, { t: "no", c: "missing" });
  let q;
  try {
    q = JSON.parse((await gunzipP(Buffer.from(gz, "base64"))).toString());
  } catch {
    return send(u, { t: "no", c: "missing" });
  }
  if (!u.ws) return;
  leave(u);
  larga2(u);
  clearTimeout(u.rvT);
  const tok = {};
  u.rv = tok;
  send(u, { t: "ok", rm: "rv" + h.id });
  let i = 0;
  const t0 = q[0][0], w0 = now(), st = { B: null };
  const passo2 = () => {
    if (u.rv !== tok || !u.ws) return;
    const t = now() - w0;
    while (i < q.length && q[i][0] - t0 <= t) {
      const x = u.dl ? q[i][1] : velho(q[i][1], st);
      i++;
      if (x) send(u, x);
    }
    if (i >= q.length) {
      u.rv = null;
      return setTimeout(() => send(u, { t: "bye", why: "fimv" }), 3e3);
    }
    u.rvT = setTimeout(passo2, 50);
  };
  passo2();
}
function denuncia(u, m) {
  const ag = Date.now();
  if (!u.fc || ag - (u.dnT || 0) < 2e4) return send(u, { t: "aviso", tx: "Espere um pouco para mandar outra den\xFAncia." });
  u.dnT = ag;
  const al = okName(String(m.al || "")).slice(0, 20), mo = String(m.mo || "").slice(0, 30).replace(/[<>]/g, ""), tx = String(m.tx || "").replace(/[<>]/g, "").slice(0, 300), r = u.room, quem = okName(u.rp?.n || u.p?.n || "") || "algu\xE9m";
  if (!al) return;
  const it = { t: ag, de: quem, dfc: u.fc, al, afc: String(m.afc || "").slice(0, 6), mo, tx, md: r?.mode || "", rm: r?.name || "" };
  (S.rep ||= []).unshift(it);
  S.rep.length = Math.min(S.rep.length, 200);
  const para = "#dono";
  (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: para, tx: "Den\xFAncia de " + quem + " contra " + al + " (" + (mo || "sem motivo") + (r ? " \xB7 " + (MODES[r.mode]?.name || r.mode) : "") + "): " + (tx || "sem texto"), x: {}, t: ag, pg: [] });
  persist();
  for (const y of users.values()) if (y.ws && ehDono(y)) mailMan(y);
  send(u, { t: "aviso", tx: "Den\xFAncia enviada. Obrigado!" });
}
function suporte(u, m) {
  const ag = Date.now(), tx = String(m.tx || "").replace(/[<>]/g, "").trim().slice(0, 300);
  if (tx.length < 5) return;
  if (ag - (u.supT || 0) < 6e4) return send(u, { t: "aviso", tx: "Espere um minuto para enviar outra mensagem." });
  if ((S.mail || []).filter((x) => x.sup).length >= 100) return send(u, { t: "aviso", tx: "A caixa do suporte est\xE1 cheia. Tente mais tarde." });
  u.supT = ag;
  (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: "#dono", sup: 1, tx: "Suporte de " + (okName(u.rp?.n || u.p?.n || "") || "algu\xE9m") + (u.ct ? " (conta " + u.ct + ")" : "") + (u.fc ? " [c\xF3digo " + u.fc + "]" : "") + ": " + tx, x: {}, t: ag, pg: [] });
  persist();
  for (const y of users.values()) if (y.ws && ehDono(y)) mailMan(y);
  send(u, { t: "aviso", tx: "Mensagem enviada ao suporte. Obrigado!" });
}
var nmL = (n2) => {
  const o = okName(n2), l = limpaPapo(o);
  return l && l === o ? o : "Jogador";
};
function painelTudo() {
  let x = null;
  for (const u of users.values()) if (u.pnl && u.ws) {
    if (!ehAdm(u)) {
      u.pnl = 0;
      continue;
    }
    send(u, x ||= JSON.stringify(painelDados()));
  }
}
setInterval(painelTudo, 1e3).unref?.();
var last = now();
setInterval(() => {
  const t = now(), dt = Math.min(0.25, t - last);
  last = t;
  for (const r of rooms.values()) try {
    for (const u of r.mem) if (!u.ws && t - u.off > 20) leave(u);
    if (!rooms.has(r.name)) continue;
    if ((r.rk || r.rap) && r.st === "lobby") {
      const n2 = r.rk ? 6 : cap(r.mode), v = r.mem.filter((u) => u.ws);
      r.velho = v.some((u) => u.vs_ < SEMFIM);
      if (r.mem.length >= n2) begin(r);
      else if (!r.velho) {
        const livres = [...users.values()].some((x) => x.ws && !x.room);
        r.soz = !livres && r.mem.length < 2 ? 1 : 0;
        r.ask = t - (r.c0 ?? 0) >= (+process.env.PERGUNTA || (livres ? 30 : 10)) ? 1 : 0;
        if (r.ask && v.length && v.every((u) => u.quer === r.name)) begin(r);
      } else if (t > r.t0) {
        const outros = [...users.values()].some((x) => x.ws && x.room !== r && !(x.room && x.room.st === "play" && x.room.G && !x.room.G.over && x.room.G.left > 60));
        if (!outros || t - (r.c0 ?? 0) >= (+process.env.ESPERA_MAX || 60)) begin(r);
        else {
          r.t0 = t + 1;
          r.esp = 1;
        }
      }
    }
    if (r.st === "lobby") {
      if (t - (r.lc || 0) < 0.2) continue;
      r.lc = t;
      const l = L(r), k = JSON.stringify(l);
      if (k !== r.lk || t - r.lt > 3) {
        r.lk = k;
        r.lt = t;
        tell(r, { L: l, g: null });
      }
      continue;
    }
    const G = r.G;
    bal(r);
    if ((r.seatT = (r.seatT || 0) - dt) <= 0) {
      r.seatT = 0.3;
      seats(r);
    }
    r.acc = Math.min(0.25, r.acc + dt);
    while (r.acc >= 1 / 60) {
      r.acc -= 1 / 60;
      for (const f of G.fs) if (f.ctl) {
        const u = r.mem.find((u2) => u2.id === f.ctl);
        if (u?.ws) readInput(f, u.rp, 1 / 60, G);
        else if (f.rin) {
          f.rin.mx = f.rin.my = 0;
          f.rin.fire = f.rin.sup = f.rin.dodge = null;
        }
      }
      bal(r);
      G.step(1 / 60, {});
      {
        let k = 0;
        for (const e of G.ev) if (e.e === "ko" && e.tt === "f" && e.by != null) {
          const v = G.fs.find((f) => f.id === e.id), b = G.fs.find((f) => f.id === e.by);
          if (v && b && !v.ctl && b.ctl && v.team !== b.team) k++;
        }
        if (k) abAdd(k);
      }
      logEvents(G, r.log, t, r.seq);
      G.ev.length = 0;
    }
    if ((r.snd = (r.snd || 0) - dt) <= 0) {
      const vs = [...r.vs || []], dl = r.mem.every((x) => x.dl) && vs.every((x) => x.dl);
      r.snd = dl ? Math.max(-0.05, r.snd) + 0.05 : G.fs.length > 12 ? 0.05 : 0.033;
      {
        const ms = JSON.stringify(r.meta), todos = r.mem.every((x) => x.mm) && vs.every((x) => x.mm), manda = !todos || ms !== r.lms || t - (r.lmT || 0) >= 2;
        if (manda) {
          r.lms = ms;
          r.lmT = t;
        }
        const lg = todos ? r.log.filter((x) => x.j.n > (r.evN || 0)) : r.log;
        if (r.log.length) r.evN = r.log[r.log.length - 1].j.n;
        const g = pack(G, manda ? r.meta : void 0, lg, 9e3);
        manda_g(r, g, dl, t);
      }
    }
    if (G.over && r.rkp?.size) for (const u of [...r.mem]) ponto(r, u);
    if (G.over && r.an !== G) {
      r.an = G;
      anota(r);
      try {
        histAnota(r);
      } catch (e) {
        console.error("Hist\xF3rico:", e.message);
      }
    }
    if (G.over && (r.next += dt) > 9) over(r);
  } catch (e) {
    console.error("Sala", r.name, e);
    r.err = (r.err || 0) + 1;
    r.err > 3 ? [...r.mem].forEach((u) => leave(u, "erro")) : over(r);
  }
}, 1e3 / 60);
setInterval(() => {
  const on = [...users.values()].filter((u) => u.ws), pub = [...rooms.values()].filter((r) => !r.pv && !r.rk).slice(0, 30).map((r) => ["r-" + r.name, { n: okName(r.mem.find((u) => u.id === r.own)?.rp.n), srv: { rm: r.name, mode: r.mode, h: r.mem.length, st: r.st } }]);
  const pos = /* @__PURE__ */ new Map(), porFc = /* @__PURE__ */ new Map(), temMeu = /* @__PURE__ */ new Map(), conv = /* @__PURE__ */ new Map(), pa = (M2, k, x) => {
    const a = M2.get(k);
    if (a) a.push(x);
    else M2.set(k, [x]);
  };
  on.forEach((x, i) => {
    pos.set(x, i);
    if (!x.fc) return;
    pa(porFc, x.fc, x);
    for (const f of x.fr) pa(temMeu, f, x);
    const to = clean(x.p.inv?.to, 6);
    if (to) pa(conv, to, x);
  });
  for (const u of on) {
    const cd = /* @__PURE__ */ new Set();
    for (const f of u.fr) for (const x of porFc.get(f) || []) cd.add(x);
    if (u.fc) {
      for (const x of temMeu.get(u.fc) || []) cd.add(x);
      for (const x of conv.get(u.fc) || []) cd.add(x);
    }
    const l = [...cd].filter((x) => x !== u && x.fc && (u.fr.has(x.fc) || u.fc && x.fr.has(u.fc) || u.fc && clean(x.p.inv?.to, 6) === u.fc)).sort((a, b) => pos.get(a) - pos.get(b)).slice(0, 40).map((x) => {
      const v = x.p.inv, c = v && u.fc && clean(v.to, 6) === u.fc, mut = u.fr.has(x.fc) && x.fr.has(u.fc);
      return [x.id, { n: okName(x.p.n), fc: x.fc, ...mut ? { h: eqH(x), k: temS(x, eqH(x), okSkin(x.p.k)), tt: Math.max(0, Math.min(99999, +x.p.tt || 0)), .../^s[a-z0-9]{4,12}$/.test(x.p.at || "") ? { at: x.p.at } : {}, jg: x.room && podeVer(u, x.room) ? 1 : 0 } : {}, ...c ? { inv: { to: u.fc, k: +v.k || 0, ...v.eq ? { eq: clean(v.eq, 5) } : { rm: String(v.rm || "").slice(0, 14) } } } : {}, add: u.fr.has(x.fc) ? 0 : 1 }];
    });
    const m = JSON.stringify({ t: "lob", n: on.length, l: [...pub, ...l] });
    if (m !== u.lm) {
      u.lm = m;
      send(u, m);
    }
  }
  for (const e of eqs.values()) eqT(e);
  for (const [k, u] of users) if (!u.ws && now() - u.off > 30) {
    leave(u);
    eqSai(u);
    users.delete(k);
  }
}, 700);
async function setBal(u, m) {
  const b = cleanBal(m.b), t = +m.ts;
  if (!Number.isFinite(t) || t <= 0 || t > Date.now() + 864e5) return send(u, { t: "balno" });
  const txt = "mata-brava-balanco|" + t + "|" + JSON.stringify(b);
  let ok = typeof m.s === "string" && await check(txt, m.s);
  if (!ok && cgo(u) <= 1) ok = true;
  if (!ok) return send(u, { t: "balno" });
  const ts = Math.max(t, (S.balT || 0) + 1);
  S.bal = b;
  S.balT = ts;
  for (const r of rooms.values()) {
    r.bl = b;
    if (r.G) try {
      bal(r);
      r.G.rebal?.();
    } catch {
    }
  }
  persist();
  const x = JSON.stringify({ t: "bal", b, ts, ok: 1 });
  for (const y of users.values()) send(y, x);
  console.log("Balanceamento atualizado");
  painelTudo?.();
}
var evOk = (e) => e && typeof e === "object" && Number.isInteger(e.id) && Number.isInteger(e.n) && e.n >= 0 && e.n <= 100 && ["lenda", "sem", "folhas"].includes(e.p) && Number.isFinite(e.t) && typeof e.s === "string" && e.s.length <= 120;
var evTxt = (e) => "mata-brava-evento|" + e.id + "|" + e.n + "|" + e.p + "|" + e.t;
async function setEvt(u, m) {
  const e = m.e;
  if (!evOk(e) || S.evt && e.t <= S.evt.t || e.t > Date.now() + 864e5) return;
  if (!await check(evTxt(e), e.s)) return send(u, { t: "evno" });
  if (S.evt && e.t <= S.evt.t) return;
  S.evt = { id: e.id, n: e.n, p: e.p, t: e.t, s: e.s };
  persist();
  for (const y of users.values()) send(y, { t: "evt", e: evP() });
  console.log("Evento atualizado:", e.n, "fragmentos");
}
var page = () => {
  for (const f of [import_path.default.join(DIR, "index.html"), import_path.default.join(DIR, "publico", "index.html")]) try {
    return import_fs2.default.readFileSync(f, "utf8").replace("<head>", '<head><meta name="apple-mobile-web-app-capable" content="yes"><meta name="mobile-web-app-capable" content="yes"><meta name="apple-mobile-web-app-title" content="Flocorios"><meta name="apple-mobile-web-app-status-bar-style" content="black"><script>window.__MB_SRV=1</script>');
  } catch {
  }
  return "<h1>Servidor do Flocorios ligado</h1>";
};
var NAV = process.env.NAVEGADOR === "1";
var JOGO = page();
var JGZ = (0, import_zlib.gzipSync)(JOGO);
var PAGE = NAV ? JOGO : String((() => {
  for (const d of [DIR, import_path.default.join(DIR, "publico")]) try {
    return import_fs2.default.readFileSync(import_path.default.join(d, "baixar.html"), "utf8");
  } catch {
  }
  return "<h1>Flocorios: baixe o aplicativo</h1>";
})());
var PGZ = (0, import_zlib.gzipSync)(PAGE);
var arqv = (n2) => {
  for (const d of [DIR, import_path.default.join(DIR, "publico")]) try {
    return import_fs2.default.readFileSync(import_path.default.join(d, n2));
  } catch {
  }
  return null;
};
var VER = arqv("versao.json");
var RAW = VER && arqv("index.html");
var RGZ = RAW && (0, import_zlib.gzipSync)(RAW);
var APK = arqv("flocorios.apk");
var IOS = arqv("flocorios.mobileconfig");
var CAB = { "content-security-policy": "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; media-src data: blob:; connect-src 'self' ws: wss: data: blob:; worker-src blob:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'", "x-content-type-options": "nosniff", "referrer-policy": "no-referrer", "x-frame-options": "DENY", "permissions-policy": "camera=(), microphone=(), geolocation=()" };
var SP = new Proxy({}, { get: (_, k) => S[k], set: (_, k, v) => {
  S[k] = v;
  return true;
} });
var AF = afiliados({ S: SP, persist: () => persist() });
var VQ = vaquinha({
  S: new Proxy({}, { get: (_, k) => S[k], set: (_, k, v) => {
    S[k] = v;
    return true;
  } }),
  salvo: () => gp || !process.env.DATABASE_URL && !process.env.BANCO,
  persist,
  limpa: (t) => limpaPapo(t.replace(/[<>]/g, "")),
  token: process.env.MP_ACCESS_TOKEN,
  site: process.env.RENDER_EXTERNAL_URL,
  api: process.env.MP_API || void 0,
  // venda paga: o item vai pelo Correio da conta que comprou. Cada Pix só passa aqui uma vez
  vendeu: (id, x, v) => {
    const d = S.vd || (S.vd = VD0()), pro = x.it.k === "pro", per = x.it.k === "per" ? x.it.h : "";
    if (x.it.k === "af") {
      AF.paga(x.ct, v);
      d.l = [{ id, ct: x.ct, k: "af", q: 1, v, t: Date.now() }, ...d.l].slice(0, 1e3);
      d.tot += Math.round(v * 100);
      d.n++;
      (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: x.ct, tx: `Entrada de afiliado confirmada: R$ ${String(v).replace(".", ",")}. Seu c\xF3digo est\xE1 no painel de afiliados. N\xFAmero do Pix: ${id}.`, x: {}, t: Date.now() });
      persist();
      for (const y of users.values()) if (y.ws) {
        if (y.ct === x.ct) {
          mailMan(y);
          afVe(y);
        }
        if (y.id === x.q) send(y, { t: "pixok", v, it: x.it });
      }
      return console.log("Entrada de afiliado: R$ " + v);
    }
    if (x.af) {
      const item = pro ? "Pro Pass" : per ? x.it.nome : x.it.q + " " + VDK[x.it.k];
      AF.venda(id, x.af, x.ct, v, item);
      (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: "#dono", tx: `${x.ct} comprou pelo afiliado ${x.af}: ${item} por R$ ${v.toFixed(2).replace(".", ",")}.`, x: {}, t: Date.now(), pg: [] });
      persist();
      for (const y of users.values()) if (y.ws) {
        if (y.ct === x.af) afVe(y);
        if (ehDono(y)) {
          mailMan(y);
          afVe(y);
        }
      }
    }
    if (per) {
      const l = (S.comp ||= {})[x.ct] ||= [];
      if (!l.includes(per)) l.push(per);
      CT.then((c) => c.dono_({ op: "ajusta", n: x.ct, x: { h: { [per]: { on: 1 } }, mais: 1 } })).then((r) => {
        if (!r.ok) return;
        for (const y of users.values()) if (y.ws && y.ct === x.ct) send(y, { t: "contaN", n: x.ct, aj: r.aj, tr: r.tr });
      }).catch((e) => console.error("Entrega do personagem:", e.message));
    }
    if (pro) {
      const k = "c:" + x.ct, o = vipOk((S.vip ||= {})[k] ||= { t: Date.now(), hs: [] });
      o.pg = vipS();
    }
    d.l = [{ id, ct: x.ct, k: x.it.k, q: x.it.q, v, t: Date.now() }, ...d.l].slice(0, 1e3);
    d.tot += Math.round(v * 100);
    d.n++;
    (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: x.ct, tx: `Compra confirmada: ${per ? "personagem " + x.it.nome : pro ? "Pro Pass da temporada" : x.it.q + " " + VDK[x.it.k]} por R$ ${String(v).replace(".", ",")}. N\xFAmero do Pix: ${id}.`, x: pro || per ? {} : { m: { [x.it.k]: x.it.q }, mais: 1 }, t: Date.now() });
    for (const y of users.values()) if (y.ws) {
      if (y.ct === x.ct || x.ct === "#dono" && ehDono(y)) mailMan(y);
      if ((pro || per) && y.ct === x.ct) {
        mandaAcs(y);
        if (pro) pasMostra(y);
      }
      send(y, VQ.pub(ehDono(y)));
      if (y.id === x.q) send(y, { t: "pixok", v, it: x.it });
      if (ehDono(y)) send(y, vdPub(1));
    }
    console.log("Venda confirmada: R$ " + v);
  },
  avisa: (x, r) => {
    cartasVq();
    for (const y of users.values()) if (y.ws) {
      if (y.id === x.q) send(y, { t: "pixok", v: r.v });
      send(y, VQ.pub(ehDono(y)));
    }
    console.log("Doa\xE7\xE3o confirmada: R$ " + r.v);
  }
});
var IDADE = null;
var CPFK = String(process.env.CPF_API_CHAVE || "").trim();
var idvTem = (n2) => !!n2 && Object.hasOwn(S.idv || {}, n2);
var admGeralTem = (n2) => !!n2 && (S.adl?.l || []).some((g) => typeof g[4] === "string" && g[4] === n2 && (!(+g[3] >= 1 && +g[3] <= 3) || +g[3] === 1));
var RLA = 20;
var rlaTem = (n2) => !!n2 && Object.hasOwn(S.rla || {}, n2);
var idadeDe = (n2) => IDADE ? IDADE(n2) : rlaTem(n2) || idvTem(n2) || admGeralTem(n2);
var rlaSai = (n2) => {
  if (rlaTem(n2) || idvTem(n2)) {
    delete S.rla?.[n2];
    delete S.idv?.[n2];
    persist();
  }
};
var rlMem = () => S.rlm || (S.rlm = {});
var rlLoja = { pk: (k, v) => CT.then((c) => c.geral ? c.geral.pk(k, v) : void (rlMem()[k] = JSON.parse(JSON.stringify(v)), persist())), lk: (k) => CT.then((c) => c.geral ? c.geral.lk(k) : rlMem()[k] ? JSON.parse(JSON.stringify(rlMem()[k])) : null), dk: (k) => CT.then((c) => c.geral ? c.geral.dk(k) : void (delete rlMem()[k], persist())), lp: (p) => CT.then((c) => c.geral ? c.geral.lp(p) : Object.keys(rlMem()).filter((k) => k.startsWith(p)).map((k) => ({ k, v: JSON.parse(JSON.stringify(rlMem()[k])) }))) };
var ctTrocaDono = (n2) => {
  rlaSai(n2);
  const tenta = (f, o, i = 0) => f().catch((e) => {
    console.error("ctTrocaDono(" + o + "," + n2 + ") falhou, tentativa " + i + ":", e.message);
    if (i < 6) setTimeout(() => tenta(f, o, i + 1), 2e3 * 2 ** i);
    else console.error("ctTrocaDono(" + o + "," + n2 + ") desistiu depois de 6 tentativas \u2014 confira a conta na m\xE3o.");
  });
  tenta(() => rlLoja.dk("rt:" + n2), "pix");
  tenta(() => CT.then((c) => c.mpMarca(n2, 0)), "mp");
};
var reais = (v) => "R$ " + (v / 100).toFixed(2).replace(".", ",");
var rlNome = (a) => a.k === "ct" ? "a conta " + a.n : trNomes(a.da);
var RM = mercado({ CT: () => CT, cfg: () => S.real, loja: rlLoja, idade: idadeDe, temIdade: () => !!IDADE || CPFK.length >= 12 || Object.keys(S.rla || {}).length > 0 || (S.adl?.l || []).length > 0, banco: () => gp && ctT === "banco de dados", env: process.env, site: process.env.RENDER_EXTERNAL_URL, api: process.env.MP_API || void 0, avisa: (st, p, r) => {
  const a = p.a;
  console.log("VENDA EM REAIS", st, a.id, p.ref || "");
  const on = (ct, m) => {
    for (const y of users.values()) if (y.ws && y.ct === ct) {
      send(y, { t: "rls", ...m });
      CT.then((c) => c.pos(ct)).then((x) => {
        if (x) y.pos = x;
      }).catch(() => {
      });
    }
  };
  if (st === "ok") {
    if (a.k === "ct") ctTrocaDono(a.n);
    if (a.k === "ct") {
      for (const y of users.values()) if (y.ws && tct(y) === a.n) {
        send(y, { t: "contaF", n: a.n, e: "vend" });
        vivFim(y, "saiu da conta");
        y.ct = null;
        y.pos = null;
        papel(y);
        mandaAcs(y);
      }
    }
    trCorreio(p.b, "Compra confirmada: " + rlNome(a) + " por " + reais(p.v) + ". " + (a.k === "ct" ? "Entre com o nome " + a.n + " e a senha que voc\xEA criou. " : "J\xE1 est\xE1 na sua conta. ") + "N\xFAmero do Pix: " + p.pid + ".");
    trCorreio(p.ct, "Vendido: " + rlNome(a) + " por " + reais(p.v) + ". O dinheiro caiu na sua conta do Mercado Pago, j\xE1 sem as taxas.");
    on(p.b, { sinc: 1, ok: 1, tx: "Compra confirmada: " + rlNome(a) + "." });
    on(p.ct, { sinc: 1, tx: "Voc\xEA vendeu " + rlNome(a) + " por " + reais(p.v) + "." });
  } else if (st === "devolvido") {
    trCorreio(p.b, "N\xE3o deu para entregar " + rlNome(a) + ". O valor de " + reais(p.v) + " foi devolvido para quem pagou. N\xFAmero do Pix: " + p.pid + ".");
    on(p.b, { tx: "A compra n\xE3o deu certo e o dinheiro foi devolvido." });
  } else if (st === "falhou") trCorreio(DN, "Aten\xE7\xE3o: uma devolu\xE7\xE3o de " + reais(p.v) + " n\xE3o passou. O jogo continua tentando. Vendedor: " + p.ct + ". Comprador: " + p.b + ". N\xFAmero do Pix: " + p.pid + ".");
  else if (st === "venceu") {
    trCorreio(p.ct, "Seu an\xFAncio em dinheiro venceu. " + (a.k === "ct" ? "A conta " + a.n + " voltou ao normal." : trNomes(a.da) + " voltou para a sua conta."));
    on(p.ct, { sinc: 1 });
  }
  persist();
  rlTodos();
} });
var rlVe = (u) => RM.ver(u.ct || null).then(async (x) => send(u, { t: "rl", ...x, idv: idvTem(u.ct) ? 1 : 0, vi: RM.lig() && CPFK.length >= 12 && !!u.ct && !rlaTem(u.ct) && !idvTem(u.ct) ? 1 : 0, ...ehDono(u) ? { cfg: rlCfg(S.real), falta: RM.falta(), rla: Object.keys(S.rla || {}), vd: await RM.vendas() } : {} })).catch((e) => console.error("Vendas em reais:", e.message));
var rlTodos = () => {
  for (const y of users.values()) if (y.ws && y.rlv) rlVe(y);
};
var rlMsg = async (u, m) => {
  if (m.a === "ver") {
    u.rlv = 1;
    const ag = Date.now();
    if (ag - (u.rlT || 0) < 400) return;
    u.rlT = ag;
    return rlVe(u);
  }
  const diz = (tx, o) => send(u, { t: "rlr", tx, ...o });
  if (u.rlB) return;
  if (!u.ct) return diz("Entre em uma conta normal para usar dinheiro.");
  u.rlB = 1;
  const ct = u.ct;
  try {
    if (m.a === "liga") {
      if (!RM.lig()) return diz("A venda em dinheiro est\xE1 desligada.");
      if (CPFK.length < 12 && !await RM.adulto(ct)) return diz("Confirme a sua idade antes.");
      const url = RM.liga(ct);
      return url ? send(u, { t: "rlr", url }) : diz("Tente de novo daqui a pouco.");
    }
    if (m.a === "desliga") {
      const r = await RM.desliga(ct);
      diz(r.ok ? "Mercado Pago desligado da sua conta." : r.erro, { ok: r.ok });
    } else if (m.a === "anuncia") {
      let r;
      const v = Number.isInteger(m.v) ? m.v : 0;
      if (m.k === "ct") {
        const n2 = typeof m.n === "string" ? m.n.toLowerCase().slice(0, 14) : "", c = await CT;
        if (n2 === ct) return diz("Para vender esta conta em dinheiro, entre antes na conta que vai receber.");
        if (S.adl?.l.some((g) => g[4] === n2)) return diz("Conta de administrador n\xE3o pode ser vendida.");
        if (await c.dono(n2, m.tok) !== n2) return diz("Entre nessa conta neste aparelho antes de vender.");
        r = await RM.anuncia({ ct, nk: okName(u.p?.n), k: "ct", n: n2, v });
        if (r.ok) trRm("tro", (o) => o.ct !== n2 || o.uso);
      } else {
        const da = trArr(m.da).slice(0, 9).map((c) => c && typeof c === "object" ? trLimpa(c) : c);
        if (!trLista(da) || !da.every((c) => c.t === "sk")) return diz("Em dinheiro s\xF3 d\xE1 para vender visuais e contas.");
        r = await RM.anuncia({ ct, nk: okName(u.p?.n), k: "sk", da, v });
      }
      diz(r.ok ? "Anunciado por " + reais(v) + "." : TRE[r.erro] || r.erro, { ok: r.ok, ...r.tv ? { sinc: 1 } : {} });
      persist();
    } else if (m.a === "idade") {
      if (!RM.lig() || CPFK.length < 12) return diz("A verifica\xE7\xE3o de idade ainda n\xE3o est\xE1 ligada.");
      if (idvTem(ct)) return diz("Sua idade j\xE1 foi verificada.", { ok: 1 });
      const h = (/* @__PURE__ */ new Date()).toISOString().slice(0, 10);
      if (IDT.h !== h) {
        IDT.h = h;
        IDT.n = /* @__PURE__ */ new Map();
      }
      const q = IDT.n.get(ct) || 0;
      if (q >= 3) return diz("Muitas tentativas hoje. Tente de novo amanh\xE3.");
      let cpf = String(m.cpf || "").replace(/\D/g, ""), nasc = String(m.nasc || "");
      delete m.cpf;
      delete m.nasc;
      if (!cpfOk(cpf) || !nascOk(nasc)) return diz("Confira o CPF e a data de nascimento.");
      IDT.n.set(ct, q + 1);
      if (!maior(nasc)) {
        cpf = nasc = "";
        return diz("Compra e venda em dinheiro s\xF3 para maiores de 18 anos. Pe\xE7a para o seu respons\xE1vel.");
      }
      try {
        const t = await RM.titular(ct);
        if (t === null) return diz("Ligue antes a sua conta do Mercado Pago.");
        if (!t) return diz("O Mercado Pago n\xE3o informou o titular da conta. N\xE3o deu para verificar.");
        if (t !== cpf) return diz("Esse CPF n\xE3o \xE9 o do dono da conta do Mercado Pago que voc\xEA ligou.");
        const ok = await confereCpf({ cpf, nasc, chave: CPFK, api: process.env.CPF_API || void 0 });
        if (!ok) return diz("Os dados n\xE3o bateram com o cadastro da Receita.");
        (S.idv ||= {})[ct] = Date.now();
        persist();
        diz("Idade verificada! Os seus dados j\xE1 foram apagados.", { ok: 1, idv: 1 });
      } catch {
        IDT.n.set(ct, q);
        return diz("O servi\xE7o de verifica\xE7\xE3o n\xE3o respondeu. Tente de novo daqui a pouco.");
      } finally {
        cpf = nasc = "";
      }
    } else if (m.a === "tira") {
      const r = await RM.tira(ct, String(m.id || "").slice(0, 40));
      diz(r.ok ? "An\xFAncio retirado." : TRE[r.erro] || r.erro, { ok: r.ok, ...r.tv ? { sinc: 1 } : {} });
    } else if (m.a === "nomec") {
      const x = await rlLoja.lk("ra:" + String(m.id || "").slice(0, 40));
      return x?.k === "ct" ? send(u, { t: "rlr", nome: x.n, id: x.id }) : diz("Esse an\xFAncio j\xE1 acabou.");
    } else if (m.a === "compra") {
      const c = await CT, sh2 = m.p ? await c.cifra(m.p) : null, r = await RM.compra({ ct, aid: String(m.id || "").slice(0, 40), sh: sh2, uid: u.id });
      if (!r.ok) diz(r.erro);
      else send(u, { t: "pix", ...r });
    } else return;
    rlTodos();
  } catch (e) {
    console.error("Vendas em reais:", e.message);
    diz("O servidor n\xE3o respondeu. Olhe a sua conta antes de tentar de novo.");
  } finally {
    u.rlB = 0;
  }
};
var IDT = { h: "", n: /* @__PURE__ */ new Map() };
var rlPag = (s, tx, c = 200) => {
  s.writeHead(c, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store", "referrer-policy": "no-referrer", "x-content-type-options": "nosniff" });
  s.end('<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Flocorios</title><body style="margin:0;min-height:100vh;display:grid;place-content:center;padding:24px;background:#0f3b45;color:#fff1d2;font:20px/1.4 sans-serif;text-align:center"><h1 style="color:#ffc933">Flocorios</h1><p>' + tx + "</p>");
};
function cartasVq() {
  let n2 = 0;
  for (const x of [...S.vq?.l || []].reverse()) if (!x.cm) {
    x.cm = 1;
    n2++;
    (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: "#dono", tx: "Doa\xE7\xE3o de R$ " + String(x.v).replace(".", ",") + " de " + okName(x.n) + (x.pn ? "" : " (nome privado)") + (x.tx ? ": " + x.tx : " (sem recado)."), x: {}, t: x.t, pg: [] });
  }
  if (n2) {
    persist();
    for (const y of users.values()) if (y.ws && ehDono(y)) mailMan(y);
  }
}
var vdPub = (dono) => {
  const d = S.vd || VD0();
  return { t: "vend", on: d.on && VQ.ativo() ? 1 : 0, pk: d.pk, per: VQ.ativo() ? perVenda() : [], mes: VD_MES, ...dono ? { lig: d.on, ch: d.ch || {}, tk: process.env.MP_ACCESS_TOKEN ? 1 : 0, tot: d.tot / 100, n: d.n, l: d.l.slice(0, 100) } : {} };
};
var afVe = (u, erro, aviso) => send(u, { t: "af", ...AF.meu(u.ct || ""), conta: u.ct ? 1 : 0, ...ehDono(u) ? { dono: AF.painel() } : {}, ...erro ? { erro } : {}, ...aviso ? { aviso } : {} });
var afMsg = (u, m) => {
  const ag = Date.now();
  if (m.a === "ver") {
    if (ag - (u.afT || 0) < 300) return;
    u.afT = ag;
  }
  if (m.a === "entrar") {
    if (!u.ct) return afVe(u, "Entre numa conta para ser afiliado.");
    const r = AF.entrar(u.ct, m);
    return r === "PAGAR" ? afVe(u, "", "Chave salva. Falta pagar a taxa de entrada.") : afVe(u, r);
  }
  if (m.a === "sacar") {
    if (!u.ct) return afVe(u, "Entre numa conta primeiro.");
    const r = AF.sacar(u.ct);
    if (r.erro) return afVe(u, r.erro);
    (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: "#dono", tx: "Afiliado " + u.ct + " pediu saque de R$ " + r.v.toFixed(2).replace(".", ",") + ". A chave Pix est\xE1 no painel de afiliados.", x: {}, t: ag, pg: [] });
    persist();
    for (const y of users.values()) if (y.ws && ehDono(y)) mailMan(y);
    return afVe(u, "", r.ja ? "Saque pedido. Sai agora no seu Pix." : "Saque pedido fora do hor\xE1rio. O Pix sai no pr\xF3ximo dia.");
  }
  if (ehDono(u)) {
    if (m.a === "cfg") return afVe(u, AF.cfg(m));
    if (m.a === "pago") return afVe(u, AF.pago(String(m.id)) ? "" : "Esse saque j\xE1 foi marcado.");
    if (m.a === "est") return afVe(u, AF.estorna(String(m.id)) ? "" : "Essa venda j\xE1 foi paga ao afiliado ou j\xE1 saiu.");
  }
  afVe(u);
};
var pixMsg = async (u, m, ip) => {
  if (m.a === "vver") return send(u, vdPub(ehDono(u)));
  if (m.a === "compra") {
    const d = S.vd || (S.vd = VD0()), ph = m.per ? perVenda().find((x) => x.h === String(m.per)) : null, tx = m.aft === 1 ? AF.taxaDe(u.ct || "") : 0, pk = m.aft === 1 ? tx > 0 && { k: "af", q: 1, p: tx } : m.per ? ph && { k: "per", h: ph.h, nome: HEROES[ph.h].name, q: 1, p: ph.p } : m.pro ? S.pas?.v > 0 ? { k: "pro", q: 1, p: S.pas.v } : null : d?.pk?.[m.i | 0], no = (e) => send(u, { t: "pix", erro: e });
    if (m.per && !u.ct) return no("Entre em uma conta normal para comprar o personagem.");
    if (m.per && pk && (comprou(u, pk.h) || acsU(u, pk.h) || u.pos?.hx?.[pk.h] === 1)) return no("Voc\xEA j\xE1 tem esse personagem.");
    if (m.per && pk && Object.values(S.vq?.pd || {}).some((x) => x.it?.h === pk.h && x.ct === u.ct && Date.now() - x.t < 5 * 6e4)) return no("Voc\xEA j\xE1 gerou um Pix para ele. Espere uns minutos antes de gerar outro.");
    if (m.pro && vipU(u)) return no("Voc\xEA j\xE1 tem o Pro Pass desta temporada.");
    if (m.pro && !u.ct) return no("Entre em uma conta normal para comprar o passe.");
    if (!m.pro && !m.per && m.aft !== 1 && !d?.on || !pk) return no(m.aft === 1 ? "Cadastre a chave Pix primeiro." : "A venda est\xE1 desligada.");
    const ct = u.ct || (ehDono(u) ? "#dono" : "");
    if (!ct) return no("Sua conta n\xE3o est\xE1 conectada. Saia e entre nela de novo para comprar.");
    if (m.ok !== 1) return no("Falta a autoriza\xE7\xE3o de um adulto.");
    const ds = pk.k === "af" ? { v: pk.p } : AF.aplica(m.af, ct, pk.p);
    if (ds.erro) return no(ds.erro);
    const lim2 = Date.now() - 30 * 864e5, g = d.l.filter((x) => x.ct === ct && x.t > lim2).reduce((s, x) => s + x.v, 0) + Object.values(S.vq?.pd || {}).filter((x) => x.it && x.ct === ct && Date.now() - x.t < 36e5).reduce((s, x) => s + x.v / 100, 0);
    if (g + pk.p > VD_MES) return no(`O limite \xE9 de R$ ${VD_MES} por m\xEAs em cada conta.`);
    if (u.pxi) return;
    u.pxi = 1;
    try {
      send(u, { t: "pix", ...await VQ.cria({ quem: u.id, quemIp: ip, v: ds.v, af: ds.af, nome: okName(u.p?.n), k: "c:" + ct, it: { k: pk.k, q: pk.q, ...pk.h ? { h: pk.h, nome: pk.nome } : {} }, pn: m.pn === 1, ct, card: m.card === 1 }) });
    } finally {
      u.pxi = 0;
    }
    return;
  }
  if (m.a === "ver") return send(u, VQ.pub(ehDono(u)));
  if (m.a === "meta") {
    if (ehDono(u) && VQ.meta(m.v)) {
      for (const y of users.values()) if (y.ws) send(y, VQ.pub(ehDono(y)));
    }
    return;
  }
  if (m.a !== "cria" || u.pxi) return;
  u.pxi = 1;
  try {
    send(u, { t: "pix", ...await VQ.cria({ quem: u.id, quemIp: ip, card: m.card === 1, v: m.v, tx: m.tx, nome: okName(u.p?.n), k: u.ct ? "c:" + u.ct : u.fc ? "f:" + u.fc : u.id, pn: m.pn === 1, pm: m.pm === 1 }) });
  } finally {
    u.pxi = 0;
  }
};
var srv = import_http.default.createServer((q, s) => {
  const u = q.url.split("?")[0];
  if (u === "/pixaviso") {
    if (q.method !== "POST") {
      s.writeHead(404);
      return s.end();
    }
    let b = "", g = 0;
    q.on("data", (d) => {
      g += d.length;
      if (g > 8192) q.destroy();
      else b += d;
    });
    q.on("end", () => {
      s.writeHead(200);
      s.end();
      try {
        const id = String(JSON.parse(b)?.data?.id || "");
        if (/^\d{1,24}$/.test(id)) {
          if (VQ.tem(id)) VQ.confere(id);
          else {
            const f = RM.pid(id);
            if (f) RM.confere(f);
          }
        }
      } catch {
      }
    });
    q.on("error", () => {
    });
    return;
  }
  if (u === "/loja" && process.env.LOJA_ARQ) {
    try {
      const h = import_fs2.default.readFileSync(process.env.LOJA_ARQ);
      s.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store", "x-frame-options": "DENY" });
      return s.end(h);
    } catch {
      s.writeHead(404);
      return s.end();
    }
  }
  const ind = u.match(/^\/a\/([A-Za-z0-9]{6})$/);
  if (ind) {
    const d = S.vd || VD0(), a = AF.dados(), ok = a.on && AF.dono(ind[1]), x = d.pk?.[+(q.url.split("?i=")[1] || 0)];
    if (!ok) {
      s.writeHead(302, { location: "/" });
      return s.end();
    }
    const rs = (v) => "R$ " + v.toFixed(2).replace(".", ","), de2 = x ? Math.max(1, Math.round(x.p * (100 - a.desc)) / 100) : 0;
    return rlPag(s, "Indica\xE7\xE3o Flocorios. C\xF3digo: " + ind[1].toUpperCase() + ". " + (x ? x.q + " " + VDK[x.k] + " sai por " + rs(de2) + " em vez de " + rs(x.p) + ". " : "") + "Abra o jogo, escolha o item na loja e digite o c\xF3digo na hora de pagar. Quer pagar menos sempre? Veja o programa em " + (process.env.RENDER_EXTERNAL_URL || "") + "/afiliados");
  }
  if (u === "/afiliados") {
    s.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store", "x-frame-options": "DENY", "x-content-type-options": "nosniff", "referrer-policy": "no-referrer" });
    return s.end(afiliados_default);
  }
  if (u === "/pago") return rlPag(s, "Pronto! Volte para o jogo. Quando o pagamento for aprovado, ele confirma sozinho.");
  if (u === "/mpvolta") {
    const p = new URLSearchParams(q.url.split("?")[1] || "");
    RM.volta(p.get("code"), p.get("state")).then((n2) => {
      if (n2) rlTodos();
      rlPag(s, n2 ? "Pronto! Sua conta do Mercado Pago est\xE1 ligada. Pode voltar para o jogo." : "Este link venceu ou n\xE3o vale mais. Volte ao jogo e toque em Ligar de novo.", n2 ? 200 : 400);
    }).catch((e) => {
      console.error("Ligar Mercado Pago:", e.message);
      rlPag(s, "O Mercado Pago n\xE3o respondeu. Volte ao jogo e tente de novo.", 502);
    });
    return;
  }
  if (u === "/saude") {
    s.writeHead(200, { "content-type": "application/json", "access-control-allow-origin": "*" });
    return s.end(JSON.stringify({ ok: true, jogadores: [...users.values()].filter((u2) => u2.ws).length, salas: rooms.size, contas: ctT }));
  }
  if (u === "/versao.json" || u === "/jogo.html") {
    const a = u === "/jogo.html", f = a ? RAW : VER;
    if (!f) {
      s.writeHead(404);
      return s.end();
    }
    const gz2 = a && /\bgzip\b/.test(q.headers["accept-encoding"] || "");
    s.writeHead(200, { "content-type": a ? "application/octet-stream" : "application/json", "x-content-type-options": "nosniff", ...a ? { "content-disposition": "attachment" } : {}, "cache-control": "no-cache", "access-control-allow-origin": "*", ...gz2 ? { "content-encoding": "gzip", vary: "accept-encoding" } : {} });
    return s.end(gz2 ? RGZ : f);
  }
  if (u === "/jogar") {
    const gz2 = /\bgzip\b/.test(q.headers["accept-encoding"] || "");
    s.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-cache", ...CAB, vary: "accept-encoding", ...gz2 ? { "content-encoding": "gzip" } : {} });
    return s.end(gz2 ? JGZ : JOGO);
  }
  if (u === "/flocorios.apk" && APK) {
    s.writeHead(200, { "content-type": "application/vnd.android.package-archive", "content-length": APK.length, "content-disposition": 'attachment; filename="flocorios.apk"', "cache-control": "no-cache", "x-content-type-options": "nosniff" });
    return s.end(APK);
  }
  if (u === "/flocorios.mobileconfig" && IOS) {
    s.writeHead(200, { "content-type": "application/x-apple-aspen-config", "content-length": IOS.length, "content-disposition": 'attachment; filename="flocorios.mobileconfig"', "cache-control": "no-cache", "x-content-type-options": "nosniff" });
    return s.end(IOS);
  }
  if (u !== "/" && u !== "/index.html") {
    s.writeHead(404);
    return s.end();
  }
  const gz = /\bgzip\b/.test(q.headers["accept-encoding"] || "");
  s.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-cache", ...CAB, vary: "accept-encoding", ...gz ? { "content-encoding": "gzip" } : {} });
  s.end(gz ? PGZ : PAGE);
});
var ler = (d) => /toString|valueOf|\\u/.test(d) ? JSON.parse(d, (k, v) => k === "toString" || k === "valueOf" ? void 0 : v) : JSON.parse(d);
var ipN = /* @__PURE__ */ new Map();
var wss = new import_websocket_server.default({ server: srv, path: "/jogo", maxPayload: 24576, perMessageDeflate: false });
wss.on("connection", (ws, q) => {
  {
    const o = q.headers.origin || "", h = /^https?:\/\/([^/]+)$/i.exec(o)?.[1];
    if (!NAV && /^https?:/i.test(o) && h !== q.headers.host) return ws.close(1008, "app");
  }
  let u = null, n2 = 0, nt = now();
  ws.live = true;
  const ip = String(q.headers["x-forwarded-for"] || q.socket.remoteAddress || "").split(",")[0].trim();
  {
    const c = (ipN.get(ip) || 0) + 1;
    ipN.set(ip, c);
    ws.once("close", () => {
      const k = (ipN.get(ip) || 1) - 1;
      k ? ipN.set(ip, k) : ipN.delete(ip);
    });
    if (c > 24) return ws.close(1013, "muitas conex\xF5es");
  }
  ws.on("pong", () => ws.live = true);
  ws.on("error", () => {
  });
  const to = setTimeout(() => !u && ws.close(), 8e3);
  ws.on("message", function lm(d) {
    if (LATv && !lm.x) return atr(ws.__in || (ws.__in = {}), () => {
      lm.x = 1;
      try {
        lm(d);
      } finally {
        lm.x = 0;
      }
    });
    const t = now();
    if (t - nt > 1) {
      nt = t;
      n2 = 0;
    }
    if (++n2 > 90) return ws.close(1008, "muitas mensagens");
    let m;
    try {
      m = ler(d);
    } catch {
      return;
    }
    if (!m || typeof m !== "object") return;
    const ob5 = (o) => o && typeof o === "object" && !Array.isArray(o) ? o : {}, obN = (o) => {
      o = ob5(o);
      if ("n" in o) o.n = nmL(o.n);
      return o;
    };
    if (!u) {
      if (m.t !== "hi" || typeof m.sid !== "string" || m.sid.length < 16 || m.sid.length > 80) return;
      if (users.size >= LIM && !users.has(m.sid)) return ws.close(1013, "cheio");
      u = users.get(m.sid);
      if (u) {
        const o = u.ws;
        if (o && o !== ws) vivFim(u, "saiu do jogo");
        u.ws = ws;
        u.trv = 0;
        u.acK = u.mk = u.abS = u.vqs = u.pap = u.pcg = u.fz = u.pasB = void 0;
        if (o && o !== ws) o.close(4e3, "outra aba");
      } else {
        u = { id: "p" + (0, import_crypto5.createHash)("sha256").update(m.sid).digest("hex").slice(0, 14), ws, p: {}, rp: {}, fr: /* @__PURE__ */ new Set(), fc: "", room: null };
        users.set(m.sid, u);
      }
      u.lm = "";
      clearTimeout(to);
      send(u, { t: "id", id: u.id, rm: u.room?.name || null, dl: 1 });
      send(u, { t: "bal", b: S.bal, ts: S.balT });
      if (S.evt) send(u, { t: "evt", e: evP() });
      if (u.tm) {
        u.tm.l = "";
        eqT(u.tm);
      }
    }
    if (m.t === "hi") {
      u.mm = !!m.mm;
      u.dl = !!m.dl;
      u.p = obN(m.p);
      u.vs_ = +m.v || 0;
      if (u.vs_ < VMIN) {
        u.fc = "";
        u.fr = /* @__PURE__ */ new Set();
        if (!u.vl) {
          u.vl = 1;
          send(u, { t: "velha" });
          send(u, { t: "aviso", tx: "Saiu uma vers\xE3o nova e obrigat\xF3ria. Feche e abra o jogo com internet para atualizar." });
        }
        return;
      }
      if (!u.vqs) {
        u.vqs = 1;
        send(u, VQ.pub(false));
        send(u, vdPub(0));
      }
      if (segOk(m.ds)) u.hd = sh(m.ds);
      let fc = clean(u.p.fc, 6);
      if (fc.length === 6 && segOk(m.s)) {
        const h = sh(m.s), d2 = S.fcs[fc];
        if (!d2 && Object.keys(S.fcs).length < 3e4) {
          S.fcs[fc] = h;
          fcsM = true;
          for (const x of S.mail || []) if (x.to === "*") (x.pg ||= []).push(fc);
          persist();
        }
        if (!d2 || d2 === h) {
          u.h = h;
        } else {
          fc = "";
          if (now() - (u.fx || -99) > 5) {
            u.fx = now();
            send(u, { t: "fcx" });
          }
        }
      } else fc = "";
      u.fc = fc;
      papel(u);
      mandaAcs(u);
      if (fc && now() - (u.vT || -99) > 60) {
        u.vT = now();
        visto(u, 0);
      }
      if (u.fc && !u.vi) {
        u.vi = 1;
        const d2 = disp(u.fc);
        if (!E.ap[d2] && Object.keys(E.ap).length < 5e3) {
          E.ap[d2] = 1;
          persist();
        }
        const on = [...users.values()].filter((u2) => u2.ws).length;
        if (on > E.pico) {
          E.pico = on;
          persist();
        }
      }
      u.fr = new Set((Array.isArray(m.fr) ? m.fr : []).slice(0, 40).map((x) => clean(x, 6)).filter((x) => x.length === 6));
    } else if (!(u.vs_ >= VMIN)) {
      if (m.t === "join") send(u, { t: "no", c: "velha" });
      else if (m.r) send(u, { t: "conta", r: +m.r || 0, erro: "fora" });
      send(u, { t: "aviso", tx: "Esta vers\xE3o \xE9 antiga e n\xE3o entra mais online. Feche e abra o jogo com internet para atualizar." });
    } else if (m.t === "q" && u.room) {
      if (Array.isArray(m.q) && m.q.length <= 24) u.rp.q = m.q;
    } else if (m.t === "p" && u.room) {
      u.rp = obN(m.p);
      const c = u.rp.cmd;
      if (Array.isArray(c) && c[0] !== u.cn) {
        u.cn = c[0];
        cmd(u.room, u, c[1]);
      }
    } else if (S.man && m.t === "join" && !ehAdm(u)) {
      send(u, { t: "man", on: 1 });
      send(u, { t: "no", c: "man" });
    } else if (m.t === "join" && m.fila) {
      if (u.fz) return;
      const fzT = u.fz = {};
      setTimeout(() => {
        if (u.fz === fzT) {
          u.fz = 0;
          if (u.ws) send(u, { t: "no", c: "conta" });
        }
      }, 12e3);
      u.tt = Math.max(0, Math.min(99999, +m.tt || 0));
      CT.then((x) => x.donoTt(m.n, m.tok)).then((res) => {
        if (u.fz !== fzT) return;
        u.fz = 0;
        if (!res || !u.ws) return send(u, { t: "no", c: "conta" });
        const { n: n3, tt: tr } = res;
        u.tr = tr;
        leave(u);
        for (const rm of rooms.values()) if (rm.rk && rm.mem.some((x) => x.cta === n3)) return send(u, { t: "no", c: "dupla" });
        const FAIXA = +process.env.FILA_TR || 400, nivel2 = (r2) => Number.isFinite(r2.tr0) ? r2.tr0 : tr, tn = u.tm && now() - (u.tm.rkT || 0) < 30 ? u.tm.m.length : 1;
        let r = u.tm && [...rooms.values()].find((r2) => r2.rk && r2.st === "lobby" && r2.mem.length < 6 && r2.mem.some((x) => x.tm === u.tm));
        r ||= [...rooms.values()].find((r2) => r2.rk && r2.st === "lobby" && r2.mem.length + tn <= 6 && (r2.t0 - now() > 1.5 || r2.esp) && (r2.esp || Math.abs(nivel2(r2) - tr) <= FAIXA) && (tn < 2 || !!lados({ mem: [...r2.mem, ...u.tm?.m || [u]] }, 3)));
        if (!r) {
          if (rooms.size >= 100) return send(u, { t: "no", c: "full" });
          let c;
          do
            c = "s" + code(5).toLowerCase();
          while (rooms.has(c));
          r = { name: c, rk: 1, c0: now(), t0: now() + (+process.env.FILA || 14), mode: "rabo", own: "", mem: [], ban: /* @__PURE__ */ new Set(), pv: true, st: "lobby", mn: 0, lt: 0, tr0: tr };
          rooms.set(c, r);
        }
        u.cta = n3;
        u.rp = obN(m.p);
        u.cn = u.rp.cmd?.[0];
        r.mem.push(u);
        u.room = r;
        if (tn > 1 && r.mem.filter((x) => x.tm === u.tm).length < tn) r.t0 = Math.max(r.t0, now() + 8);
        lob(r);
        send(u, { t: "ok", rm: r.name });
      }).catch(() => {
        if (u.fz !== fzT) return;
        u.fz = 0;
        send(u, { t: "no", c: "conta" });
      });
    } else if (m.t === "join" && m.rap) {
      leave(u);
      u.tt = Math.max(0, Math.min(99999, +m.tt || 0));
      const md = Object.hasOwn(MODES, m.mode) && m.mode !== "treino" ? m.mode : "rabo", ok = (r2) => r2.rap && !r2.ban.has(u.id) && r2.mem.length < cap(r2.mode) && r2.st === "lobby";
      let r = [...rooms.values()].filter(ok).sort((a, b) => (a.st === "play") - (b.st === "play") || (b.mode === md) - (a.mode === md) || b.mem.length - a.mem.length)[0];
      if (!r) {
        if (rooms.size >= 100) return send(u, { t: "no", c: "full" });
        let c;
        do
          c = "s" + code(5).toLowerCase();
        while (rooms.has(c));
        r = { name: c, rap: 1, rn: 0, c0: now(), t0: now() + (+process.env.ESPERA || 12), mode: md, own: u.id, mem: [], ban: /* @__PURE__ */ new Set(), pv: false, st: "lobby", mn: 0, lt: 0, mapa: MAPA_ESC(m.mapa) ? m.mapa : "r" };
        rooms.set(c, r);
      }
      u.rp = obN(m.p);
      u.cn = u.rp.cmd?.[0];
      r.mem.push(u);
      u.room = r;
      if (r.st === "lobby") r.t0 = Math.max(r.t0, now() + 7);
      lob(r);
      send(u, { t: "ok", rm: r.name });
    } else if (m.t === "join") {
      const k = String(m.rm || "");
      u.jr = k;
      if (u.room?.name === k) {
        if (m.p && Object.keys(ob5(m.p)).length) {
          u.rp = obN(m.p);
          u.cn = u.rp.cmd?.[0];
          lob(u.room);
        }
        return send(u, { t: "ok", rm: k });
      }
      leave(u);
      let r = rooms.get(k);
      if (m.new && !r) {
        if (rooms.size >= 100) return send(u, { t: "no", c: "full" });
        let c;
        do
          c = "s" + code(5).toLowerCase();
        while (rooms.has(c));
        r = { name: c, mode: Object.hasOwn(MODES, m.mode) && m.mode !== "treino" ? m.mode : "vagalumes", own: u.id, mem: [], ban: /* @__PURE__ */ new Set(), pv: !!m.pv, st: "lobby", mn: 0, lt: 0 };
        if (m.adm && ehAdm(u)) {
          r.adm = 1;
          r.pv = true;
          if (m.asst) r.asst = u.id;
        }
        rooms.set(c, r);
      }
      if (!r || r.rk) return send(u, { t: "no", c: "missing" });
      const livre2 = m.adm && ehAdm(u) || u.vai === r.name && Date.now() - (u.vaiT || 0) < 3e4;
      if (r.ban.has(u.id) && !livre2) return send(u, { t: "no", c: "ban" });
      if (!livre2 && r.mem.length >= cap(r.mode) || r.mem.length >= cap(r.mode) + 4) return send(u, { t: "no", c: "full" });
      if (r.st === "play" && !livre2 && !(u.tm && r.mem.some((x) => x.tm === u.tm))) return send(u, { t: "no", c: "comecou" });
      if (u.vai === r.name) u.vai = null;
      u.rp = obN(m.p);
      u.cn = u.rp.cmd?.[0];
      r.mem.push(u);
      u.room = r;
      lob(r);
      send(u, { t: "ok", rm: r.name });
    } else if (m.t === "conta") {
      const r = +m.r || 0, log = m.op === "novo" || m.op === "entrar", k = ip + (log ? "L" : "S"), c = (tries.get(k) || 0) + 1;
      tries.set(k, c);
      if (c > (log ? 12 : 600)) return send(u, { t: "conta", r, erro: "muitas" });
      CT.then((x) => x.fazer(m, m.op === "bot" ? vipU(u) : null)).then((x) => {
        send(u, { t: "conta", r, ...x });
        if (x.us) {
          persist();
          mandaAcs(u);
        }
        if (x.ok && m.op !== "rank") {
          const n3 = String(m.n).toLowerCase();
          if (m.op === "sair" || u.ct !== n3) vivFim(u, "trocou de conta");
          u.ct = m.op === "sair" ? null : n3;
          if (m.op === "novo") {
            for (const x2 of S.mail || []) if (x2.to === "*") (x2.pg ||= []).push("c:" + n3);
          }
          papel(u);
          mailMan(u);
          if (x.av && !S.trc?.some((o) => o.n === n3)) CT.then((c3) => c3.anuncia(n3, null)).catch(() => {
          });
          if (m.op !== "salvar" && S.tro?.some((o) => o.p && o.p === u.fc && o.ct !== n3)) trMostra(u);
          mandaAcs(u);
          if (m.op !== "salvar") pasMostra(u);
          const dd = m.op === "salvar" ? x.velho ? x.d : x.g : x.d;
          if (m.op === "sair") u.pos = null;
          else if (dd) u.pos = { hx: dd.hx, tmx: dd.tmx, best: dd.best, sk: dd.sk, ex: dd.ex, lv: dd.lv };
          delete x.g;
          if (m.op === "salvar" && !x.velho) {
            for (const y of users.values()) if (y !== u && y.ct === n3) send(y, { t: "contaN", n: n3, d: dd });
          }
        }
      }).catch((e) => {
        console.error("Conta:", e.message);
        send(u, { t: "conta", r, erro: "fora" });
      });
    } else if (m.t === "adm") setAdm(u, m.g);
    else if (m.t === "adl") setAdl(u, m.a);
    else if (m.t === "cofre") abre(u, m, ip);
    else if (m.t === "est") {
      if (!ehAdm(u)) return send(u, { t: "conta", r: +m.r || 0, erro: "adm" });
      const { ap, ...e } = E;
      CT.then((c) => c.tipo).catch(() => "erro").then((ct) => send(u, { t: "conta", r: +m.r || 0, ok: 1, on: [...users.values()].filter((u2) => u2.ws).length, ap: Object.keys(ap).length, e, sv: { ...SAUDE, mem: Math.round(process.memoryUsage().rss / 1048576), salas: rooms.size, jogando: [...rooms.values()].filter((r) => r.st === "play").length, ct, up: Math.round(process.uptime()) } }));
    } else if (m.t === "dono") {
      const r = +m.r || 0, no = (e) => send(u, { t: "conta", r, erro: e }), t2 = +m.t2;
      if (typeof m.j !== "string" || m.j.length > 9e3 || typeof m.s !== "string" || !Number.isFinite(t2) || Math.abs(Date.now() - t2) > 18e4 || m.s && usad.has(m.s) || (u.dn = (u.dn || 0) + 1) > 400) return no("dono");
      (m.s ? check("flocorios-dono|" + t2 + "|" + m.j, m.s) : Promise.resolve(false)).then(async (ok) => {
        let j;
        try {
          j = JSON.parse(m.j);
        } catch {
          return no("op");
        }
        const ad = !ok && !!CARG[cgo(u)]?.includes(j?.op);
        if (!ok && !ad) return no("dono");
        if (ok) {
          usad.add(m.s);
          setTimeout(() => usad.delete(m.s), 4e5);
        }
        if (ad && j.op === "sala" && rooms.get(String(j.rm || ""))?.rk) return no("rk");
        const anot = (o, n3) => {
          if (ad) n3 = (n3 || "") + " (por " + okName(u.p?.n) + ")";
          E.reg = [...E.reg || [], [Date.now(), o, n3]].slice(-60);
          persist();
          console.log("DONO", o, n3);
        };
        if (j.op === "fch") {
          const x2 = [...users.values()].find((y) => y.ws && y.fc && y.fc === clean(j.c, 6));
          return x2 ? send(u, { t: "conta", r, ok: 1, h: x2.h, n: okName(x2.p.n), ct: x2.ct || "" }) : no("fora");
        }
        if (j.op === "novak" || j.op === "cofre") {
          if (SD) return no("render");
          if (!gp) return no("banco");
          if (typeof j.a !== "string" || !/^[0-9a-f]{64}$/.test(j.a)) return no("op");
          if (j.op === "novak") return send(u, { t: "conta", r, ok: 1, k: hm("chave|" + j.a) });
          if (![j.iv, j.c].every((x2) => typeof x2 === "string" && /^[A-Za-z0-9+/=]{10,600}$/.test(x2))) return no("op");
          S.cofre = hm("ver|" + j.a) + "." + j.iv + "." + j.c;
          persist();
          anot("trocou a senha de dono", "");
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "jogs") {
          const q2 = String(j.q || "").toLowerCase().slice(0, 14), on = new Set([...users.values()].filter((x2) => x2.ws).map((x2) => x2.fc)), l = Object.values(S.vis || {}).filter((v) => !q2 || v.n.toLowerCase().includes(q2) || v.fc.toLowerCase().includes(q2) || (v.ct || "").includes(q2)).sort((a, b) => b.t - a.t), p = Math.max(0, +j.p | 0);
          return send(u, { t: "conta", r, ok: 1, tot: l.length, sc: l.filter((v) => !v.ct).length, l: l.slice(p * 40, p * 40 + 40).map((v) => ({ ...v, on: on.has(v.fc) ? 1 : 0 })) });
        }
        if (j.op === "chc") {
          if (j.zera) S.chc = null;
          else {
            if (!chcOk(j.c)) return no("op");
            S.chc = { s: j.c.s.map((v) => Math.round(+v)), m: j.c.m.map((v) => Math.round(+v)), o: Math.round(+j.c.o), g: Math.round(+j.c.g), e: Math.round(+j.c.e), cu: Math.round(+(j.c.cu ?? 4)) };
          }
          anot("mudou chances dos ba\xFAs", "");
          persist();
          const x2 = JSON.stringify({ t: "chc", c: S.chc || CHC0 });
          for (const y of users.values()) if (y.ws) send(y, x2);
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "mapa") {
          const md = String(j.mode);
          if (!MODOS_MAPA.includes(md)) return no("op");
          const l = (S.mapas ||= {})[md] || (S.mapas[md] = []);
          if (j.a === "salva") {
            if (!MAPA_OK(j.h)) return no("op");
            const n3 = limpaPapo(j.n).replace(/\*/g, "").trim().slice(0, 24) || "Mapa novo", i = Number.isInteger(j.i) && l[j.i] ? j.i : -1;
            if (i < 0 && l.length >= 20) return no("full");
            const c = { n: n3, h: j.h, t: Date.now() };
            if (i >= 0) l[i] = c;
            else l.push(c);
            anot("salvou mapa", n3);
          } else if (j.a === "apaga") {
            if (!l[j.i]) return no("op");
            anot("apagou mapa", l[j.i].n);
            l.splice(j.i, 1);
          } else return no("op");
          persist();
          const x2 = JSON.stringify({ t: "mapas", m: S.mapas });
          for (const y of users.values()) if (y.ws) send(y, x2);
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "venda") {
          const pk = Array.isArray(j.pk) ? j.pk.map((x2) => ({ k: String(x2?.k), q: +x2?.q, p: Math.round(+x2?.p * 100) / 100 })) : null;
          if (!pkOk(pk)) return no("op");
          const d2 = S.vd || (S.vd = VD0());
          d2.pk = pk;
          d2.on = j.on ? 1 : 0;
          if (j.ch && typeof j.ch === "object") {
            d2.ch = {};
            for (const h of ORDER) {
              const p = Math.round(+j.ch[h] * 100) / 100;
              if (p >= 1 && p <= VD_MES) d2.ch[h] = p;
            }
          }
          anot(d2.on ? "ligou a venda" : "desligou a venda", "");
          persist();
          for (const y of users.values()) if (y.ws) send(y, vdPub(ehDono(y)));
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "rla") {
          if (ad) return no("dono");
          const n3 = typeof j.n === "string" ? j.n.trim().toLowerCase().slice(0, 14) : "";
          if (j.on) {
            if (j.ok !== 1) return no("op");
            if (!rlaTem(n3) && Object.keys(S.rla || {}).length >= RLA) return no("full");
            return CT.then((c) => nomeOk(n3) ? c.ver_(n3) : null).then((d2) => {
              if (!d2) return no("nao");
              (S.rla ||= {})[n3] = Date.now();
              anot("liberou vendas em reais para", n3);
              persist();
              rlTodos();
              send(u, { t: "conta", r, ok: 1 });
            }).catch(() => no("fora"));
          }
          rlaSai(n3);
          anot("tirou das vendas em reais", n3);
          persist();
          rlTodos();
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "real") {
          if (ad) return no("dono");
          const pc = Math.round(+j.pc);
          if (!(pc >= 0 && pc <= 30)) return no("op");
          if (j.on && RM.falta().length) return no("falta");
          S.real = { on: j.on ? 1 : 0, pc };
          anot(j.on ? "ligou vendas em reais" : "guardou vendas em reais", "comiss\xE3o " + pc + "%");
          persist();
          rlTodos();
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "pas") {
          const v = Math.round(Number(j.v) * 100) / 100, l = psTab(j.l);
          if (!(v === 0 || v >= 1 && v <= 100) || !l) return no("op");
          const era = S.pas?.v || 0;
          S.pas = { v, l };
          if (v > 0 && !era) for (const k in S.vip || {}) S.vip[k].pg ??= vipS();
          anot("mudou o passe", v ? "R$ " + v : "gr\xE1tis");
          persist();
          for (const y of users.values()) if (y.ws) {
            mandaAcs(y);
            if (y.ct) pasMostra(y);
          }
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "ske") {
          const l = Array.isArray(j.l) ? j.l.slice(0, 300) : [];
          if (!l.length || !l.every((x3) => Array.isArray(x3) && skeOk(x3[0], x3[1], x3[2]))) return no("op");
          const o = { ...SKE };
          for (const [k, e, p] of l) o[k] = [e, p];
          setSke(o);
          S.ske = { ...SKE };
          anot(j.pr ? "mudou pre\xE7o de skins" : { l: "p\xF4s na loja", n: "tirou da loja", x: "tirou do servidor" }[l[0][1]] + " (skins)", l.length > 1 ? l.length + " skins" : l[0][0]);
          persist();
          const x2 = JSON.stringify({ t: "ske", m: SKE });
          for (const y of users.values()) if (y.ws) send(y, x2);
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "ant") {
          if (j.c != null) {
            const c = clean(j.c, 6);
            if (j.on) {
              if (c.length !== 6 || !S.fcs[c]) return no("nao");
              if (Object.keys(S.ant || {}).length >= 500) return no("full");
              const y = [...users.values()].find((y2) => y2.fc === c);
              (S.ant ||= {})[c] = okName(y?.p?.n || c);
            } else if (S.ant) delete S.ant[c];
            anot(j.on ? "convidou para o antecipado" : "tirou do antecipado", c);
            persist();
            for (const y of users.values()) if (y.ws && y.fc === c) mandaAcs(y);
          }
          return send(u, { t: "conta", r, ok: 1, l: { l: Object.entries(S.ant || {}), vip: Object.keys(S.vip || {}).length } });
        }
        if (j.op === "preco") {
          const k = String(j.k), p = Math.round(+j.p * 100) / 100;
          if (!ORDER.includes(k) || !Number.isFinite(p) || p < 0 || p > VD_MES || p > 0 && p < 1) return no("op");
          const d2 = S.vd || (S.vd = VD0());
          d2.ch = { ...d2.ch };
          if (p) d2.ch[k] = p;
          else delete d2.ch[k];
          anot(p ? "p\xF4s \xE0 venda por R$ " + p : "tirou da venda", HEROES[k].name);
          persist();
          for (const y of users.values()) if (y.ws) send(y, vdPub(ehDono(y)));
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "chave") {
          if (ad) return no("dono");
          const C = S.chv || (S.chv = {});
          if (j.a === "nova") {
            const hs = (Array.isArray(j.hs) ? j.hs : []).filter((h, i, l) => ORDER.includes(h) && LAN[h] !== "a" && l.indexOf(h) === i), dias = Math.max(0, Math.min(365, Math.floor(+j.dias) || 0)), usos = Math.max(1, Math.min(1e3, Math.floor(+j.usos) || 1)), m2 = {};
            for (const k2 of ["sem", "esm", "ped"]) {
              const v = Math.min(999999, Math.floor(+j.m?.[k2]) || 0);
              if (v > 0) m2[k2] = v;
            }
            if (!hs.length && !Object.keys(m2).length) return no("vazia");
            if (Object.keys(C).length >= 500) return no("full");
            const k = novaChave();
            C[k] = { hs, dias, usos, m: m2, u: [], t: Date.now() };
            anot("criou chave", (hs.map((h) => HEROES[h].name).join(", ") || "recursos") + (dias ? " por " + dias + " dias" : ""));
            persist();
            return send(u, { t: "conta", r, ok: 1, k, l: chaves() });
          }
          if (j.a === "apaga") {
            delete C[String(j.k)];
            anot("apagou chave", "");
            persist();
          }
          return send(u, { t: "conta", r, ok: 1, l: chaves() });
        }
        if (j.op === "lan") {
          const k = String(j.k);
          if (!Object.hasOwn(HEROES, k) || HEROES[k].form || !Object.hasOwn(LANE, String(j.s))) return no("op");
          (S.lan ||= {})[k] = j.s;
          setLan(S.lan);
          anot({ g: "lan\xE7ou global", e: "lan\xE7ou antecipado", v: "lan\xE7ou para VIP", a: "tirou do global" }[j.s], HEROES[k].name);
          persist();
          const x2 = JSON.stringify({ t: "lan", m: S.lan });
          for (const y of users.values()) if (y.ws) {
            send(y, x2);
            send(y, vdPub(ehDono(y)));
          }
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "skin") {
          const k = String(j.k);
          if (!Object.hasOwn(HEROES, k) || HEROES[k].form) return no("op");
          const l = (S.csk ||= {})[k] || (S.csk[k] = []);
          if (j.a === "salva") {
            const e = { n: limpaPapo(j.n).replace(/\*/g, "").trim().slice(0, 24) || "Visual novo", c: j.c, t: Date.now() };
            if (!cskOk(e)) return no("op");
            const i = Number.isInteger(j.i) && l[j.i] ? j.i : -1;
            if (i < 0 && l.length >= 10) return no("full");
            e.c = { body: e.c.body, dark: e.c.dark, light: e.c.light, accent: e.c.accent };
            if (i >= 0) l[i] = e;
            else l.push(e);
            anot("criou skin", k + " " + e.n);
          } else if (j.a === "apaga") {
            if (!l[j.i]) return no("op");
            anot("apagou skin", l[j.i].n);
            l.splice(j.i, 1);
          } else return no("op");
          setCsk(S.csk);
          persist();
          const x2 = JSON.stringify({ t: "csk", m: S.csk });
          for (const y of users.values()) if (y.ws) send(y, x2);
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "mudo") {
          const fc = clean(j.fc, 6);
          if (fc.length !== 6) return no("op");
          (S.mudo ||= {})[fc] = j.v ? Date.now() + (+j.h || 24) * 36e5 : 0;
          for (const k in S.papo) S.papo[k] = S.papo[k].filter((x2) => x2[2] !== fc);
          persist();
          anot(j.v ? "silenciou no chat" : "liberou no chat", fc);
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "ab") {
          const a = S.ab || (S.ab = { n: 0, meta: 1e3, pr: "egito", fim: 0, id: 1 });
          if (j.zera) {
            a.n = 0;
            a.fim = 0;
            a.id = (a.id || 1) + 1;
          }
          if (Number.isInteger(+j.meta) && +j.meta >= 10 && +j.meta <= 1e6) a.meta = +j.meta;
          if (prOk(j.pr)) a.pr = j.pr;
          if (Number.isInteger(+j.n) && +j.n >= 0 && j.n !== "" && j.n != null) {
            a.n = Math.min(a.meta, +j.n);
            if (a.n < a.meta) a.fim = 0;
          }
          if (Array.isArray(j.q)) S.abq = j.q.slice(0, 20).filter((x2) => x2 && prOk(x2.pr) && Number.isInteger(+x2.meta) && +x2.meta >= 10 && +x2.meta <= 1e6).map((x2) => ({ meta: +x2.meta, pr: x2.pr }));
          if (j.prox && S.abq?.length) {
            const nx = S.abq.shift();
            S.ab = { n: 0, meta: nx.meta, pr: nx.pr, fim: 0, id: (a.id || 1) + 1 };
          }
          persist();
          abManda();
          anot("mudou o evento Ca\xE7a aos Bots", a.meta + " " + a.pr);
          if (a.n >= a.meta && !a.fim) abAdd(1e-4);
          return send(u, { t: "conta", r, ok: 1 });
        }
        if (j.op === "man") {
          S.man = j.v ? 1 : 0;
          persist();
          anot(S.man ? "ligou a manuten\xE7\xE3o" : "desligou a manuten\xE7\xE3o", "");
          for (const y of users.values()) {
            send(y, { t: "man", on: S.man && !ehAdm(y) ? 1 : 0 });
            if (S.man && !ehAdm(y) && y.room) leave(y);
          }
          return send(u, { t: "conta", r, ok: 1, on: S.man });
        }
        if (j.op === "mail") {
          const to2 = String(j.to || "").trim(), fc = clean(to2, 6), nm = to2.toLowerCase(), alvo = fc.length === 6 && /^[A-Z0-9]{6}$/.test(to2.toUpperCase()) ? fc : nm;
          if (!alvo || alvo.length > 14) return no("op");
          const tx = String(j.tx || "").replace(/[<>&]/g, "").slice(0, 200), x2 = j.x && typeof j.x === "object" ? { ...j.x, mais: 1 } : {};
          if ((S.mail || []).length >= 2e3) return no("full");
          const id = (0, import_crypto5.randomBytes)(6).toString("hex");
          (S.mail ||= []).push({ id, to: alvo, tx, x: x2, t: Date.now() });
          persist();
          anot("mandou correio para", alvo);
          let q2 = 0;
          for (const y of users.values()) if (y.ws && (y.fc === alvo || y.ct === alvo)) {
            mailMan(y);
            q2++;
          }
          return send(u, { t: "conta", r, ok: 1, q: q2 });
        }
        if (j.op === "reg") return send(u, { t: "conta", r, ok: 1, l: E.reg || [] });
        if (j.op === "aviso") {
          const tx = String(j.tx || "").replace(/[<>&]/g, "").slice(0, 160);
          if (!tx) return no("op");
          for (const y of users.values()) send(y, { t: "aviso", tx });
          anot("aviso", tx.slice(0, 40));
          return send(u, { t: "conta", r, ok: 1, q: [...users.values()].filter((y) => y.ws).length });
        }
        if (j.op === "sala") {
          const s = rooms.get(String(j.rm || "")), G = s?.G;
          if (!s) return no("sala");
          if (j.a === "fecha") {
            for (const x2 of [...s.mem]) leave(x2, "dono");
            rooms.has(s.name) && fecha2(s);
            anot("fechou sala", s.name);
            return send(u, { t: "conta", r, ok: 1 });
          }
          if (!G || s.st !== "play") return no("sala");
          const f = G.fs[+j.i | 0];
          if (j.a === "tira") {
            const x2 = s.mem.find((x3) => x3.id === f?.ctl);
            if (!x2) return no("sala");
            s.ban.add(x2.id);
            leave(x2, "dono");
            anot("tirou da sala", okName(f.name));
            return send(u, { t: "conta", r, ok: 1 });
          }
          bal(s);
          if (!poder(G, j.a, f)) return no("op");
          s.meta.pd = 1;
          logEvents(G, s.log, now(), s.seq);
          G.ev.length = 0;
          anot("na partida: " + j.a, f ? okName(f.name) : s.name);
          return send(u, { t: "conta", r, ok: 1 });
        }
        const x = await (await CT).dono_(j);
        if (j.op === "todos" && j.x && typeof j.x === "object") {
          (S.mail ||= []).push({ id: (0, import_crypto5.randomBytes)(6).toString("hex"), to: "*", tx: "Presente para todos os jogadores!", x: { ...j.x, mais: 1 }, t: Date.now(), pg: [], cta: 1 });
          if (S.mail.length > 2e3) S.mail.shift();
          persist();
          for (const y of users.values()) if (y.ws) mailMan(y);
          if (!x.ok) {
            x.ok = 1;
            x.q = 0;
          }
        }
        if (x.ok && j.op === "todos") {
          anot("todas as contas", x.q);
          for (const y of users.values()) if (y.ct) send(y, { t: "contaN", n: y.ct, aj: x.x });
        } else if (x.ok && !["lista", "ver", "hist"].includes(j.op)) {
          const n3 = String(j.n).toLowerCase();
          anot(j.op, n3);
          if (j.op === "ajusta" && x.aj) darAcesso(n3, x.aj.h, !j.zera);
          if (j.op === "senha") ctTrocaDono(n3);
          for (const y of users.values()) if (y.ct === n3) {
            if (x.aj) send(y, { t: "contaN", n: n3, aj: x.aj, tr: x.tr });
            else if (j.op !== "bloq" || j.v) {
              send(y, { t: "contaF", n: n3, e: j.op === "bloq" ? "bloq" : "tok" });
              y.ct = null;
              if (j.op === "bloq" && j.v && y.room) leave(y, "bloq");
            }
          }
        }
        delete x.d;
        if (x.ok && x.c && j.n) x.c.comp = S.comp?.[String(j.n).toLowerCase()] || [];
        send(u, { t: "conta", r, ...x, on: x.c ? [...users.values()].some((y) => y.ws && y.ct === x.c.n) : void 0 });
      }).catch((e) => {
        console.error("Dono:", e.message);
        no("fora");
      });
    } else if (m.t === "vivo") {
      const ad = ehAdm(u);
      send(u, { t: "conta", r: +m.r || 0, ok: 1, ad: ad ? 1 : 0, l: [...rooms.values()].filter((r) => podeVer(u, r) && !r.G.over).slice(0, 40).map((r) => ({ rm: r.name, mode: r.mode, s: Math.round(r.G.left), tp: r.rk ? "rk" : r.rap ? "rap" : "sala", pv: r.pv && !r.rk ? 1 : 0, v: r.vs?.size || 0, g: r.G.fs.filter((f) => f.ctl).map((f) => {
        const x = r.mem.find((x2) => x2.id === f.ctl);
        return [f.name, f.h.form || f.key, f.skin, x && u.fr.has(x.fc) ? 1 : 0];
      }) })) });
    } else if (m.t === "ver" && m.rv) rever(u, m.rv);
    else if (m.t === "ver") {
      const r = m.fc ? [...rooms.values()].find((r2) => r2.mem.some((x) => x.fc && x.fc === clean(m.fc, 6) && (u.fr.has(x.fc) && x.fr?.has(u.fc) || ehAdm(u)))) : rooms.get(String(m.rm || ""));
      if (!r || !podeVer(u, r) || u.room) return send(u, { t: "no", c: "missing" });
      if ((r.vs?.size || 0) >= 12 && !ehAdm(u)) return send(u, { t: "no", c: "full" });
      leave(u);
      u.ve = r;
      (r.vs ||= /* @__PURE__ */ new Set()).add(u);
      send(u, { t: "ok", rm: r.name });
    } else if (m.t === "eq") eqMsg(u, m);
    else if (m.t === "mailpega") {
      const i = (S.mail || []).findIndex((x2) => x2.id === m.id && minha(x2, u));
      if (i < 0) return mailMan(u);
      const x = S.mail[i];
      if (x.to === "*") {
        if (x.pg.length > 5e3) x.pg.shift();
        (x.pg ||= []).push(u.ct ? "c:" + u.ct : u.fc);
        persist();
        if (u.ct) return mailMan(u);
        send(u, { t: "mailx", x: x.x });
        return mailMan(u);
      }
      if (u.ct && x.to === u.ct) return CT.then((c) => c.dono_({ op: "ajusta", n: u.ct, x: x.x })).then((r) => {
        if (r.ok) {
          darAcesso(u.ct, x.x?.h);
          const j = S.mail.indexOf(x);
          if (j >= 0) S.mail.splice(j, 1);
          persist();
          send(u, { t: "contaN", n: u.ct, aj: r.aj, tr: r.tr });
        }
        mailMan(u);
      }).catch((e) => {
        console.error("mailpega ajusta:", e.message);
        mailMan(u);
      });
      S.mail.splice(i, 1);
      persist();
      send(u, { t: "mailx", x: x.x });
      mailMan(u);
    } else if (m.t === "pi") {
      send(u, { t: "po", n: +m.n || 0 });
    } else if (m.t === "pp") papo(u, m);
    else if (m.t === "clube") clube(u, m);
    else if (m.t === "af") afMsg(u, m);
    else if (m.t === "chave") resgata(u, m).catch((e) => console.error("Chave:", e.message));
    else if (m.t === "tro") trMsg(u, m);
    else if (m.t === "rl") rlMsg(u, m);
    else if (m.t === "tpc") tpMsg(u, m).catch((e) => console.error("Conversa:", e.message));
    else if (m.t === "pas") pasMsg(u, m);
    else if (m.t === "rkh") send(u, { t: "rkh", g: E.her, b: S.hb || {}, n: E.n });
    else if (m.t === "viv") vivMsg(u, m);
    else if (m.t === "dcs") {
      if (!ehDono(u) || u.ct) return send(u, { t: "dcsr", erro: 1 });
      CT.then((c) => c.espelho(DN, m.d)).then((x) => send(u, { t: "dcsr", ...x })).catch(() => send(u, { t: "dcsr", erro: 1 }));
    } else if (m.t === "semct") {
      vivFim(u, "saiu da conta");
      u.ct = null;
      u.pos = null;
      u.dono = null;
      u.trv = 0;
      papel(u);
      mailMan(u);
      mandaAcs(u);
    } else if (m.t === "vip") m.a === "pn" ? pnMsg(u) : vipMsg(u, m);
    else if (m.t === "abk") {
      const n3 = Math.floor(+m.n) || 0, t2 = Date.now();
      if (u.ct && n3 > 0 && t2 - (u.abT || 0) > 4e4) {
        const d2 = (/* @__PURE__ */ new Date()).toDateString();
        if (S.abd?.d !== d2) S.abd = { d: d2 };
        const k = S.abd[u.ct] || 0, v = Math.min(n3, 10, 60 - k);
        if (v > 0) {
          S.abd[u.ct] = k + v;
          u.abT = t2;
          abAdd(v);
        }
      }
    } else if (m.t === "leave") leave(u);
    else if (m.t === "bal") setBal(u, m);
    else if (m.t === "pnlx" && ehAdm(u) && cgo(u) <= 2) {
      if (m.a === "balf" && cgo(u) <= 1) {
        const b = cleanBal(m.b);
        S.bal = b;
        S.balT = Math.max(Date.now(), (S.balT || 0) + 1);
        for (const r of rooms.values()) {
          r.bl = b;
          if (r.G) try {
            bal(r);
            r.G.rebal?.();
          } catch {
          }
        }
        persist();
        const x = JSON.stringify({ t: "bal", b, ts: S.balT, ok: 1 });
        for (const y of users.values()) send(y, x);
        console.log("Buff for\xE7ado pelo painel");
        painelTudo();
      }
    } else if (m.t === "admsalas") {
      if (!ehAdm(u)) return;
      const rs = [...rooms.values()].map((r) => ({ rm: r.name, mode: r.mode, st: r.st, tp: r.rk ? "rk" : r.rap ? "rap" : r.adm ? "adm" : "sala", pv: !!r.pv, eu: u.room === r || u.ve === r ? 1 : 0, v: r.vs?.size || 0, g: r.mem.map((x) => [okName(x.rp?.n || x.p?.n || ""), okHero(x.rp?.h || x.p?.h), x.id]) })), on = [...users.values()].filter((x) => x.ws && x !== u).map((x) => [x.id, okName(x.rp?.n || x.p?.n || ""), okHero(x.p?.h || x.rp?.h), x.room ? x.room.st === "play" ? 2 : 1 : x.ve ? 3 : 0, x.fc || ""]);
      send(u, { t: "admsalas", rs, on, meu: (u.room || u.ve)?.name || "" });
    } else if (m.t === "puxa") {
      if (!ehAdm(u)) return;
      const r = u.room || u.ve, y = [...users.values()].find((x) => x.id === m.id);
      if (!r || !rooms.has(r.name)) return send(u, { t: "aviso", tx: "Crie ou entre numa sala primeiro." });
      if (!y || !y.ws) return send(u, { t: "aviso", tx: "Esse jogador saiu." });
      if (y.room === r) return send(u, { t: "aviso", tx: "Ele j\xE1 est\xE1 na sua sala." });
      if (r.rk) return send(u, { t: "aviso", tx: "N\xE3o d\xE1 para puxar para uma ranqueada." });
      if ((y.room?.rk || y.room?.rap) && y.room.st === "play" && !y.room.G?.over) return send(u, { t: "aviso", tx: "Ele est\xE1 numa ranqueada agora." });
      y.vai = r.name;
      y.vaiT = Date.now();
      send(y, { t: "vai", rm: r.name, f: 1 });
      send(u, { t: "aviso", tx: okName(y.rp?.n || y.p?.n || "") + " est\xE1 entrando na sua sala." });
    } else if (m.t === "fps") fpsMsg(u, m);
    else if (m.t === "hist") histMsg(u);
    else if (m.t === "vaq") pixMsg(u, m, ip);
    else if (m.t === "rep") denuncia(u, m);
    else if (m.t === "sup") suporte(u, m);
    else if (m.t === "bots") {
      const r = u.room;
      if (r && (r.rap || r.rk) && r.st === "lobby" && r.ask) {
        u.quer = r.name;
        lob(r);
      }
    } else if (m.t === "rech") {
      if (ehAdm(u)) send(u, { t: "rech", l: (S.rech || []).slice(0, 150), n: REC_N, rep: ehDono(u) ? (S.rep || []).slice(0, 100) : [] });
    } else if (m.t === "pnl") {
      if (ehDono(u) && u.fc && S.dfc !== u.fc) {
        S.dfc = u.fc;
        persist();
      }
      u.pnl = !!m.on && ehAdm(u) ? 1 : 0;
      if (u.pnl) send(u, painelDados());
      else if (m.on) send(u, { t: "pnlno" });
    } else if (m.t === "evt") setEvt(u, m);
  });
  ws.on("close", () => {
    clearTimeout(to);
    if (u && u.ws === ws) {
      u.ws = null;
      u.off = now();
      vivFim(u, "saiu do jogo");
    }
  });
});
setInterval(() => {
  for (const w of wss.clients) {
    if (!w.live) {
      w.terminate();
      continue;
    }
    w.live = false;
    w.ping();
  }
}, 12e3);
process.on("uncaughtException", (e) => console.error("Erro:", e));
process.on("unhandledRejection", (e) => console.error("Erro:", e));
srv.listen(PORT, () => console.log("Flocorios no ar: http://localhost:" + PORT));
