//! Vanilla ES module client for Rails Active Storage direct uploads
//! (`public/assets/activestorage.js`), supporting `[data-direct-upload-url]`,
//! MD5/SHA-256 checksums, `POST /rails/active_storage/direct_uploads`,
//! `PUT` to the storage service, progress events, and hidden `signed_id` inputs.

/// Generated into `public/assets/activestorage.js` by `nails new` (non-API apps).
pub const ACTIVESTORAGE_JS: &str = r##"// Active Storage Direct Uploads for Nails (Rails 8.1 compatible)
let nextUploadId = 0;

function getMetaValue(name) {
  const el = document.head?.querySelector(`meta[name="${name}"]`);
  return el?.getAttribute("content") ?? undefined;
}

function dispatchEvent(element, type, detail = {}) {
  const event = new CustomEvent(type, { bubbles: true, cancelable: true, detail });
  element.dispatchEvent(event);
  return event;
}

// Pure-JS RFC 1321 MD5 returning Base64 (matching SparkMD5 / ActiveStorage::FileChecksum).
function md5Base64(bytes) {
  const s = [
    7,12,17,22,7,12,17,22,7,12,17,22,7,12,17,22,
    5,9,14,20,5,9,14,20,5,9,14,20,5,9,14,20,
    4,11,16,23,4,11,16,23,4,11,16,23,4,11,16,23,
    6,10,15,21,6,10,15,21,6,10,15,21,6,10,15,21,
  ];
  const K = new Uint32Array(64);
  for (let i = 0; i < 64; i++) K[i] = Math.floor(Math.abs(Math.sin(i + 1)) * 0x100000000) >>> 0;
  const origLen = bytes.length;
  const padLen = ((origLen + 8) >> 6) * 64 + 64;
  const buf = new Uint8Array(padLen);
  buf.set(bytes);
  buf[origLen] = 0x80;
  const view = new DataView(buf.buffer);
  const bitLenLo = (origLen * 8) >>> 0;
  const bitLenHi = Math.floor((origLen * 8) / 0x100000000) >>> 0;
  view.setUint32(padLen - 8, bitLenLo, true);
  view.setUint32(padLen - 4, bitLenHi, true);
  let a0 = 0x67452301, b0 = 0xefcdab89, c0 = 0x98badcfe, d0 = 0x10325476;
  for (let offset = 0; offset < padLen; offset += 64) {
    const M = new Uint32Array(16);
    for (let j = 0; j < 16; j++) M[j] = view.getUint32(offset + j * 4, true);
    let A = a0, B = b0, C = c0, D = d0;
    for (let i = 0; i < 64; i++) {
      let F, g;
      if (i < 16) { F = (B & C) | (~B & D); g = i; }
      else if (i < 32) { F = (D & B) | (~D & C); g = (5 * i + 1) % 16; }
      else if (i < 48) { F = B ^ C ^ D; g = (3 * i + 5) % 16; }
      else { F = C ^ (B | ~D); g = (7 * i) % 16; }
      F = (F + A + K[i] + M[g]) >>> 0;
      A = D; D = C; C = B;
      B = (B + ((F << s[i]) | (F >>> (32 - s[i])))) >>> 0;
    }
    a0 = (a0 + A) >>> 0; b0 = (b0 + B) >>> 0; c0 = (c0 + C) >>> 0; d0 = (d0 + D) >>> 0;
  }
  const out = new Uint8Array(16);
  const outView = new DataView(out.buffer);
  outView.setUint32(0, a0, true); outView.setUint32(4, b0, true);
  outView.setUint32(8, c0, true); outView.setUint32(12, d0, true);
  return btoa(String.fromCharCode(...out));
}

async function computeChecksum(file, algorithm = "md5") {
  const buf = await file.arrayBuffer();
  const bytes = new Uint8Array(buf);
  if (algorithm.toLowerCase() === "sha256") {
    const digest = await crypto.subtle.digest("SHA-256", bytes);
    return `sha256:${btoa(String.fromCharCode(...new Uint8Array(digest)))}`;
  }
  return md5Base64(bytes);
}

export class DirectUpload {
  constructor(file, url, delegate = null, customHeaders = {}, checksumAlgorithm = "md5") {
    this.id = ++nextUploadId;
    this.file = file;
    this.url = url;
    this.delegate = delegate;
    this.customHeaders = customHeaders;
    this.checksumAlgorithm = checksumAlgorithm;
  }

  create(callback) {
    computeChecksum(this.file, this.checksumAlgorithm)
      .then((checksum) => this._createBlob(checksum, callback))
      .catch((err) => callback(err));
  }

  _createBlob(checksum, callback) {
    const xhr = new XMLHttpRequest();
    xhr.open("POST", this.url, true);
    xhr.responseType = "json";
    xhr.setRequestHeader("Content-Type", "application/json");
    xhr.setRequestHeader("Accept", "application/json");
    xhr.setRequestHeader("X-Requested-With", "XMLHttpRequest");
    const csrf = getMetaValue("csrf-token");
    if (csrf) xhr.setRequestHeader("X-CSRF-Token", csrf);
    for (const [k, v] of Object.entries(this.customHeaders)) xhr.setRequestHeader(k, v);
    this.delegate?.directUploadWillCreateBlobWithXHR?.(xhr);

    xhr.addEventListener("load", () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        const blob = xhr.response;
        this._storeFile(blob, callback);
      } else {
        callback(new Error(`Error creating Blob for "${this.file.name}". Status: ${xhr.status}`));
      }
    });
    xhr.addEventListener("error", () => callback(new Error(`Network error creating Blob for "${this.file.name}"`)));
    xhr.send(JSON.stringify({
      blob: {
        filename: this.file.name,
        content_type: this.file.type || "application/octet-stream",
        byte_size: this.file.size,
        checksum,
      },
    }));
  }

  _storeFile(blob, callback) {
    const { url, headers } = blob.direct_upload;
    const xhr = new XMLHttpRequest();
    xhr.open("PUT", url, true);
    for (const [k, v] of Object.entries(headers || {})) xhr.setRequestHeader(k, v);
    this.delegate?.directUploadWillStoreFileWithXHR?.(xhr);
    xhr.addEventListener("load", () => {
      if (xhr.status >= 200 && xhr.status < 300) {
        const result = { ...blob };
        delete result.direct_upload;
        callback(null, result);
      } else {
        callback(new Error(`Error storing "${this.file.name}". Status: ${xhr.status}`));
      }
    });
    xhr.addEventListener("error", () => callback(new Error(`Network error storing "${this.file.name}"`)));
    xhr.send(this.file.slice());
  }
}

let started = false;

export function start() {
  if (started) return;
  started = true;
  document.addEventListener("submit", handleFormSubmit);
}

function handleFormSubmit(event) {
  const form = event.target;
  if (!(form instanceof HTMLFormElement)) return;
  const inputs = [...form.querySelectorAll("input[type=file][data-direct-upload-url]:not([disabled])")]
    .filter((input) => input.files && input.files.length > 0);
  if (inputs.length === 0) return;

  event.preventDefault();
  dispatchEvent(form, "direct-uploads:start");

  const uploads = [];
  for (const input of inputs) {
    const url = input.dataset.directUploadUrl;
    const algorithm = input.dataset.directUploadChecksumAlgorithm || "md5";
    for (const file of input.files) {
      uploads.push({ input, file, url, algorithm });
    }
    input.disabled = true;
  }

  const runNext = (index) => {
    if (index >= uploads.length) {
      dispatchEvent(form, "direct-uploads:end");
      form.submit();
      return;
    }
    const { input, file, url, algorithm } = uploads[index];
    const delegate = {
      directUploadWillCreateBlobWithXHR(xhr) {
        dispatchEvent(input, "direct-upload:before-blob-request", { id: upload.id, file, xhr });
      },
      directUploadWillStoreFileWithXHR(xhr) {
        dispatchEvent(input, "direct-upload:before-storage-request", { id: upload.id, file, xhr });
        xhr.upload.addEventListener("progress", (e) => {
          const progress = e.lengthComputable ? (e.loaded / e.total) * 100 : 0;
          dispatchEvent(input, "direct-upload:progress", { id: upload.id, file, progress });
        });
      },
    };
    const upload = new DirectUpload(file, url, delegate, {}, algorithm);
    dispatchEvent(input, "direct-upload:initialize", { id: upload.id, file });
    dispatchEvent(input, "direct-upload:start", { id: upload.id, file });

    upload.create((error, blob) => {
      if (error) {
        dispatchEvent(input, "direct-upload:error", { id: upload.id, file, error: error.message });
        dispatchEvent(input, "direct-upload:end", { id: upload.id, file });
        for (const i of inputs) i.disabled = false;
        dispatchEvent(form, "direct-uploads:end");
      } else {
        const hidden = document.createElement("input");
        hidden.type = "hidden";
        hidden.name = input.name;
        hidden.value = blob.signed_id;
        input.insertAdjacentElement("beforebegin", hidden);
        dispatchEvent(input, "direct-upload:end", { id: upload.id, file });
        runNext(index + 1);
      }
    });
  };

  runNext(0);
}

if (typeof document !== "undefined") {
  start();
}
"##;
