import { api, ApiError } from "./api";
import type { DataProduct, SignedRequest, UploadPlan } from "./types";

// Headers a browser sets itself and refuses from scripts.
const FORBIDDEN = new Set(["host", "content-length"]);

// DirectUnavailable means the browser could not reach the storage (no CORS, say), so
// the upload is relayed through the server instead.
class DirectUnavailable extends Error {}

// uploadContent uploads a file product's content, straight to the storage when it
// offers an upload plan, else through PUT /content (capped by AIRAVATA_UPLOAD_MAX_BYTES).
export async function uploadContent(
  productId: string,
  file: File,
  onProgress?: (fraction: number) => void,
): Promise<DataProduct> {
  const base = `/api/v1/data-products/${productId}`;
  const plan = await api.post<UploadPlan>(`${base}/upload-url`, { size: file.size });
  try {
    if (plan.kind === "SINGLE_PUT" && plan.put && plan.verifyUrl) {
      await send(plan.put, file);
      onProgress?.(1);
      return await api.post<DataProduct>(plan.verifyUrl);
    }
    if (plan.kind === "S3_MULTIPART" && plan.partsUrl && plan.completeUrl && plan.uploadId) {
      return await multipart(plan, file, onProgress);
    }
  } catch (e) {
    if (!(e instanceof DirectUnavailable)) throw e;
    if (plan.kind === "S3_MULTIPART") await api.del(`${base}/upload-url/${encodeURIComponent(plan.uploadId!)}`).catch(() => {});
    try {
      return await api.upload<DataProduct>(`${base}/content`, file);
    } catch (relay) {
      if (relay instanceof ApiError && relay.status === 413) {
        throw new ApiError(413, `${relay.message}. The browser could not upload straight to the storage: allow this site in the bucket's CORS rules (PUT, exposing ETag).`);
      }
      throw relay;
    }
  }
  return api.upload<DataProduct>(plan.contentUrl ?? `${base}/content`, file);
}

// send carries out a signed request with body, answering the response.
async function send(req: SignedRequest, body: Blob): Promise<Response> {
  const headers = new Headers();
  for (const [k, v] of Object.entries(req.headers ?? {})) if (!FORBIDDEN.has(k.toLowerCase())) headers.set(k, v);
  let res: Response;
  try {
    res = await fetch(req.url, { method: req.method, headers, body });
  } catch {
    throw new DirectUnavailable();
  }
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    const code = /<Code>([^<]+)<\/Code>/.exec(text)?.[1];
    throw new Error(`The storage refused the upload (HTTP ${res.status}${code ? `, ${code}` : ""})`);
  }
  return res;
}

async function multipart(plan: UploadPlan, file: File, onProgress?: (fraction: number) => void): Promise<DataProduct> {
  const partSize = plan.partSize!;
  const count = plan.partCount ?? Math.ceil(file.size / partSize);
  const done: { number: number; etag: string; crc32c: string }[] = [];
  let whole = CRC_INIT;
  try {
    for (let n = 1; n <= count; n++) {
      const blob = file.slice((n - 1) * partSize, Math.min(n * partSize, file.size));
      const bytes = new Uint8Array(await blob.arrayBuffer());
      const crc = crc32c(CRC_INIT, bytes);
      whole = crc32c(whole, bytes);
      // Signed one at a time, so a slow upload never holds an expired URL.
      const signed = await api.post<{ parts: SignedRequest[] }>(plan.partsUrl!, {
        parts: [{ number: n, size: bytes.length, crc32c: crcBase64(crc) }],
      });
      const res = await send(signed.parts[0], blob);
      const etag = res.headers.get("ETag");
      if (!etag) throw new DirectUnavailable();
      done.push({ number: n, etag, crc32c: crcBase64(crc) });
      onProgress?.(n / count);
    }
    return await api.post<DataProduct>(plan.completeUrl!, { parts: done, crc32c: crcBase64(whole) });
  } catch (e) {
    if (!(e instanceof DirectUnavailable)) {
      await api.del(plan.completeUrl!.replace(/\/complete$/, "")).catch(() => {});
    }
    throw e;
  }
}

// CRC32C (Castagnoli), as S3 checks it. A running value starts at CRC_INIT; crcBase64 finalises it.
const CRC_INIT = 0xffffffff;
const TABLE = (() => {
  const t = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0x82f63b78 ^ (c >>> 1) : c >>> 1;
    t[i] = c >>> 0;
  }
  return t;
})();

function crc32c(state: number, bytes: Uint8Array): number {
  let c = state;
  for (let i = 0; i < bytes.length; i++) c = TABLE[(c ^ bytes[i]) & 0xff] ^ (c >>> 8);
  return c >>> 0;
}

function crcBase64(state: number): string {
  const v = (state ^ 0xffffffff) >>> 0;
  return btoa(String.fromCharCode((v >>> 24) & 0xff, (v >>> 16) & 0xff, (v >>> 8) & 0xff, v & 0xff));
}
