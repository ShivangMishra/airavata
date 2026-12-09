import { api, ApiError } from "./api";
import type { DataProduct, SignedRequest } from "./types";

// downloadProduct fetches straight from the storage when it can sign a URL, and relays
// through /content when it cannot (409, or signed headers like requester-pays).
export async function downloadProduct(p: DataProduct): Promise<void> {
  const filename = p.path?.split("/").filter(Boolean).pop() || p.dataName || p.dataId;
  let signed: SignedRequest | null = null;
  try {
    signed = await api.post<SignedRequest>(`/api/v1/data-products/${p.dataId}/download-url`);
  } catch (e) {
    if (!(e instanceof ApiError && e.status === 409)) throw e;
  }
  if (!signed || (signed.headers && Object.keys(signed.headers).length > 0)) {
    await api.download(`/api/v1/data-products/${p.dataId}/content`, filename);
    return;
  }
  const a = document.createElement("a");
  a.href = signed.url;
  a.download = filename;
  a.target = "_blank";
  a.rel = "noopener noreferrer";
  document.body.appendChild(a);
  a.click();
  a.remove();
}
