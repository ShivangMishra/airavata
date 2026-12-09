import { api } from "./api";
import type { DataStorage } from "./types";

// storageLocation renders where a storage points: user@host:port/root or s3://bucket/prefix.
export function storageLocation(s: DataStorage): string {
  const c = s.config ?? {};
  const str = (k: string) => (typeof c[k] === "string" ? (c[k] as string) : "");
  if (s.kind === "S3") {
    const endpoint = str("endpoint");
    return `s3://${str("bucket")}/${str("prefix")}${endpoint ? ` at ${endpoint}` : ""}`;
  }
  const port = typeof c.port === "number" && c.port !== 22 ? `:${c.port}` : "";
  const root = str("rootPath");
  // A relative rootPath is under the login's home, written as scp does: host:path.
  const at = root && !root.startsWith("/") ? `:${root}` : root;
  return `${str("loginUser")}@${str("host")}${port}${at}`;
}

// myStorages lists the storages the caller owns and those shared with them.
export async function myStorages(): Promise<DataStorage[]> {
  const [mine, shared] = await Promise.all([
    api.get<DataStorage[]>("/api/v1/data-storages/me"),
    api.get<DataStorage[]>("/api/v1/data-storages/shared-with-me"),
  ]);
  return [...mine, ...shared];
}
