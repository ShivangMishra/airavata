"use client";

import { useState } from "react";
import { Alert, Modal, Table } from "@/components/ui";
import { api } from "@/lib/api";
import { useResource } from "@/lib/hooks";
import type { StorageObjects } from "@/lib/types";

type Entry = { path: string; size?: number; dir: boolean; up: boolean };

function normalizePrefix(p?: string | null): string {
  if (!p) return "";
  const trimmed = p.replace(/^\/+/, "");
  return trimmed && !trimmed.endsWith("/") ? `${trimmed}/` : trimmed;
}

export function BrowseStorage({
  storageId,
  title,
  location,
  initialPrefix,
  onClose,
}: {
  storageId: string;
  title: string;
  location?: string;
  initialPrefix?: string | null;
  onClose: () => void;
}) {
  const [prefix, setPrefix] = useState(() => normalizePrefix(initialPrefix));
  const [token, setToken] = useState<string | undefined>(undefined);
  const [prevTokens, setPrevTokens] = useState<(string | undefined)[]>([]);
  const page = useResource(() => {
    const q = new URLSearchParams({ pageSize: "200" });
    if (prefix) q.set("prefix", prefix);
    if (token) q.set("pageToken", token);
    return api.get<StorageObjects>(`/api/v1/data-storages/${storageId}/objects?${q}`);
  }, [storageId, prefix, token]);

  const open = (p: string) => {
    setPrevTokens([]);
    setToken(undefined);
    setPrefix(p);
  };
  const next = () => {
    if (!page.data?.nextPageToken) return;
    setPrevTokens((stack) => [...stack, token]);
    setToken(page.data.nextPageToken);
  };
  const prev = () => {
    if (prevTokens.length === 0) return;
    setToken(prevTokens[prevTokens.length - 1]);
    setPrevTokens((stack) => stack.slice(0, -1));
  };
  const reset = () => {
    setPrevTokens([]);
    setToken(undefined);
  };
  const parent = prefix.replace(/[^/]*\/$/, "");

  return (
    <Modal title={`Browse ${title}`} onClose={onClose} footer={<button onClick={onClose}>Close</button>}>
      <div className="stack">
        <div className="row">
          {location && <code className="truncate">{location}</code>}
          <code>/{prefix}</code>
        </div>
        <Alert>{page.error}</Alert>
        {!page.error && (
          <Table
            rows={
              page.data
                ? [
                    ...(prefix ? [{ path: parent, dir: true, up: true }] : []),
                    ...page.data.prefixes.map((p): Entry => ({ path: p, dir: true, up: false })),
                    // A zero-byte "folder/" key some S3 tools write is a folder, not a file;
                    // the marker of the folder being browsed is skipped.
                    ...page.data.objects
                      .filter((o) => o.path !== prefix && !(o.path.endsWith("/") && page.data?.prefixes.includes(o.path)))
                      .map((o): Entry => ({ path: o.path, size: o.size, dir: o.path.endsWith("/"), up: false })),
                  ]
                : undefined
            }
            rowKey={(r) => (r.up ? ".." : r.path)}
            empty="Nothing here."
            columns={[
              {
                header: "Path",
                cell: (r) =>
                  r.dir ? (
                    <button className="small link" onClick={() => open(r.path)}>
                      {r.up ? ".. (up)" : r.path.slice(prefix.length)}
                    </button>
                  ) : (
                    <code>{r.path.slice(prefix.length)}</code>
                  ),
              },
              { header: "Size", cell: (r) => (r.size !== undefined ? <span className="small">{formatBytes(r.size)}</span> : null) },
            ]}
          />
        )}
        {!page.error && (prevTokens.length > 0 || page.data?.nextPageToken) && (
          <div className="row">
            {prevTokens.length > 0 && (
              <>
                <button className="small" onClick={reset}>
                  First page
                </button>
                <button className="small" onClick={prev}>
                  Previous
                </button>
              </>
            )}
            {page.data?.nextPageToken && (
              <button className="small" onClick={next}>
                Next page
              </button>
            )}
          </div>
        )}
      </div>
    </Modal>
  );
}

function formatBytes(n: number): string {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) {
    n /= 1024;
    i++;
  }
  return `${i === 0 ? n : n.toFixed(1)} ${units[i]}`;
}
