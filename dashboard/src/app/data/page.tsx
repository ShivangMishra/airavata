"use client";

import { useMemo, useRef, useState } from "react";
import { RegisterProduct } from "@/components/RegisterProduct";
import { ShareDialog } from "@/components/ShareDialog";
import {
  Alert,
  Card,
  ConfirmButton,
  formatTime,
  Id,
  PageHead,
  StatusBadge,
  Table,
  Tabs,
} from "@/components/ui";
import { api, errorText, tryGet } from "@/lib/api";
import { downloadProduct } from "@/lib/download";
import { useResource } from "@/lib/hooks";
import { useSession } from "@/lib/session";
import { myStorages, storageLocation } from "@/lib/storage";
import { uploadContent } from "@/lib/upload";
import type { DataProduct, DataStorage, SlurmClusterConfig } from "@/lib/types";

type Tab = "mine" | "shared" | "all";

export default function DataPage() {
  const { isAdmin, me } = useSession();
  const [tab, setTab] = useState<Tab>("mine");
  const [filter, setFilter] = useState("");
  const [registering, setRegistering] = useState(false);
  const [editing, setEditing] = useState<DataProduct | null>(null);
  const [sharing, setSharing] = useState<DataProduct | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const products = useResource(async () => {
    if (tab === "mine") return api.get<DataProduct[]>("/api/v1/data-products/me");
    if (tab === "shared") return api.get<DataProduct[]>("/api/v1/data-products/shared-with-me");
    return (await tryGet<DataProduct[]>("/api/v1/data-products")) ?? [];
  }, [tab]);
  const storages = useResource(myStorages);
  const allStorages = useResource(
    () => (isAdmin ? tryGet<DataStorage[]>("/api/v1/data-storages") : Promise.resolve(null)),
    [isAdmin],
  );
  const clusterConfigs = useResource(async () => {
    const [mine, shared, all] = await Promise.all([
      api.get<SlurmClusterConfig[]>("/api/v1/slurm-cluster-configs/me"),
      api.get<SlurmClusterConfig[]>("/api/v1/slurm-cluster-configs/shared-with-me"),
      isAdmin ? tryGet<SlurmClusterConfig[]>("/api/v1/slurm-cluster-configs") : Promise.resolve(null),
    ]);
    return [...mine, ...shared, ...(all ?? [])];
  }, [isAdmin]);
  const storageNames = useMemo(() => {
    const m = new Map<string, string>();
    for (const s of [...(storages.data ?? []), ...(allStorages.data ?? [])]) {
      m.set(s.dataId, `${s.dataName ?? "storage"} (${storageLocation(s)})`);
    }
    return m;
  }, [storages.data, allStorages.data]);
  const clusterNames = useMemo(() => {
    const m = new Map<string, string>();
    for (const c of clusterConfigs.data ?? []) {
      const host = c.slurmCluster?.headnodeHost ? `${c.loginUser}@${c.slurmCluster.headnodeHost}` : c.loginUser;
      m.set(c.slurmClusterConfigId, `Cluster: ${c.name || c.slurmCluster?.clusterName || "cluster"} (${host})`);
    }
    return m;
  }, [clusterConfigs.data]);
  const storageLabel = (p: DataProduct) => {
    if (!p.dataStorageId) return null;
    if (p.dataStorageType === "HPC") {
      const name = clusterNames.get(p.dataStorageId);
      if (name) return name;
      return (
        <span className="row">
          <span>Cluster (not shared)</span>
          <Id value={p.dataStorageId} />
        </span>
      );
    }
    const name = storageNames.get(p.dataStorageId);
    if (name) return name;
    return (
      <span className="row">
        <span>{p.dataStorageType || "Storage"} (not shared)</span>
        <Id value={p.dataStorageId} />
      </span>
    );
  };
  // An anonymous storage cannot be written, nor can the caller's own product on a storage
  // shared with them READ-only; anything else is left to the server.
  const readOnly = useMemo(
    () =>
      new Set([...(storages.data ?? []), ...(allStorages.data ?? [])].filter((s) => s.anonymous).map((s) => s.dataId)),
    [storages.data, allStorages.data],
  );
  const readShared = useMemo(
    () => new Set(storages.data?.filter((s) => s.permission === "READ").map((s) => s.dataId)),
    [storages.data],
  );
  const canUpload = (p: DataProduct) =>
    p.isFile &&
    canWrite(p) &&
    !readOnly.has(p.dataStorageId ?? "") &&
    !(p.ownerId === me?.userId && readShared.has(p.dataStorageId ?? ""));

  const rows = useMemo(() => {
    const q = filter.trim().toLowerCase();
    const sorted = [...(products.data ?? [])].sort((a, b) => b.createdAt - a.createdAt);
    if (!q) return products.data ? sorted : undefined;
    return sorted.filter((p) =>
      [p.dataName, p.path, p.dataDescription, p.dataId].some((v) => v?.toLowerCase().includes(q)),
    );
  }, [products.data, filter]);

  const download = async (p: DataProduct) => {
    setError(null);
    setNotice(`Downloading ${p.dataName ?? p.path}…`);
    try {
      await downloadProduct(p);
      setNotice(null);
    } catch (e) {
      setNotice(null);
      setError(errorText(e));
    }
  };

  const verify = async (p: DataProduct) => {
    setError(null);
    try {
      const out = await api.post<DataProduct>(`/api/v1/data-products/${p.dataId}/verify`);
      setNotice(`Verified ${out.dataName ?? out.path}: ${out.sizeBytes ?? 0} bytes${out.checksum ? `, ${out.checksum}` : ""}.`);
      await products.reload();
    } catch (e) {
      setError(errorText(e));
    }
  };

  // tab "mine" lists only what the caller owns; elsewhere ownership is unknown, so the
  // owner-only delete is offered on "mine" and left to the server to refuse otherwise.
  const canWrite = (p: DataProduct) => tab === "mine" || tab === "all" || p.permission === "WRITE";

  return (
    <div className="stack">
      <PageHead title="Data products" sub="Registered datasets on your storages. File products can be downloaded and uploaded.">
        <button className="primary" onClick={() => setRegistering(true)}>
          Register data product
        </button>
      </PageHead>
      <Tabs
        value={tab}
        onChange={setTab}
        tabs={[
          { key: "mine", label: "Mine" },
          { key: "shared", label: "Shared with me" },
          ...(isAdmin ? [{ key: "all" as const, label: "All (admin)" }] : []),
        ]}
      />
      <Alert kind="info">{notice}</Alert>
      <Alert>{products.error || storages.error || allStorages.error || clusterConfigs.error || error}</Alert>
      <Card
        flush
        title={
          <input
            style={{ maxWidth: 320 }}
            placeholder="Filter by name, path or id"
            value={filter}
            onChange={(e) => setFilter(e.target.value)}
          />
        }
        actions={
          <button className="small" onClick={() => void products.reload()} disabled={products.loading}>
            Refresh
          </button>
        }
      >
        <Table
          rows={rows}
          rowKey={(p) => p.dataId}
          empty="No data products here."
          columns={[
            {
              header: "Name",
              cell: (p) => (
                <div>
                  <strong>{p.dataName ?? "Unnamed"}</strong>
                  {p.dataDescription && <div className="small muted">{p.dataDescription}</div>}
                </div>
              ),
            },
            { header: "ID", cell: (p) => <Id value={p.dataId} /> },
            {
              header: "Path",
              cell: (p) => (
                <div>
                  <code className="truncate" style={{ maxWidth: 320 }} title={p.path ?? ""}>
                    {p.path}
                  </code>
                  <div className="small muted">{storageLabel(p)}</div>
                </div>
              ),
            },
            { header: "Kind", cell: (p) => <span className="badge">{p.isFile ? "file" : "directory"}</span> },
            { header: "Status", cell: (p) => <StatusBadge status={p.provisionStatus} /> },
            { header: "Created", cell: (p) => <span className="small">{formatTime(p.createdAt)}</span> },
            {
              header: "",
              className: "actions",
              cell: (p) => (
                <div className="row" style={{ justifyContent: "flex-end" }}>
                  {p.isFile && (
                    <button className="small" onClick={() => void download(p)}>
                      Download
                    </button>
                  )}
                  {p.isFile && canWrite(p) && (
                    <button className="small" onClick={() => void verify(p)}>
                      Verify
                    </button>
                  )}
                  {canUpload(p) && <UploadButton product={p} onDone={() => void products.reload()} onError={setError} />}
                  {canWrite(p) && p.dataStorageType !== "HPC" && (
                    <button className="small" onClick={() => setEditing(p)}>
                      Edit
                    </button>
                  )}
                  {tab !== "shared" && (
                    <button className="small" onClick={() => setSharing(p)}>
                      Share
                    </button>
                  )}
                  {tab !== "shared" && (
                    <ConfirmButton
                      onConfirm={async () => {
                        setError(null);
                        try {
                          await api.del(`/api/v1/data-products/${p.dataId}`);
                          await products.reload();
                        } catch (e) {
                          setError(errorText(e));
                        }
                      }}
                    >
                      Delete
                    </ConfirmButton>
                  )}
                </div>
              ),
            },
          ]}
        />
      </Card>
      {registering && (
        <RegisterProduct
          storages={storages.data ?? []}
          onClose={() => {
            setRegistering(false);
            void products.reload();
          }}
          onCreated={() => {
            setRegistering(false);
            setTab("mine");
            void products.reload();
          }}
        />
      )}
      {editing && (
        <RegisterProduct
          existing={editing}
          storages={storages.data ?? []}
          onClose={() => setEditing(null)}
          onCreated={() => {
            setEditing(null);
            void products.reload();
          }}
        />
      )}
      {sharing && (
        <ShareDialog
          title={sharing.dataName || sharing.path || sharing.dataId}
          resourcePath={`/api/v1/data-products/${sharing.dataId}`}
          permissionHelp={{
            READ: "can download it and stage it as a run input.",
            WRITE: "can also overwrite its content, edit its details, and stage run outputs to it.",
          }}
          onClose={() => setSharing(null)}
        />
      )}
    </div>
  );
}

function UploadButton({
  product,
  onDone,
  onError,
}: {
  product: DataProduct;
  onDone: () => void;
  onError: (e: string | null) => void;
}) {
  const input = useRef<HTMLInputElement>(null);
  const [busy, setBusy] = useState(false);
  const [progress, setProgress] = useState<number | null>(null);
  return (
    <>
      <input
        ref={input}
        type="file"
        hidden
        onChange={async (e) => {
          const file = e.target.files?.[0];
          e.target.value = "";
          if (!file) return;
          setBusy(true);
          onError(null);
          try {
            await uploadContent(product.dataId, file, setProgress);
            onDone();
          } catch (err) {
            onError(errorText(err));
          } finally {
            setBusy(false);
            setProgress(null);
          }
        }}
      />
      <button
        className="small"
        disabled={busy}
        title={`Upload to ${product.path}`}
        onClick={() => input.current?.click()}
      >
        {busy ? `Uploading…${progress !== null && progress < 1 ? ` ${Math.floor(progress * 100)}%` : ""}` : "Upload"}
      </button>
    </>
  );
}
