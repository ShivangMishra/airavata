"use client";

import { useState } from "react";
import { BrowseStorage } from "@/components/BrowseStorage";
import { ShareDialog } from "@/components/ShareDialog";
import { Alert, Card, ConfirmButton, Field, Id, Modal, numOrNull, PageHead, Table } from "@/components/ui";
import { api, errorText, tryGet } from "@/lib/api";
import { useAction, useResource } from "@/lib/hooks";
import { useSession } from "@/lib/session";
import { storageLocation } from "@/lib/storage";
import type { Credential, DataStorage, SSHCredential, StorageKind, StorageVerifyResult } from "@/lib/types";

export default function StoragesPage() {
  const { isAdmin } = useSession();
  const mine = useResource(() => api.get<DataStorage[]>("/api/v1/data-storages/me"));
  const shared = useResource(() => api.get<DataStorage[]>("/api/v1/data-storages/shared-with-me"));
  const all = useResource(() => (isAdmin ? tryGet<DataStorage[]>("/api/v1/data-storages") : Promise.resolve(null)), [isAdmin]);
  const [creating, setCreating] = useState(false);
  const [editing, setEditing] = useState<{ storage: DataStorage; owner: boolean } | null>(null);
  const [sharing, setSharing] = useState<DataStorage | null>(null);
  const [browsing, setBrowsing] = useState<DataStorage | null>(null);
  const [checks, setChecks] = useState<Record<string, StorageVerifyResult | "busy">>({});
  const [error, setError] = useState<string | null>(null);

  const verify = async (s: DataStorage) => {
    setError(null);
    setChecks((c) => ({ ...c, [s.dataId]: "busy" }));
    try {
      const result = await api.post<StorageVerifyResult>(`/api/v1/data-storages/${s.dataId}/verify`);
      setChecks((c) => ({ ...c, [s.dataId]: result }));
    } catch (e) {
      setChecks((c) => {
        const { [s.dataId]: _, ...rest } = c;
        return rest;
      });
      setError(errorText(e));
    }
  };

  const base = [
    { header: "Name", cell: (s: DataStorage) => <strong>{s.dataName || "Unnamed"}</strong> },
    { header: "ID", cell: (s: DataStorage) => <Id value={s.dataId} /> },
    { header: "Kind", cell: (s: DataStorage) => <span className="badge">{s.kind}</span> },
    { header: "Location", cell: (s: DataStorage) => <code className="truncate" style={{ maxWidth: 320 }}>{storageLocation(s)}</code> },
    {
      header: "Credential",
      cell: (s: DataStorage) =>
        s.anonymous ? (
          <span className="badge">public</span>
        ) : (
          (s.sshCredential?.sshCredentialName ?? s.credential?.credentialName ?? <Id value={s.sshCredentialId ?? s.credentialId} />)
        ),
    },
    { header: "Check", cell: (s: DataStorage) => <CheckResult result={checks[s.dataId]} /> },
  ];
  const browse = (s: DataStorage) => (
    <button className="small" onClick={() => setBrowsing(s)}>
      Browse
    </button>
  );

  return (
    <div className="stack">
      <PageHead title="Data storages" sub="SCP hosts and S3 buckets that data products live on and that runs stage data through.">
        <button className="primary" onClick={() => setCreating(true)}>
          Add storage
        </button>
      </PageHead>
      <Alert>{mine.error || shared.error || all.error || error}</Alert>
      <Card title="My storages" flush>
        <Table
          rows={mine.data}
          rowKey={(s) => s.dataId}
          empty="No storages yet."
          columns={[
            ...base,
            {
              header: "",
              className: "actions",
              cell: (s) => (
                <div className="row" style={{ justifyContent: "flex-end" }}>
                  <button className="small" disabled={checks[s.dataId] === "busy"} onClick={() => void verify(s)}>
                    Check
                  </button>
                  {browse(s)}
                  <button className="small" onClick={() => setEditing({ storage: s, owner: true })}>
                    Edit
                  </button>
                  <button className="small" onClick={() => setSharing(s)}>
                    Share
                  </button>
                  <ConfirmButton
                    onConfirm={async () => {
                      setError(null);
                      try {
                        await api.del(`/api/v1/data-storages/${s.dataId}`);
                        await mine.reload();
                      } catch (e) {
                        setError(errorText(e));
                      }
                    }}
                  >
                    Delete
                  </ConfirmButton>
                </div>
              ),
            },
          ]}
        />
      </Card>
      <Card title="Shared with me" flush>
        <Table
          rows={shared.data}
          rowKey={(s) => s.dataId}
          empty="Nothing shared with you."
          columns={[
            ...base,
            { header: "Permission", cell: (s) => <span className="badge">{s.permission ?? "READ"}</span> },
            {
              header: "",
              className: "actions",
              cell: (s) => (
                <div className="row" style={{ justifyContent: "flex-end" }}>
                  {s.permission === "WRITE" && (
                    <button className="small" disabled={checks[s.dataId] === "busy"} onClick={() => void verify(s)}>
                      Check
                    </button>
                  )}
                  {browse(s)}
                  {s.permission === "WRITE" && (
                    <button className="small" onClick={() => setEditing({ storage: s, owner: false })}>
                      Edit
                    </button>
                  )}
                </div>
              ),
            },
          ]}
        />
      </Card>
      {all.data && (
        <Card title="All storages (admin)" flush>
          <Table
            rows={all.data}
            rowKey={(s) => s.dataId}
            empty="No storages."
            columns={[...base, { header: "Owner", cell: (s) => <code>{s.ownerId}</code> }]}
          />
        </Card>
      )}
      {creating && (
        <StorageForm
          onClose={() => setCreating(false)}
          onSaved={(s) => {
            setCreating(false);
            void mine.reload();
            void all.reload();
            if (s.kind !== "SCP") void verify(s);
          }}
        />
      )}
      {editing && (
        <StorageForm
          existing={editing.storage}
          owner={editing.owner}
          onClose={() => setEditing(null)}
          onSaved={() => {
            setEditing(null);
            setChecks(({ [editing.storage.dataId]: _, ...rest }) => rest);
            void mine.reload();
            void shared.reload();
            void all.reload();
          }}
        />
      )}
      {sharing && (
        <ShareDialog
          title={sharing.dataName || storageLocation(sharing)}
          resourcePath={`/api/v1/data-storages/${sharing.dataId}`}
          permissionHelp={{
            READ: "can browse it, register data products on it and stage run inputs from it, through your credential.",
            WRITE: "can also stage run outputs to it, check it and rename it; on an SCP host, also change its login.",
          }}
          onClose={() => setSharing(null)}
        />
      )}
      {browsing && (
        <BrowseStorage
          storageId={browsing.dataId}
          title={browsing.dataName ?? "storage"}
          location={storageLocation(browsing)}
          onClose={() => setBrowsing(null)}
        />
      )}
    </div>
  );
}

function CheckResult({ result }: { result: StorageVerifyResult | "busy" | undefined }) {
  if (!result) return <span className="small muted">—</span>;
  if (result === "busy") return <span className="small muted">Checking…</span>;
  if (!result.ok) {
    return (
      <span className="badge danger" title={result.error?.message}>
        {result.error?.class ?? "FAILED"}
      </span>
    );
  }
  const title =
    result.signedReads && result.uploadPlans
      ? "Clients can download and upload directly"
      : result.signedReads
        ? "Clients can download directly; uploads are not possible with this storage's credential"
        : "Transfers go through Airavata";
  return (
    <span className="badge ok" title={title}>
      {result.signedReads ? "OK · direct" : "OK"}
    </span>
  );
}

// StorageForm adds a storage, or edits an existing one. Its kind is fixed once added, and
// on a kind with generic credentials only the owner may change config or credential.
function StorageForm({
  existing,
  owner = true,
  onClose,
  onSaved,
}: {
  existing?: DataStorage;
  owner?: boolean;
  onClose: () => void;
  onSaved: (s: DataStorage) => void;
}) {
  const kinds = useResource(() => api.get<StorageKind[]>("/api/v1/data-storages/kinds"));
  const sshCreds = useResource(() => api.get<SSHCredential[]>("/api/v1/ssh-credentials"));
  const creds = useResource(() => api.get<Credential[]>("/api/v1/credentials"));
  const [kind, setKind] = useState(existing?.kind ?? "S3");
  const [f, setF] = useState(() => {
    const c = existing?.config ?? {};
    const str = (k: string) => (typeof c[k] === "string" ? (c[k] as string) : "");
    const sse = c.sse && typeof c.sse === "object" ? (c.sse as Record<string, unknown>) : undefined;
    return {
      dataName: existing?.dataName ?? "",
      host: str("host"),
      port: typeof c.port === "number" ? String(c.port) : "22",
      loginUser: str("loginUser"),
      rootPath: str("rootPath"),
      bucket: str("bucket"),
      region: str("region"),
      prefix: str("prefix"),
      endpoint: str("endpoint"),
      forcePathStyle: c.forcePathStyle === true,
      caBundle: str("caBundle"),
      sseMode: typeof sse?.mode === "string" ? sse.mode : "",
      sseKmsKeyId: typeof sse?.kmsKeyId === "string" ? sse.kmsKeyId : "",
      requesterPays: c.requesterPays === true,
      credentialId: existing?.sshCredentialId ?? existing?.credentialId ?? "",
      anonymous: existing?.anonymous ?? false,
    };
  });
  const set = (patch: Partial<typeof f>) => setF((x) => ({ ...x, ...patch }));
  const info = kinds.data?.find((k) => k.kind === kind);
  const ssh = info ? info.usesSshCredential : kind === "SCP";
  const usable = ssh
    ? (sshCreds.data ?? []).map((c) => ({ id: c.sshCredentialId, name: c.sshCredentialName }))
    : (creds.data ?? [])
        .filter((c) => info?.credentialKinds.includes(c.kind) ?? true)
        .map((c) => ({ id: c.credentialId, name: `${c.credentialName} (${Object.values(c.public).join(", ")})` }));
  // A grantee editing a shared storage does not own its credential, so it is offered as is.
  const current = existing?.sshCredentialId ?? existing?.credentialId;
  if (current && !usable.some((c) => c.id === current)) {
    const name = existing?.sshCredential?.sshCredentialName ?? existing?.credential?.credentialName ?? current;
    usable.unshift({ id: current, name: `${name} (current)` });
  }
  // Only the name of a shared S3 storage may change; the server refuses the rest.
  const nameOnly = !!existing && !owner && !ssh;

  const save = useAction(async () => {
    const sse = f.sseMode
      ? {
          mode: f.sseMode,
          kmsKeyId:
            (f.sseMode === "aws:kms" || f.sseMode === "aws:kms:dsse") && f.sseKmsKeyId.trim()
              ? f.sseKmsKeyId.trim()
              : undefined,
        }
      : undefined;
    // A rename sends the stored config back untouched, so the server sees no re-point.
    const config: Record<string, unknown> =
      nameOnly && existing?.config
        ? existing.config
        : kind === "S3"
        ? {
            bucket: f.bucket,
            region: f.region || undefined,
            prefix: f.prefix || undefined,
            endpoint: f.endpoint || undefined,
            forcePathStyle: f.forcePathStyle || undefined,
            caBundle: f.caBundle.trim() ? f.caBundle : undefined,
            sse,
            requesterPays: f.requesterPays || undefined,
          }
        : {
            host: f.host,
            port: numOrNull(f.port) ?? undefined,
            loginUser: f.loginUser,
            rootPath: f.rootPath || undefined,
          };
    const auth = ssh
      ? { sshCredentialId: f.credentialId || null }
      : f.anonymous
        ? { anonymous: true }
        : { credentialId: f.credentialId || null };
    const body = { dataName: f.dataName, kind, config, ...auth };
    onSaved(
      existing
        ? await api.put<DataStorage>(`/api/v1/data-storages/${existing.dataId}`, body)
        : await api.post<DataStorage>("/api/v1/data-storages", body),
    );
  });

  return (
    <Modal
      title={existing ? `Edit ${existing.dataName || "storage"}` : "Add data storage"}
      onClose={onClose}
      footer={
        <>
          <button onClick={onClose}>Cancel</button>
          <button className="primary" disabled={save.busy} onClick={() => void save.run()}>
            {save.busy ? "Saving…" : existing ? "Save" : "Add storage"}
          </button>
        </>
      }
    >
      <div className="form">
        <div className="form-grid">
          <Field label="Name">
            <input value={f.dataName} onChange={(e) => set({ dataName: e.target.value })} />
          </Field>
          <Field label="Kind">
            <select
              value={kind}
              disabled={!!existing}
              onChange={(e) => {
                setKind(e.target.value);
                set({ credentialId: "", anonymous: false });
              }}
            >
              {(kinds.data ?? [{ kind: "S3" }, { kind: "SCP" }]).map((k) => (
                <option key={k.kind} value={k.kind}>
                  {k.kind === "S3" ? "S3 bucket" : k.kind === "SCP" ? "SCP host" : k.kind}
                </option>
              ))}
            </select>
          </Field>
        </div>
        {nameOnly && <p className="small muted">Only the owner can change where this storage points or its credential.</p>}
        <fieldset disabled={nameOnly} style={{ border: 0, padding: 0, margin: 0, minWidth: 0 }} className="form">
          {kind === "S3" ? (
            <>
              <div className="form-grid">
                <Field label="Bucket">
                  <input value={f.bucket} onChange={(e) => set({ bucket: e.target.value })} placeholder="lab-data" />
                </Field>
                <Field label="Region" hint="required for AWS">
                  <input value={f.region} onChange={(e) => set({ region: e.target.value })} placeholder="us-east-1" />
                </Field>
                <Field label="Prefix" hint="optional; confines every path">
                  <input value={f.prefix} onChange={(e) => set({ prefix: e.target.value })} placeholder="sequencing/" />
                </Field>
              </div>
              <Field label="Endpoint" hint="only for S3-compatible servers (Ceph, MinIO, R2, OSN…)">
                <input value={f.endpoint} onChange={(e) => set({ endpoint: e.target.value })} placeholder="https://s3.example.edu" />
              </Field>
              <label className="check">
                <input type="checkbox" checked={f.forcePathStyle} onChange={(e) => set({ forcePathStyle: e.target.checked })} />
                Path-style addressing (most S3-compatible servers need it)
              </label>
              <label className="check">
                <input type="checkbox" checked={f.requesterPays} onChange={(e) => set({ requesterPays: e.target.checked })} />
                Requester pays
              </label>
              <div className="form-grid">
                <Field label="Server-side encryption" hint="optional">
                  <select value={f.sseMode} onChange={(e) => set({ sseMode: e.target.value })}>
                    <option value="">None</option>
                    <option value="AES256">AES256</option>
                    <option value="aws:kms">aws:kms</option>
                    <option value="aws:kms:dsse">aws:kms:dsse</option>
                  </select>
                </Field>
                {(f.sseMode === "aws:kms" || f.sseMode === "aws:kms:dsse") && (
                  <Field label="KMS key ID" hint="optional; uses AWS-managed key if blank">
                    <input value={f.sseKmsKeyId} onChange={(e) => set({ sseKmsKeyId: e.target.value })} />
                  </Field>
                )}
              </div>
              <Field label="CA bundle (PEM)" hint="optional; additional trusted root certificates">
                <textarea
                  rows={3}
                  value={f.caBundle}
                  onChange={(e) => set({ caBundle: e.target.value })}
                  placeholder="-----BEGIN CERTIFICATE-----"
                />
              </Field>
            </>
          ) : (
            <div className="form-grid">
              <Field label="Host name">
                <input value={f.host} onChange={(e) => set({ host: e.target.value })} placeholder="data.lab.edu" />
              </Field>
              <Field label="Port">
                <input type="number" value={f.port} onChange={(e) => set({ port: e.target.value })} />
              </Field>
              <Field label="Login user">
                <input value={f.loginUser} onChange={(e) => set({ loginUser: e.target.value })} />
              </Field>
              <Field label="Root path" hint="optional">
                <input value={f.rootPath} onChange={(e) => set({ rootPath: e.target.value })} placeholder="/data/lab" />
              </Field>
            </div>
          )}
          {!ssh && (
            <label className="check">
              <input type="checkbox" checked={f.anonymous} onChange={(e) => set({ anonymous: e.target.checked })} />
              Public bucket — read without a credential
            </label>
          )}
          {!f.anonymous && (
            <Field
              label={ssh ? "SSH credential" : "Credential"}
              hint={usable.length === 0 ? `register one on the ${ssh ? "SSH credentials" : "Credentials"} page first` : undefined}
            >
              <select value={f.credentialId} onChange={(e) => set({ credentialId: e.target.value })}>
                <option value="">Select a credential…</option>
                {usable.map((c) => (
                  <option key={c.id} value={c.id}>
                    {c.name}
                  </option>
                ))}
              </select>
            </Field>
          )}
        </fieldset>
        <Alert>{save.error || kinds.error || creds.error || sshCreds.error}</Alert>
      </div>
    </Modal>
  );
}
