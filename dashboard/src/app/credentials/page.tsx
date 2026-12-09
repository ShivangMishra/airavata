"use client";

import { useState } from "react";
import { CreateCredential } from "@/components/CreateCredential";
import { Alert, Card, ConfirmButton, Field, formatTime, Id, Modal, PageHead, Table } from "@/components/ui";
import { api, errorText } from "@/lib/api";
import { useAction, useResource } from "@/lib/hooks";
import type { Credential, SSHCredential } from "@/lib/types";

export default function CredentialsPage() {
  const creds = useResource(() => api.get<SSHCredential[]>("/api/v1/ssh-credentials"));
  const cloud = useResource(() => api.get<Credential[]>("/api/v1/credentials"));
  const [creating, setCreating] = useState(false);
  const [creatingCloud, setCreatingCloud] = useState(false);
  const [editing, setEditing] = useState<SSHCredential | null>(null);
  const [editingCloud, setEditingCloud] = useState<Credential | null>(null);
  const [error, setError] = useState<string | null>(null);

  return (
    <div className="stack">
      <PageHead
        title="Credentials"
        sub="SSH keypairs that cluster configs and SCP storages log in with, and access keys that S3 storages present. Secrets are write-only."
      >
        <button onClick={() => setCreatingCloud(true)}>Add access key</button>
        <button className="primary" onClick={() => setCreating(true)}>
          Register SSH key
        </button>
      </PageHead>
      <Alert>{creds.error || cloud.error || error}</Alert>
      <Card title="SSH credentials" flush>
        <Table
          rows={creds.data}
          rowKey={(c) => c.sshCredentialId}
          empty="No credentials registered yet."
          columns={[
            { header: "Name", cell: (c) => <strong>{c.sshCredentialName}</strong> },
            { header: "ID", cell: (c) => <Id value={c.sshCredentialId} /> },
            {
              header: "Public key",
              cell: (c) => (
                <code className="truncate" style={{ maxWidth: 360 }} title={c.publicKey}>
                  {c.publicKey}
                </code>
              ),
            },
            {
              header: "Login",
              cell: (c) =>
                c.fullInteractive ? <span className="badge warn">key + interactive</span> : <span className="badge">key</span>,
            },
            {
              header: "",
              className: "actions",
              cell: (c) => (
                <div className="row" style={{ justifyContent: "flex-end" }}>
                  <button className="small" onClick={() => setEditing(c)}>
                    Edit
                  </button>
                  <ConfirmButton
                    onConfirm={async () => {
                      setError(null);
                      try {
                        await api.del(`/api/v1/ssh-credentials/${c.sshCredentialId}`);
                        await creds.reload();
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
      <Card title="Storage access keys" flush>
        <Table
          rows={cloud.data}
          rowKey={(c) => c.credentialId}
          empty="No access keys registered yet."
          columns={[
            { header: "Name", cell: (c) => <strong>{c.credentialName}</strong> },
            { header: "ID", cell: (c) => <Id value={c.credentialId} /> },
            { header: "Kind", cell: (c) => <span className="badge">{c.kind}</span> },
            {
              header: "Identifies as",
              cell: (c) => <code className="small">{Object.entries(c.public).map(([k, v]) => `${k}: ${v}`).join(", ")}</code>,
            },
            { header: "Expires", cell: (c) => <span className="small">{c.expiresAt ? formatTime(c.expiresAt) : "—"}</span> },
            {
              header: "",
              className: "actions",
              cell: (c) => (
                <div className="row" style={{ justifyContent: "flex-end" }}>
                  {c.kind === "AWS_ACCESS_KEY" && (
                    <button className="small" onClick={() => setEditingCloud(c)}>
                      Edit
                    </button>
                  )}
                  <ConfirmButton
                    onConfirm={async () => {
                      setError(null);
                      try {
                        await api.del(`/api/v1/credentials/${c.credentialId}`);
                        await cloud.reload();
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
      {creatingCloud && (
        <CreateAccessKey
          onClose={() => setCreatingCloud(false)}
          onCreated={() => {
            setCreatingCloud(false);
            void cloud.reload();
          }}
        />
      )}
      {editingCloud && (
        <CreateAccessKey
          existing={editingCloud}
          onClose={() => setEditingCloud(null)}
          onCreated={() => {
            setEditingCloud(null);
            void cloud.reload();
          }}
        />
      )}
      {editing && (
        <CreateCredential
          existing={editing}
          onClose={() => setEditing(null)}
          onCreated={() => {
            setEditing(null);
            void creds.reload();
          }}
        />
      )}
      {creating && (
        <CreateCredential
          onClose={() => setCreating(false)}
          onCreated={() => {
            setCreating(false);
            void creds.reload();
          }}
        />
      )}
    </div>
  );
}

// CreateAccessKey adds an S3 access key, or edits one: on edit, a blank key keeps the
// stored secret, and a filled one replaces it whole (rotating it).
function CreateAccessKey({
  existing,
  onClose,
  onCreated,
}: {
  existing?: Credential;
  onClose: () => void;
  onCreated: () => void;
}) {
  const [f, setF] = useState({ credentialName: existing?.credentialName ?? "", accessKeyId: "", secretAccessKey: "", sessionToken: "" });
  const set = (patch: Partial<typeof f>) => setF((x) => ({ ...x, ...patch }));
  const rotating = !existing || !!(f.accessKeyId || f.secretAccessKey || f.sessionToken);
  const save = useAction(async () => {
    const body = {
      credentialName: f.credentialName,
      kind: "AWS_ACCESS_KEY",
      secret: rotating
        ? { accessKeyId: f.accessKeyId, secretAccessKey: f.secretAccessKey, sessionToken: f.sessionToken || undefined }
        : undefined,
    };
    if (existing) await api.put<Credential>(`/api/v1/credentials/${existing.credentialId}`, body);
    else await api.post<Credential>("/api/v1/credentials", body);
    onCreated();
  });

  return (
    <Modal
      title={existing ? `Edit ${existing.credentialName}` : "Add S3 access key"}
      onClose={onClose}
      footer={
        <>
          <button onClick={onClose}>Cancel</button>
          <button className="primary" disabled={save.busy} onClick={() => void save.run()}>
            {save.busy ? "Saving…" : existing ? "Save" : "Add"}
          </button>
        </>
      }
    >
      <div className="form">
        <Field label="Name">
          <input value={f.credentialName} onChange={(e) => set({ credentialName: e.target.value })} />
        </Field>
        {existing && (
          <p className="small muted">
            Leave the key fields blank to keep the stored key ({Object.values(existing.public).join(", ")}), or fill them
            all to replace it; every storage presenting it uses the new one.
          </p>
        )}
        <Field label="Access key ID">
          <input value={f.accessKeyId} onChange={(e) => set({ accessKeyId: e.target.value })} autoComplete="off" />
        </Field>
        <Field label="Secret access key">
          <input
            type="password"
            autoComplete="new-password"
            value={f.secretAccessKey}
            onChange={(e) => set({ secretAccessKey: e.target.value })}
          />
        </Field>
        <Field label="Session token" hint="optional; temporary keys only">
          <input
            type="password"
            autoComplete="new-password"
            value={f.sessionToken}
            onChange={(e) => set({ sessionToken: e.target.value })}
          />
        </Field>
        <p className="small muted">
          Works with AWS and S3-compatible servers. Give the key only the bucket and prefix you mean to share; the secret is
          never shown again.
        </p>
        <Alert>{save.error}</Alert>
      </div>
    </Modal>
  );
}
