"use client";

import { useRef, useState } from "react";
import { api, errorText } from "@/lib/api";
import { useAction } from "@/lib/hooks";
import { storageLocation } from "@/lib/storage";
import { uploadContent } from "@/lib/upload";
import type { DataProduct, DataStorage } from "@/lib/types";
import { Alert, Field, Modal, strOrNull } from "./ui";

// RegisterProduct records a dataset's location on a storage, or edits an existing
// product's metadata.
export function RegisterProduct({
  storages,
  existing,
  onClose,
  onCreated,
  isFile,
}: {
  storages: DataStorage[];
  existing?: DataProduct;
  onClose: () => void;
  onCreated: (p: DataProduct) => void;
  isFile?: boolean;
}) {
  const [f, setF] = useState({
    dataName: existing?.dataName ?? "",
    dataDescription: existing?.dataDescription ?? "",
    path: existing?.path ?? "",
    dataStorageId: existing?.dataStorageId ?? "",
    isFile: existing?.isFile ?? isFile ?? true,
  });
  const [file, setFile] = useState<File | null>(null);
  const set = (patch: Partial<typeof f>) => setF((x) => ({ ...x, ...patch }));
  const selected = storages.find((s) => s.dataId === f.dataStorageId);
  // The registrant owns the product, so uploading needs WRITE on the storage itself.
  const writable = !selected?.anonymous && selected?.permission !== "READ";
  // Kept across attempts, so retrying after a failed upload does not register the
  // product a second time; fields edited since are saved onto it instead.
  const created = useRef<{ product: DataProduct; body: string } | null>(null);
  const save = useAction(async () => {
    const payload = { ...f, dataDescription: strOrNull(f.dataDescription) };
    if (existing) {
      onCreated(await api.put<DataProduct>(`/api/v1/data-products/${existing.dataId}`, payload));
      return;
    }
    const body = JSON.stringify(payload);
    if (!created.current) {
      created.current = { product: await api.post<DataProduct>("/api/v1/data-products", JSON.parse(body)), body };
    } else if (created.current.body !== body) {
      const id = created.current.product.dataId;
      created.current = { product: await api.put<DataProduct>(`/api/v1/data-products/${id}`, JSON.parse(body)), body };
    }
    if (file && f.isFile && writable) {
      try {
        await uploadContent(created.current.product.dataId, file);
      } catch (e) {
        throw new Error(
          `Registered "${created.current.product.dataName}", but its upload failed: ${errorText(e)}. ` +
            "Correct the fields and register again to retry, or cancel to keep it without content.",
        );
      }
    }
    onCreated(created.current.product);
  });

  return (
    <Modal
      title={existing ? `Edit ${existing.dataName || "data product"}` : "Register data product"}
      onClose={onClose}
      footer={
        <>
          <button onClick={onClose}>Cancel</button>
          <button className="primary" disabled={save.busy} onClick={() => void save.run()}>
            {save.busy ? (existing ? "Saving…" : file ? "Registering and uploading…" : "Registering…") : existing ? "Save" : "Register"}
          </button>
        </>
      }
    >
      <div className="form">
        <Field label="Name">
          <input value={f.dataName} onChange={(e) => set({ dataName: e.target.value })} />
        </Field>
        <Field
          label="Storage"
          hint={
            storages.length === 0
              ? "add a storage first"
              : selected?.anonymous
                ? "anonymous access is read-only: content cannot be uploaded"
                : selected?.permission === "READ"
                  ? "shared with you read-only: you can register files to read, not upload"
                  : undefined
          }
        >
          <select value={f.dataStorageId} onChange={(e) => set({ dataStorageId: e.target.value })}>
            <option value="">Select a storage…</option>
            {storages.map((s) => (
              <option key={s.dataId} value={s.dataId}>
                {s.dataName} ({storageLocation(s)})
              </option>
            ))}
          </select>
        </Field>
        <Field
          label="Path on the storage"
          hint={
            selected?.kind === "S3"
              ? "a key relative to the storage's prefix, ending in / for a directory"
              : selected?.config?.rootPath
                ? "relative to the storage's root path"
                : undefined
          }
        >
          <input
            value={f.path}
            onChange={(e) => set({ path: e.target.value })}
            placeholder={selected?.kind === "S3" || selected?.config?.rootPath ? "runs/input.fasta" : "/data/input.fasta"}
          />
        </Field>
        <div className="row">
          <label className="check">
            <input type="radio" checked={f.isFile} onChange={() => set({ isFile: true })} /> File
          </label>
          <label className="check">
            <input type="radio" checked={!f.isFile} onChange={() => set({ isFile: false })} /> Directory
          </label>
        </div>
        <Field label="Description" hint="optional">
          <input value={f.dataDescription} onChange={(e) => set({ dataDescription: e.target.value })} />
        </Field>
        {!existing && f.isFile && writable && (
          <Field label="Upload content now" hint="optional; otherwise the path is only recorded">
            <input type="file" onChange={(e) => setFile(e.target.files?.[0] ?? null)} />
          </Field>
        )}
        <Alert>{save.error}</Alert>
      </div>
    </Modal>
  );
}
