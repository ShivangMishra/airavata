"use client";

import { useRouter } from "next/navigation";
import { useMemo, useState } from "react";
import {
  BatchJobConfigDraft,
  BatchJobConfigFields,
  draftFrom,
  toBatchJobConfig,
} from "@/components/BatchJobConfigFields";
import { RegisterProduct } from "@/components/RegisterProduct";
import { Alert, Card, Field, PageHead, strOrNull } from "@/components/ui";
import { api, ApiError, errorText } from "@/lib/api";
import { useDeploymentNames } from "@/lib/catalog";
import { useResource } from "@/lib/hooks";
import { useSession } from "@/lib/session";
import { myStorages } from "@/lib/storage";
import {
  isFileType,
  type BatchDeployment,
  type DataProduct,
  type InputType,
  type Process,
  type SlurmCluster,
  type SlurmClusterConfig,
  type TemplateInput,
  type TemplateOutput,
} from "@/lib/types";

// listIds splits the comma-joined product ids a FILE_LIST picker keeps.
function listIds(raw: string): string[] {
  return raw.split(",").filter((id) => id !== "");
}

// fileValue encodes a data input: a product id, or {"values": [ids]} for a FILE_LIST.
function fileValue(type: InputType | null, raw: string): string {
  return type === "FILE_LIST" ? JSON.stringify({ values: listIds(raw) }) : raw;
}

// scalarValue encodes a non-file input the way the run section expects it: a JSON
// document with a single "value". An empty box sends null, so the declared default
// applies.
function scalarValue(type: InputType | null, raw: string): string | null {
  if (raw.trim() === "") return null;
  let value: unknown = raw;
  if (type === "INTEGER" || type === "FLOAT") value = Number(raw);
  if (type === "BOOLEAN") value = raw === "true";
  return JSON.stringify({ value });
}

export default function NewProcessPage() {
  const router = useRouter();
  const { me } = useSession();
  const names = useDeploymentNames();
  const deployments = useResource(() => api.get<BatchDeployment[]>("/api/v1/slurm-deployments"));
  const configs = useResource(async () => {
    const [mine, shared] = await Promise.all([
      api.get<SlurmClusterConfig[]>("/api/v1/slurm-cluster-configs/me"),
      api.get<SlurmClusterConfig[]>("/api/v1/slurm-cluster-configs/shared-with-me"),
    ]);
    return [...mine, ...shared];
  });
  const products = useResource(async () => {
    const [mine, shared] = await Promise.all([
      api.get<DataProduct[]>("/api/v1/data-products/me"),
      api.get<DataProduct[]>("/api/v1/data-products/shared-with-me"),
    ]);
    return [...mine, ...shared];
  });
  const storages = useResource(myStorages);

  const clusters = useResource(() => api.get<SlurmCluster[]>("/api/v1/slurm-clusters"));
  const cluster = (d?: BatchDeployment) => clusters.data?.find((c) => c.slurmClusterId === d?.slurmClusterId);

  const [deploymentId, setDeploymentId] = useState("");
  const [configId, setConfigId] = useState("");
  const [baseWorkDir, setBaseWorkDir] = useState("");
  const [jobConfig, setJobConfig] = useState<BatchJobConfigDraft>(() => draftFrom(null));
  const [inputs, setInputs] = useState<Record<string, string>>({});
  const [outputs, setOutputs] = useState<Record<string, string>>({});
  const [registerFor, setRegisterFor] = useState<{ kind: "input" | "output"; id: string; isFile: boolean } | null>(
    null,
  );
  const [busy, setBusy] = useState<"create" | "launch" | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [created, setCreated] = useState<{ process: Process; payload: string } | null>(null);

  const deployment = names.deployment(deploymentId);
  const template = names.template(deployment?.templateId);
  const config = configs.data?.find((c) => c.slurmClusterConfigId === configId);
  const eligibleConfigs = useMemo(
    () =>
      // A disabled config accepts no new processes, so it is not offered.
      (configs.data ?? []).filter(
        (c) => !c.disabled && (!deployment?.slurmClusterId || c.slurmClusterId === deployment.slurmClusterId),
      ),
    [configs.data, deployment?.slurmClusterId],
  );

  // A new deployment brings its own resource defaults and declarations.
  const chooseDeployment = (id: string) => {
    setDeploymentId(id);
    setJobConfig(draftFrom(deployments.data?.find((d) => d.deploymentId === id)?.defaultBatchJobConfig));
    setInputs({});
    setOutputs({});
    setConfigId("");
  };

  const buildPayload = () => {
    if (!template) return "";
    return JSON.stringify({
      processType: "BATCH_JOB",
      batchProcess: {
        deploymentId,
        slurmClusterConfigId: configId,
        baseWorkDir: strOrNull(baseWorkDir),
        batchJobConfig: toBatchJobConfig(jobConfig),
        // An optional data input left blank is not mapped: launch stages only what is mapped.
        inputMappings: template.inputs
          .filter((i) => !isFileType(i.inputType) || i.required || (inputs[i.inputId!] ?? "") !== "")
          .map((i) => ({
            templateInputId: i.inputId,
            value: isFileType(i.inputType)
              ? fileValue(i.inputType, inputs[i.inputId!] ?? "")
              : scalarValue(i.inputType, inputs[i.inputId!] ?? ""),
          })),
        outputMappings: template.outputs
          .filter((o) => outputs[o.outputId!])
          .map((o) => ({ templateOutputId: o.outputId, value: outputs[o.outputId!] })),
      },
    });
  };
  const currentPayload = buildPayload();
  const pendingProcess = created && created.payload === currentPayload ? created.process : null;

  const submit = async (launch: boolean) => {
    if (!deployment || !template) return;
    setBusy(launch ? "launch" : "create");
    setError(null);
    try {
      // A process created on an earlier attempt whose launch failed is launched again
      // unless the form has been edited since.
      const proc =
        pendingProcess ??
        (await api.post<Process>("/api/v1/processes", JSON.parse(currentPayload)));
      setCreated({ process: proc, payload: currentPayload });
      if (launch) await api.post(`/api/v1/processes/${proc.processId}/launch`);
      router.push(`/processes/view/?id=${proc.processId}`);
    } catch (e) {
      setError(e instanceof ApiError ? e.describe() : errorText(e));
    } finally {
      setBusy(null);
    }
  };

  // A FILE_LIST input lists files; a FILE_LIST output is collected into one directory.
  const wantsFile = (kind: "input" | "output", type: string | null) =>
    type === "FILE" || (kind === "input" && type === "FILE_LIST");
  // An output overwrites its product, so launch needs WRITE on it, and WRITE on its storage
  // for the caller or the product's owner: not an anonymous storage, nor the caller's own
  // product on a storage shared with them READ-only.
  const unwritable = (p: DataProduct) => {
    const s = storages.data?.find((x) => x.dataId === p.dataStorageId);
    return !!s && (s.anonymous || (s.permission === "READ" && p.ownerId === me?.userId));
  };
  const productOptions = (kind: "input" | "output", type: string | null) =>
    (products.data ?? []).filter(
      (p) =>
        (type ? p.isFile === wantsFile(kind, type) : true) &&
        (kind === "input" || (p.permission !== "READ" && !unwritable(p))),
    );

  const productPicker = (kind: "input" | "output", id: string, type: string | null, value: string, set: (v: string) => void) => (
    <div className="row" style={{ flexWrap: "nowrap" }}>
      {kind === "input" && type === "FILE_LIST" ? (
        <select
          multiple
          value={listIds(value)}
          onChange={(e) => set(Array.from(e.target.selectedOptions, (o) => o.value).join(","))}
        >
          {productOptions(kind, type).map((p) => (
            <option key={p.dataId} value={p.dataId}>
              {p.dataName} — {p.path}
            </option>
          ))}
        </select>
      ) : (
        <select value={value} onChange={(e) => set(e.target.value)}>
          <option value="">{kind === "input" ? "Select a data product…" : "Not collected"}</option>
          {kind === "output" && type === "FILE" && <option value="TRACK_IN_PLACE">Track in place (no copy)</option>}
          {productOptions(kind, type).map((p) => (
            <option key={p.dataId} value={p.dataId}>
              {p.dataName} — {p.path}
            </option>
          ))}
        </select>
      )}
      <button type="button" className="small" onClick={() => setRegisterFor({ kind, id, isFile: wantsFile(kind, type) })}>
        New…
      </button>
    </div>
  );

  const inputField = (i: TemplateInput) => {
    const id = i.inputId!;
    const value = inputs[id] ?? "";
    const set = (v: string) => setInputs((x) => ({ ...x, [id]: v }));
    const label = `${i.displayName || i.inputName}${i.required ? " *" : ""}`;
    const hint = [i.inputType, i.inputDescription].filter(Boolean).join(" · ");
    if (isFileType(i.inputType))
      return (
        <Field key={id} label={label} hint={hint}>
          {productPicker("input", id, i.inputType, value, set)}
        </Field>
      );
    if (i.inputType === "BOOLEAN")
      return (
        <Field key={id} label={label} hint={hint}>
          <select value={value} onChange={(e) => set(e.target.value)}>
            <option value="">{i.defaultValue ? `Default (${i.defaultValue})` : "Unset"}</option>
            <option value="true">true</option>
            <option value="false">false</option>
          </select>
        </Field>
      );
    return (
      <Field key={id} label={label} hint={hint}>
        <input
          type={i.inputType === "INTEGER" || i.inputType === "FLOAT" ? "number" : "text"}
          step={i.inputType === "FLOAT" ? "any" : undefined}
          value={value}
          placeholder={i.defaultValue ? `Default: ${i.defaultValue}` : undefined}
          onChange={(e) => set(e.target.value)}
        />
      </Field>
    );
  };

  const outputField = (o: TemplateOutput) => {
    const id = o.outputId!;
    return (
      <Field
        key={id}
        label={o.displayName || o.outputName}
        hint={[o.outputType, o.outputDescription].filter(Boolean).join(" · ")}
      >
        {productPicker("output", id, o.outputType, outputs[id] ?? "", (v) => setOutputs((x) => ({ ...x, [id]: v })))}
      </Field>
    );
  };

  const inputsReady =
    template?.inputs.every((i) => {
      if (!i.required) return true;
      const v = inputs[i.inputId!] ?? "";
      if (isFileType(i.inputType)) {
        return i.inputType === "FILE_LIST" ? listIds(v).length > 0 : v.trim() !== "";
      }
      return v.trim() !== "" || (i.defaultValue !== null && i.defaultValue !== "");
    }) ?? false;

  const ready = deployment && template && configId && jobConfig.allocation.trim() && jobConfig.wallTimeMinutes && inputsReady;

  return (
    <div className="stack">
      <PageHead title="New process" sub="Pick a deployed application, fill in its inputs, and submit it to a cluster." />
      <Alert>{deployments.error || configs.error || products.error || storages.error || clusters.error}</Alert>

      <Card title="1. Application">
        <div className="form-grid">
          <Field label="Deployment">
            <select value={deploymentId} onChange={(e) => chooseDeployment(e.target.value)}>
              <option value="">Select an application…</option>
              {deployments.data?.map((d) => (
                <option key={d.deploymentId} value={d.deploymentId}>
                  {names.appName(d.deploymentId) ?? d.deploymentId}
                  {cluster(d)?.clusterName ? ` — ${cluster(d)?.clusterName}` : ""}
                </option>
              ))}
            </select>
          </Field>
          <Field
            label="Cluster config"
            hint={deployment && eligibleConfigs.length === 0 ? "you have no login on this deployment's cluster" : "the login this run submits as"}
          >
            <select value={configId} onChange={(e) => setConfigId(e.target.value)} disabled={!deployment}>
              <option value="">Select…</option>
              {eligibleConfigs.map((c) => (
                <option key={c.slurmClusterConfigId} value={c.slurmClusterConfigId}>
                  {c.name || c.slurmCluster?.clusterName} — {c.loginUser}
                </option>
              ))}
            </select>
          </Field>
          <Field label="Base work directory" hint={config ? `defaults to ${config.workRoot}` : "optional"}>
            <input
              value={baseWorkDir}
              onChange={(e) => setBaseWorkDir(e.target.value)}
              placeholder={config?.workRoot}
            />
          </Field>
        </div>
        {template?.templateDescription && <p className="muted small">{template.templateDescription}</p>}
      </Card>

      {template && (
        <>
          <Card title="2. Inputs">
            {template.inputs.length === 0 ? (
              <span className="muted">This application takes no inputs.</span>
            ) : (
              <div className="form-grid">{template.inputs.map(inputField)}</div>
            )}
          </Card>
          <Card title="3. Outputs">
            {template.outputs.length === 0 ? (
              <span className="muted">This application declares no outputs.</span>
            ) : (
              <div className="form">
                <span className="small muted">
                  Choose the data product each output is copied to after the job finishes, or track a file in place to
                  register it as a data product where the job writes it.
                </span>
                <div className="form-grid">{template.outputs.map(outputField)}</div>
              </div>
            )}
          </Card>
          <Card title="4. Resources">
            <BatchJobConfigFields
              value={jobConfig}
              onChange={setJobConfig}
              partitions={cluster(deployment)?.partitions.map((p) => p.name)}
              discover={{
                configId: configId || null,
                hint: "Choose a cluster config above to discover the allocations it may charge.",
              }}
            />
          </Card>
        </>
      )}

      {pendingProcess && (
        <Alert kind="warn">
          Process <code>{pendingProcess.processId}</code> was created but not launched. Launch it again below, edit the form to create a new one, or open it from
          the processes list.
        </Alert>
      )}
      <Alert>{error}</Alert>
      <div className="row">
        <button className="primary" disabled={!ready || !!busy} onClick={() => void submit(true)}>
          {busy === "launch" ? "Launching…" : pendingProcess ? "Launch" : "Create and launch"}
        </button>
        {!pendingProcess && (
          <button disabled={!ready || !!busy} onClick={() => void submit(false)}>
            {busy === "create" ? "Creating…" : "Create only"}
          </button>
        )}
      </div>

      {registerFor && (
        <RegisterProduct
          storages={storages.data ?? []}
          isFile={registerFor.isFile}
          onClose={() => {
            setRegisterFor(null);
            void products.reload();
          }}
          onCreated={(p) => {
            const target = registerFor;
            setRegisterFor(null);
            void products.reload().then(() => {
              const list = template?.inputs.find((i) => i.inputId === target.id)?.inputType === "FILE_LIST";
              if (target.kind === "input")
                setInputs((x) => ({ ...x, [target.id]: list ? [...listIds(x[target.id] ?? ""), p.dataId].join(",") : p.dataId }));
              else setOutputs((x) => ({ ...x, [target.id]: p.dataId }));
            });
          }}
        />
      )}
    </div>
  );
}
