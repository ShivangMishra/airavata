-- Storage unification, expand step (DS-1). A storage gains a kind, a typed JSON config
-- and a generic credential, so object stores share the table, routes and sharing type
-- of SCP storages. Nothing is renamed or dropped: the table keeps its name and the SSH
-- columns stay written, so the previous release keeps working. Every new NOT NULL
-- column has a default for the rows that release inserts. The CHECK says only what has
-- always held (at most one credential); "exactly one" per kind is the service's rule.
--
-- data_products.data_storage_id names a cluster config for HPC rows. compute_config_id
-- gets that id with its own foreign key; data_storage_id keeps carrying it until the
-- next release, which nulls it and adds the storage foreign key.

ALTER TABLE "scp_data_storages" ADD "kind" varchar(32) NOT NULL DEFAULT 'SCP';

ALTER TABLE "scp_data_storages" ADD "config" text;

ALTER TABLE "scp_data_storages" ADD "credential_id" varchar(36);

ALTER TABLE "scp_data_storages" ADD "anonymous" boolean NOT NULL DEFAULT false;

ALTER TABLE "scp_data_storages" ADD "created_at" bigint NOT NULL DEFAULT 0;

ALTER TABLE "scp_data_storages" ADD "updated_at" bigint NOT NULL DEFAULT 0;

ALTER TABLE "scp_data_storages" ADD CONSTRAINT "fk_scp_data_storages_credential" FOREIGN KEY ("credential_id") REFERENCES "credentials"("credential_id") ON DELETE RESTRICT ON UPDATE CASCADE;

ALTER TABLE "scp_data_storages" ADD CONSTRAINT "chk_scp_data_storages_one_credential" CHECK ((CASE WHEN ssh_credential_id IS NULL THEN 0 ELSE 1 END) + (CASE WHEN credential_id IS NULL THEN 0 ELSE 1 END) + (CASE WHEN anonymous THEN 1 ELSE 0 END) <= 1);

CREATE INDEX IF NOT EXISTS "idx_scp_data_storages_credential_id" ON "scp_data_storages" ("credential_id");

ALTER TABLE "data_products" ADD "compute_config_id" varchar(36);

ALTER TABLE "data_products" ADD CONSTRAINT "fk_data_products_compute_config" FOREIGN KEY ("compute_config_id") REFERENCES "slurm_cluster_configs"("slurm_cluster_config_id") ON DELETE RESTRICT ON UPDATE CASCADE;

ALTER TABLE "data_products" ADD CONSTRAINT "chk_data_products_compute_config" CHECK (compute_config_id IS NULL OR (data_storage_type = 'HPC' AND data_storage_id = compute_config_id));

CREATE INDEX IF NOT EXISTS "idx_data_products_compute_config_id" ON "data_products" ("compute_config_id");

-- Every existing storage is SCP; its config mirrors the SSH columns.
UPDATE "scp_data_storages" SET "config" = jsonb_strip_nulls(jsonb_build_object(
    'host', "host_name", 'port', "port", 'loginUser', "login_user"))::text
  WHERE "config" IS NULL;

-- HPC products whose cluster config still exists; an orphan keeps only data_storage_id.
UPDATE "data_products" SET "compute_config_id" = "data_storage_id"
  WHERE "data_storage_type" = 'HPC' AND "compute_config_id" IS NULL
    AND "data_storage_id" IN (SELECT "slurm_cluster_config_id" FROM "slurm_cluster_configs");

