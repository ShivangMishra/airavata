-- The staging model for the storage SPI (expand step). A staging task now names one
-- product, one storage and one strategy, with the run's work area as its other side;
-- data_staging_objects records each object a transfer verified, so a retry can skip it
-- from a listing alone. Data products gain what the server last verified about them.
--
-- Everything is added: the six source/destination columns stay and are still written,
-- so the previous release keeps executing tasks. Rows it writes during a rollback lack
-- the new columns and are read through their old shape. Both new foreign keys are
-- SET NULL: a task is history, and must not stop a product or storage being deleted.

ALTER TABLE "data_products" ADD "size_bytes" bigint;

ALTER TABLE "data_products" ADD "checksum" varchar(128);

ALTER TABLE "data_products" ADD "version_id" varchar(255);

ALTER TABLE "data_products" ADD "verified_at" bigint;

ALTER TABLE "data_staging_tasks" ADD "direction" varchar(16);

ALTER TABLE "data_staging_tasks" ADD "mapping_id" varchar(36);

ALTER TABLE "data_staging_tasks" ADD "data_product_id" varchar(36);

ALTER TABLE "data_staging_tasks" ADD "data_storage_id" varchar(36);

ALTER TABLE "data_staging_tasks" ADD "storage_uri" text;

ALTER TABLE "data_staging_tasks" ADD "storage_path" text;

ALTER TABLE "data_staging_tasks" ADD "compute_path" text;

ALTER TABLE "data_staging_tasks" ADD "is_directory" boolean NOT NULL DEFAULT false;

ALTER TABLE "data_staging_tasks" ADD "strategy" varchar(32);

ALTER TABLE "data_staging_tasks" ADD "relay_mode" varchar(16);

ALTER TABLE "data_staging_tasks" ADD "bytes_total" bigint;

ALTER TABLE "data_staging_tasks" ADD "bytes_done" bigint;

ALTER TABLE "data_staging_tasks" ADD "objects_total" bigint;

ALTER TABLE "data_staging_tasks" ADD "objects_done" bigint;

ALTER TABLE "data_staging_tasks" ADD "verification" varchar(32);

ALTER TABLE "data_staging_tasks" ADD "source_version" text;

ALTER TABLE "data_staging_tasks" ADD CONSTRAINT "fk_data_staging_tasks_data_product" FOREIGN KEY ("data_product_id") REFERENCES "data_products"("data_id") ON DELETE SET NULL ON UPDATE CASCADE;

ALTER TABLE "data_staging_tasks" ADD CONSTRAINT "fk_data_staging_tasks_data_storage" FOREIGN KEY ("data_storage_id") REFERENCES "scp_data_storages"("data_id") ON DELETE SET NULL ON UPDATE CASCADE;

CREATE INDEX IF NOT EXISTS "idx_data_staging_tasks_data_product_id" ON "data_staging_tasks" ("data_product_id");

CREATE INDEX IF NOT EXISTS "idx_data_staging_tasks_data_storage_id" ON "data_staging_tasks" ("data_storage_id");

CREATE TABLE "data_staging_objects" ("task_id" varchar(36),"path" text,"size_bytes" bigint NOT NULL,"sha256" varchar(64),"crc32c" varchar(16),"revision" varchar(255),"completed_at" bigint NOT NULL,"verification" varchar(32),PRIMARY KEY ("task_id","path"),CONSTRAINT "fk_data_staging_objects_task" FOREIGN KEY ("task_id") REFERENCES "data_staging_tasks"("task_id") ON DELETE CASCADE ON UPDATE CASCADE);

-- Backfill from the old columns. Rows whose storage no longer exists keep their path
-- but no storage id. An HPC-to-HPC task naming one path on one config is an output
-- tracked in place; one naming two (an earlier run's output staged into a new run) is
-- a stage-in, caught by the next statement.
UPDATE "data_staging_tasks" SET "direction" = 'STAGE_OUT', "strategy" = 'IN_PLACE',
  "compute_path" = "source_path", "storage_path" = "source_path"
  WHERE "direction" IS NULL AND "source_data_storage_type" = 'HPC' AND "destination_data_storage_type" = 'HPC'
    AND "source_data_storage_id" IS NOT DISTINCT FROM "destination_data_storage_id"
    AND "source_path" IS NOT DISTINCT FROM "destination_path";

UPDATE "data_staging_tasks" SET "direction" = 'STAGE_IN', "strategy" = 'RELAY',
  "storage_path" = "source_path", "compute_path" = "destination_path",
  "data_storage_id" = (SELECT s."data_id" FROM "scp_data_storages" s WHERE s."data_id" = "data_staging_tasks"."source_data_storage_id")
  WHERE "direction" IS NULL AND "destination_data_storage_type" = 'HPC';

UPDATE "data_staging_tasks" SET "direction" = 'STAGE_OUT', "strategy" = 'RELAY',
  "storage_path" = "destination_path", "compute_path" = "source_path",
  "data_storage_id" = (SELECT s."data_id" FROM "scp_data_storages" s WHERE s."data_id" = "data_staging_tasks"."destination_data_storage_id")
  WHERE "direction" IS NULL AND "source_data_storage_type" = 'HPC';
