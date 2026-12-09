-- Generic credentials for storages that are not reached over SSH: cloud access keys,
-- service-account keys, SAS tokens and service principals. Owner-only and never shared,
-- like ssh_credentials; the secret is stored as SSH secrets are today.

CREATE TABLE "credentials" ("credential_id" varchar(36),"credential_name" varchar(255) NOT NULL,"kind" varchar(48) NOT NULL,"secret" text NOT NULL,"public_attrs" text,"expires_at" bigint,"owner_id" varchar(255) NOT NULL,"created_at" bigint NOT NULL,"updated_at" bigint NOT NULL,PRIMARY KEY ("credential_id"),CONSTRAINT "fk_credentials_owner" FOREIGN KEY ("owner_id") REFERENCES "users"("user_id") ON DELETE RESTRICT ON UPDATE CASCADE);

CREATE INDEX IF NOT EXISTS "idx_credentials_owner_id" ON "credentials" ("owner_id");
