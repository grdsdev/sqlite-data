# SQLiteData sync with Supabase

This example syncs an independent SQLite `items` table between devices signed in to the same Supabase account. The matching native Postgres table can be queried and edited by server code. The package includes the `SQLiteDataSupabase` library product and uses the Swift standard networking stack.

## Configure the app

Add `SQLiteDataSupabase` to your app target. Create the SQLite table before registering it for sync.

```sql
CREATE TABLE items (
  id TEXT PRIMARY KEY NOT NULL,
  title TEXT NOT NULL,
  quantity INTEGER NOT NULL,
  note TEXT
) STRICT;
```

Keep one SQLite database per account and dataset. Initialize the engine before the first write to the registered tables, and supply a closure that reads the current access token from your app's Supabase Auth session.

```swift
import SQLiteData
import SQLiteDataSupabase

let backend = SupabaseReplicationBackend(
  projectURL: projectURL,
  publishableKey: publishableKey,
  accountID: userID,
  schemaVersion: 1,
  accessToken: currentAccessToken
)
let engine = try ReplicationEngine(
  for: database,
  tables: [
    ReplicatedTable(
      "items",
      remoteName: "items",
      columns: ["title": "title", "quantity": "quantity", "note": "note"]
    )
  ],
  backend: backend
)
await engine.start()
```

Write lowercase UUID strings as local primary keys and continue using regular SQLiteData queries and writes. Local writes are captured while sync is stopped. Use `try await engine.syncOnce()` for an explicit sync and check `await engine.automaticError` for automatic sync failures. A successful explicit sync resumes automatic sync after a permanent failure. Stop the engine and close the database on sign-out.

For another table, add a matching native Postgres table with an immutable owner and UUID, register its SQLite column mapping, and add the same feed triggers, owner-scoped authorization, and an explicit mutation handler in the migration. Keep the private feed schema outside the Data API's exposed schemas.

## Run the integration test

Install Supabase CLI 3 and start Docker. From this example directory, start the local stack.

```sh
supabase start -x studio,mailpit,storage-api,imgproxy,realtime,postgres-meta,edge-runtime,logflare,vector,supavisor
```

From the repository root, run the local end-to-end test on macOS.

```sh
export SQLITEDATA_SUPABASE_TEST_URL=http://127.0.0.1:55321
export SQLITEDATA_SUPABASE_TEST_DB_CONTAINER=supabase_db_sqlitedata-sync-example
export SQLITEDATA_SUPABASE_TEST_KEY="$(
  supabase --workdir Examples/SupabaseSync status -o json |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["PUBLISHABLE_KEY"])'
)"
swift test --filter SupabaseReplicationTests
```

The test creates two accounts, syncs three SQLite clients, and exercises native Postgres writes, duplicate uploads, concurrent commits, and multipage replay. Run `supabase stop` from the example directory when finished.

## V1 behavior

This example supports fresh, fixed-schema datasets and independent tables with SQLite `TEXT`, `INTEGER`, and `REAL` columns that map to compatible Postgres scalars. Conflicts resolve per row in server write order. A local edit committed later can recreate a deleted row. Account sharing, foreign keys between replicated tables, attachments, and importing an existing database are outside the v1 contract.

The Postgres write lock serializes feed writers across accounts. The feed and mutation receipts are retained indefinitely, and a newly bound client replays its account's entire feed. Account sizes and write volume determine when a snapshot and retention policy are needed.
