import Foundation
import GRDB

struct ReplicationStore: Sendable {
  let database: any DatabaseWriter
  let tables: [String: ReplicatedTable]

  init(database: any DatabaseWriter, scope: ReplicationScope, tables: [ReplicatedTable]) throws {
    guard !scope.dataset.isEmpty, scope.schemaVersion > 0, !tables.isEmpty,
      Set(tables.map(\.localName)).count == tables.count,
      Set(tables.map(\.remoteName)).count == tables.count
    else { throw ReplicationEngine.ConfigurationError.invalidMapping("dataset or duplicate table") }

    self.database = database
    self.tables = Dictionary(uniqueKeysWithValues: tables.map { ($0.remoteName, $0) })
    let encoder = JSONEncoder()
    encoder.outputFormatting = [.sortedKeys]
    let binding = try encoder.encode(
      Binding(scope: scope, tables: tables.sorted { $0.localName < $1.localName })
    )
    try database.write { db in
      try db.execute(
        sql: """
          CREATE TABLE IF NOT EXISTS _sqlitedata_replication_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            binding BLOB NOT NULL,
            checkpoint INTEGER NOT NULL DEFAULT 0,
            applying INTEGER NOT NULL DEFAULT 0
          );
          CREATE TABLE IF NOT EXISTS _sqlitedata_replication_outbox (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            mutation_id TEXT NOT NULL UNIQUE,
            table_name TEXT NOT NULL,
            row_id TEXT NOT NULL,
            payload TEXT
          );
          """)
      let existing = try Data.fetchOne(
        db,
        sql: """
          SELECT binding FROM _sqlitedata_replication_state WHERE id = 1
          """)
      guard existing == nil || existing == binding else {
        throw ReplicationEngine.ConfigurationError.bindingMismatch
      }
      for table in tables {
        try Self.validate(table, in: db)
        if existing == nil,
          try Bool.fetchOne(db, sql: "SELECT EXISTS (SELECT 1 FROM \(quote(table.localName)))")
            == true
        {
          throw ReplicationEngine.ConfigurationError.nonemptyTable(table.localName)
        }
      }
      if existing == nil {
        try db.execute(
          sql: "INSERT INTO _sqlitedata_replication_state (id, binding) VALUES (1, ?)",
          arguments: [binding]
        )
      }
      for table in tables {
        try Self.installTriggers(table, in: db)
      }
    }
  }

  func pending(limit: Int) async throws -> [ReplicationMutation] {
    try await database.read { db in
      try Row.fetchAll(
        db,
        sql: """
          SELECT mutation_id, table_name, row_id, payload
          FROM _sqlitedata_replication_outbox ORDER BY sequence LIMIT ?
          """,
        arguments: [limit]
      ).map { row in
        let mutationID: String = row["mutation_id"]
        let rowID: String = row["row_id"]
        guard let id = UUID(uuidString: mutationID), let key = UUID(uuidString: rowID) else {
          throw ReplicationEngine.SyncError.invalidChange
        }
        let payload: String? = row["payload"]
        return ReplicationMutation(
          id: id,
          row: ReplicationRow(
            table: row["table_name"], id: key,
            values: try payload.map {
              try JSONDecoder().decode([String: ReplicationValue].self, from: Data($0.utf8))
            }
          )
        )
      }
    }
  }

  func acknowledge(_ ids: [UUID]) async throws {
    try await database.write { db in
      let placeholders = Array(repeating: "?", count: ids.count).joined(separator: ",")
      try db.execute(
        sql: "DELETE FROM _sqlitedata_replication_outbox WHERE mutation_id IN (\(placeholders))",
        arguments: StatementArguments(ids.map { $0.uuidString.lowercased() })
      )
    }
  }

  func checkpoint() async throws -> Int64 {
    try await database.read { db in
      try Int64.fetchOne(db, sql: "SELECT checkpoint FROM _sqlitedata_replication_state") ?? 0
    }
  }

  /// Returns false when a concurrent local write needs to be uploaded first.
  func apply(_ changes: [ReplicationChange], after checkpoint: Int64) async throws -> Bool {
    try await database.write { db in
      guard
        try Bool.fetchOne(
          db, sql: "SELECT EXISTS (SELECT 1 FROM _sqlitedata_replication_outbox)"
        ) == false
      else { return false }
      guard
        try Int64.fetchOne(
          db, sql: "SELECT checkpoint FROM _sqlitedata_replication_state"
        ) == checkpoint
      else { return false }

      try db.execute(sql: "UPDATE _sqlitedata_replication_state SET applying = 1 WHERE id = 1")
      var revision = checkpoint
      for change in changes {
        guard change.revision > revision, let table = tables[change.row.table] else {
          throw ReplicationEngine.SyncError.invalidChange
        }
        try $_isSynchronizingChanges.withValue(true) {
          try Self.apply(change.row, to: table, in: db)
        }
        revision = change.revision
      }
      try db.execute(
        sql: "UPDATE _sqlitedata_replication_state SET applying = 0, checkpoint = ? WHERE id = 1",
        arguments: [revision]
      )
      return true
    }
  }

  private static func apply(_ row: ReplicationRow, to table: ReplicatedTable, in db: Database)
    throws
  {
    let name = quote(table.localName)
    let primaryKey = quote(table.primaryKey)
    let key = row.id.uuidString.lowercased()
    guard let values = row.values else {
      try db.execute(sql: "DELETE FROM \(name) WHERE \(primaryKey) = ?", arguments: [key])
      return
    }
    guard Set(values.keys) == Set(table.columns.values) else {
      throw ReplicationEngine.SyncError.invalidChange
    }
    let columns = table.columns.keys.sorted()
    let names = ([primaryKey] + columns.map(quote)).joined(separator: ",")
    let placeholders = Array(repeating: "?", count: columns.count + 1).joined(separator: ",")
    let assignments = columns.map { "\(quote($0)) = excluded.\(quote($0))" }.joined(separator: ",")
    let action = columns.isEmpty ? "NOTHING" : "UPDATE SET \(assignments)"
    let arguments =
      [key.databaseValue]
      + columns.compactMap { table.columns[$0] }.compactMap {
        values[$0]?.databaseValue
      }
    try db.execute(
      sql: """
        INSERT INTO \(name) (\(names)) VALUES (\(placeholders))
        ON CONFLICT (\(primaryKey)) DO \(action)
        """,
      arguments: StatementArguments(arguments)
    )
  }

  private static func validate(_ table: ReplicatedTable, in db: Database) throws {
    let invalid = ReplicationEngine.ConfigurationError.invalidMapping(table.localName)
    guard !table.localName.lowercased().hasPrefix("_sqlitedata_replication_"),
      ([table.localName, table.remoteName, table.primaryKey] + Array(table.columns.keys)
        + Array(table.columns.values)).allSatisfy({ !$0.isEmpty && !$0.contains("\u{0}") }),
      Set(table.columns.values).count == table.columns.count,
      !table.columns.keys.contains(table.primaryKey),
      try Bool.fetchOne(
        db,
        sql: """
          SELECT EXISTS (
            SELECT 1 FROM pragma_table_list(?) WHERE "schema" = 'main' AND type = 'table'
          )
          """,
        arguments: [table.localName]
      ) == true
    else { throw invalid }

    let columns = try db.columns(in: table.localName)
    guard columns.filter({ $0.primaryKeyIndex > 0 }).map(\.name) == [table.primaryKey],
      columns.first(where: { $0.name == table.primaryKey })?.type.uppercased() == "TEXT",
      Set(columns.map(\.name)) == Set(table.columns.keys).union([table.primaryKey]),
      columns.allSatisfy({ ["TEXT", "INTEGER", "REAL"].contains($0.type.uppercased()) }),
      try Bool.fetchOne(
        db,
        sql: "SELECT EXISTS (SELECT 1 FROM pragma_table_xinfo(?, 'main') WHERE hidden != 0)",
        arguments: [table.localName]
      ) == false,
      try db.foreignKeys(on: table.localName).isEmpty,
      try !hasNonPrimaryUniqueIndex(table.localName, in: db)
    else { throw invalid }
  }

  private static func installTriggers(_ table: ReplicatedTable, in db: Database) throws {
    let name = quote(table.localName)
    let key = quote(table.primaryKey)
    let escapedRemoteName = literal(table.remoteName)
    let payload = table.columns.sorted(by: { $0.key < $1.key }).map { local, remote in
      "\(literal(remote)), NEW.\(quote(local))"
    }.joined(separator: ", ")
    let validKey = """
      typeof(NEW.\(key)) = 'text' AND length(NEW.\(key)) = 36
      AND substr(NEW.\(key), 9, 1) = '-' AND substr(NEW.\(key), 14, 1) = '-'
      AND substr(NEW.\(key), 19, 1) = '-' AND substr(NEW.\(key), 24, 1) = '-'
      AND length(replace(NEW.\(key), '-', '')) = 32
      AND replace(NEW.\(key), '-', '') NOT GLOB '*[^0-9a-f]*'
      """
    let mutationID =
      "lower(hex(randomblob(4)) || '-' || hex(randomblob(2)) || '-' || "
      + "hex(randomblob(2)) || '-' || hex(randomblob(2)) || '-' || hex(randomblob(6)))"
    let capture = "(SELECT applying FROM _sqlitedata_replication_state WHERE id = 1) = 0"
    for operation in ["INSERT", "UPDATE", "DELETE"] {
      let trigger = quote("_sqlitedata_replication_\(table.localName)_\(operation)")
      let isDelete = operation == "DELETE"
      let row = isDelete ? "OLD" : "NEW"
      let validation =
        isDelete
        ? ""
        : """
        SELECT RAISE(ABORT, 'Replication requires a lowercase UUID primary key')
        WHERE NOT (\(validKey));
        """
      let immutableKey =
        operation == "UPDATE"
        ? """
        SELECT RAISE(ABORT, 'Replicated primary keys are immutable')
        WHERE OLD.\(key) IS NOT NEW.\(key);
        """ : ""
      let values = isDelete ? "NULL" : "json_object(\(payload))"
      try db.execute(
        sql: """
          DROP TRIGGER IF EXISTS \(trigger);
          CREATE TRIGGER \(trigger) AFTER \(operation) ON \(name)
          WHEN \(capture)
          BEGIN
            \(validation)
            \(immutableKey)
            INSERT INTO _sqlitedata_replication_outbox (mutation_id, table_name, row_id, payload)
            VALUES (\(mutationID), \(escapedRemoteName), \(row).\(key), \(values));
          END;
          """)
    }
  }

  private struct Binding: Encodable {
    let scope: ReplicationScope
    let tables: [ReplicatedTable]
  }
}

private func quote(_ name: String) -> String {
  "\"" + name.replacingOccurrences(of: "\"", with: "\"\"") + "\""
}

private func literal(_ value: String) -> String {
  "'" + value.replacingOccurrences(of: "'", with: "''") + "'"
}

extension ReplicationValue {
  fileprivate var databaseValue: DatabaseValue {
    switch self {
    case .null: .null
    case .integer(let value): value.databaseValue
    case .real(let value): value.databaseValue
    case .text(let value): value.databaseValue
    }
  }
}
