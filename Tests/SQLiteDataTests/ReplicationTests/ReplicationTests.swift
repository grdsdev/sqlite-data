import Foundation
import GRDB
import SQLiteData
import Testing

@Suite struct ReplicationTests {
  @Test func offlineConvergenceAndDeleteReinsert() async throws {
    let backend = MemoryReplicationBackend()
    let first = try Self.database()
    let second = try Self.database()
    let sender = try Self.engine(first, backend)
    let receiver = try Self.engine(second, backend)
    let id = UUID()
    try await Self.put(id, title: "first device", in: first)
    try await Self.put(id, title: "second device", in: second)
    try await sender.syncOnce()
    try await receiver.syncOnce()
    try await sender.syncOnce()
    #expect(try await Self.title(id, in: first) == "second device")

    try await Self.delete(id, in: second)
    try await Self.put(id, title: "reinserted", in: second)
    try await receiver.syncOnce()
    try await sender.syncOnce()
    #expect(try await Self.title(id, in: first) == "reinserted")
    #expect(await backend.changeCount == 4)

    try await Self.delete(id, in: second)
    try await receiver.syncOnce()
    try await sender.syncOnce()
    #expect(try await Self.title(id, in: first) == nil)
  }

  @Test func rollbackAndLostAcknowledgementAcrossRestart() async throws {
    let backend = MemoryReplicationBackend()
    let directory = FileManager.default.temporaryDirectory.appending(path: UUID().uuidString)
    try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: false)
    defer { try? FileManager.default.removeItem(at: directory) }
    let path = directory.appending(path: "replication.sqlite").path
    let database = try Self.database(path: path)
    let sender = try Self.engine(database, backend)
    let id = UUID()
    await #expect(throws: TestError.rollback) {
      try await database.write { db in
        try db.execute(
          sql: "INSERT INTO items (id, title, quantity) VALUES (?, 'rolled back', 1)",
          arguments: [id.uuidString.lowercased()]
        )
        throw TestError.rollback
      }
    }
    try await sender.syncOnce()
    #expect(await backend.changeCount == 0)
    try await Self.put(id, title: "durable", in: database)
    await backend.dropNextAcknowledgement()
    await #expect(throws: ReplicationBackendError.transient) {
      try await sender.syncOnce()
    }
    let reopenedDatabase = try DatabaseQueue(path: path)
    let reopened = try Self.engine(reopenedDatabase, backend)
    try await reopened.syncOnce()
    #expect(await backend.changeCount == 1)
    #expect(try await Self.title(id, in: reopenedDatabase) == "durable")
  }

  @Test func localWriteDuringPullIsUploadedBeforeApplyingPage() async throws {
    let backend = MemoryReplicationBackend()
    let first = try Self.database()
    let second = try Self.database()
    let sender = try Self.engine(first, backend)
    let receiver = try Self.engine(second, backend)
    let id = UUID()
    try await Self.put(id, title: "initial", in: first)
    try await sender.syncOnce()
    await backend.beforeNextPull {
      try await Self.put(id, title: "concurrent edit", in: second)
    }
    try await receiver.syncOnce()
    try await sender.syncOnce()
    #expect(try await Self.title(id, in: first) == "concurrent edit")
    #expect(try await Self.title(id, in: second) == "concurrent edit")
    #expect(await backend.changeCount == 2)
  }

  @Test func invalidPageRollsBackRowsAndCheckpoint() async throws {
    let backend = MemoryReplicationBackend()
    let database = try Self.database()
    let receiver = try Self.engine(database, backend)
    let id = UUID()
    _ = try await backend.push([
      ReplicationMutation(
        id: UUID(),
        row: ReplicationRow(
          table: "items", id: id,
          values: ["title": .text("valid"), "quantity": .integer(1), "note": .null]
        )
      ),
      ReplicationMutation(
        id: UUID(), row: ReplicationRow(table: "unknown", id: UUID(), values: nil)
      ),
    ])
    await #expect(throws: ReplicationEngine.SyncError.invalidChange) {
      try await receiver.syncOnce()
    }
    #expect(try await Self.title(id, in: database) == nil)
    let checkpoint = try await database.read {
      try Int64.fetchOne($0, sql: "SELECT checkpoint FROM _sqlitedata_replication_state")
    }
    #expect(checkpoint == 0)
  }

  @Test func refusesDifferentAccountAndUnboundExistingRows() async throws {
    let database = try Self.database()
    _ = try Self.engine(database, MemoryReplicationBackend())
    #expect(throws: ReplicationEngine.ConfigurationError.bindingMismatch) {
      _ = try Self.engine(database, MemoryReplicationBackend())
    }
    let existing = try Self.database()
    try await Self.put(UUID(), title: "existing data", in: existing)
    #expect(throws: ReplicationEngine.ConfigurationError.nonemptyTable("items")) {
      _ = try Self.engine(existing, MemoryReplicationBackend())
    }
  }

  @Test func startObservesCommittedWritesAndStopKeepsCapturing() async throws {
    let backend = MemoryReplicationBackend()
    let database = try Self.database()
    let sender = try Self.engine(database, backend)
    await sender.start()
    try await Self.put(UUID(), title: "automatic", in: database)
    let deadline = ContinuousClock.now + .seconds(5)
    while await backend.changeCount == 0, ContinuousClock.now < deadline {
      try await Task.sleep(for: .milliseconds(20))
    }
    #expect(await backend.changeCount == 1)
    await sender.stop()
    try await Self.put(UUID(), title: "while stopped", in: database)
    try await sender.syncOnce()
    #expect(await backend.changeCount == 2)
  }

  static func database(path: String = ":memory:") throws -> DatabaseQueue {
    let database = try DatabaseQueue(path: path)
    try database.write { db in
      try db.execute(
        sql: """
          CREATE TABLE items (id TEXT PRIMARY KEY NOT NULL, title TEXT NOT NULL,
            quantity INTEGER NOT NULL, note TEXT) STRICT
          """)
    }
    return database
  }

  static func engine(_ database: DatabaseQueue, _ backend: any ReplicationBackend) throws
    -> ReplicationEngine
  {
    try ReplicationEngine(
      for: database,
      tables: [
        ReplicatedTable(
          "items", remoteName: "items",
          columns: [
            "title": "title", "quantity": "quantity", "note": "note",
          ])
      ],
      backend: backend
    )
  }

  static func put(_ id: UUID, title: String, in database: DatabaseQueue) async throws {
    try await database.write { db in
      try db.execute(
        sql: """
          INSERT INTO items (id, title, quantity) VALUES (?, ?, ?)
          ON CONFLICT(id) DO UPDATE SET title = excluded.title
          """,
        arguments: [id.uuidString.lowercased(), title, Int64.max]
      )
    }
  }

  static func delete(_ id: UUID, in database: DatabaseQueue) async throws {
    try await database.write { db in
      try db.execute(sql: "DELETE FROM items WHERE id = ?", arguments: [id.uuidString.lowercased()])
    }
  }

  static func title(_ id: UUID, in database: DatabaseQueue) async throws -> String? {
    try await database.read {
      try String.fetchOne(
        $0, sql: "SELECT title FROM items WHERE id = ?", arguments: [id.uuidString.lowercased()])
    }
  }

  enum TestError: Error {
    case rollback
  }
}

private actor MemoryReplicationBackend: ReplicationBackend {
  nonisolated let scope = ReplicationScope(dataset: "memory", accountID: UUID(), schemaVersion: 1)
  private var feed: [ReplicationChange] = []
  private var receipts: Set<UUID> = []
  private var loseAcknowledgement = false
  private var pullHook: (@Sendable () async throws -> Void)?
  var changeCount: Int { feed.count }

  func dropNextAcknowledgement() { loseAcknowledgement = true }

  func beforeNextPull(_ hook: @escaping @Sendable () async throws -> Void) {
    pullHook = hook
  }

  func push(_ mutations: [ReplicationMutation]) throws -> [UUID] {
    for mutation in mutations where receipts.insert(mutation.id).inserted {
      feed.append(ReplicationChange(revision: Int64(feed.count + 1), row: mutation.row))
    }
    if loseAcknowledgement {
      loseAcknowledgement = false
      throw ReplicationBackendError.transient
    }
    return mutations.map(\.id)
  }

  func pull(after checkpoint: Int64, limit: Int) async throws -> [ReplicationChange] {
    let hook = pullHook
    pullHook = nil
    try await hook?()
    return Array(feed.filter { $0.revision > checkpoint }.prefix(limit))
  }
}
