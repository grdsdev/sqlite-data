import Foundation
public import GRDB

/// Replicates local SQLite writes through a backend with a durable, ordered change feed.
public actor ReplicationEngine {
  public enum ConfigurationError: Error, Equatable, Sendable {
    case invalidMapping(String)
    case nonemptyTable(String)
    case bindingMismatch
  }

  public enum SyncError: Error, Equatable, Sendable {
    case invalidAcknowledgement
    case invalidChange
  }

  private let store: ReplicationStore
  private let backend: any ReplicationBackend
  private var worker: Task<Void, Never>?
  private var timer: Task<Void, Never>?
  private var observer: ReplicationCommitObserver?
  private var wakeups: AsyncStream<Void>.Continuation?
  private var inFlight: (id: UUID, task: Task<Void, any Error>)?

  /// The latest automatic sync error. Call `syncOnce()` to retry a permanent failure.
  public private(set) var automaticError: (any Error)?

  public init(
    for database: any DatabaseWriter,
    tables: [ReplicatedTable],
    backend: any ReplicationBackend
  ) throws {
    self.store = try ReplicationStore(database: database, scope: backend.scope, tables: tables)
    self.backend = backend
  }

  public func start() {
    guard worker == nil else { return }
    let (stream, continuation) = AsyncStream<Void>.makeStream(bufferingPolicy: .bufferingNewest(1))
    let observer = ReplicationCommitObserver(wakeups: continuation)
    store.database.add(transactionObserver: observer)
    self.observer = observer
    wakeups = continuation
    worker = Task { [weak self] in
      for await _ in stream {
        var delay = 1
        while !Task.isCancelled {
          guard await self?.attemptAutomaticSync() == true else { break }
          do {
            try await Task.sleep(for: .seconds(delay))
          } catch {
            break
          }
          delay = min(delay * 2, 60)
        }
      }
    }
    timer = Task {
      while !Task.isCancelled {
        do {
          try await Task.sleep(for: .seconds(30))
        } catch {
          break
        }
        continuation.yield(())
      }
    }
    continuation.yield(())
  }

  public func stop() async {
    wakeups?.finish()
    wakeups = nil
    worker?.cancel()
    worker = nil
    timer?.cancel()
    timer = nil
    observer = nil
    let running = inFlight
    running?.task.cancel()
    automaticError = nil
    if let running {
      _ = await running.task.result
      if inFlight?.id == running.id { inFlight = nil }
    }
  }

  deinit {
    wakeups?.finish()
    worker?.cancel()
    timer?.cancel()
    inFlight?.task.cancel()
  }

  public func syncOnce() async throws {
    if let inFlight {
      try await inFlight.task.value
      automaticError = nil
      return
    }
    let id = UUID()
    let task = Task { [store, backend] in
      try await Self.replicate(store: store, backend: backend)
    }
    inFlight = (id, task)
    defer {
      if inFlight?.id == id { inFlight = nil }
    }
    try await task.value
    automaticError = nil
  }

  /// Returns true when the current wake-up should be retried.
  private func attemptAutomaticSync() async -> Bool {
    guard automaticError == nil else { return false }
    do {
      try await syncOnce()
      return false
    } catch ReplicationBackendError.transient {
      return true
    } catch {
      if !Task.isCancelled { automaticError = error }
      return false
    }
  }

  private static func replicate(store: ReplicationStore, backend: any ReplicationBackend)
    async throws
  {
    let limit = 100
    while true {
      try Task.checkCancellation()
      let pending = try await store.pending(limit: limit)
      if !pending.isEmpty {
        let ids = try await backend.push(pending)
        guard ids.count == pending.count, Set(ids) == Set(pending.map(\.id)) else {
          throw SyncError.invalidAcknowledgement
        }
        try await store.acknowledge(ids)
        continue
      }

      let checkpoint = try await store.checkpoint()
      let changes = try await backend.pull(after: checkpoint, limit: limit)
      try Task.checkCancellation()
      guard changes.count <= limit else { throw SyncError.invalidChange }
      if try await store.apply(changes, after: checkpoint), changes.count < limit {
        return
      }
    }
  }
}

private final class ReplicationCommitObserver: TransactionObserver {
  let wakeups: AsyncStream<Void>.Continuation
  private var hasChanges = false

  init(wakeups: AsyncStream<Void>.Continuation) {
    self.wakeups = wakeups
  }

  func observes(eventsOfKind eventKind: DatabaseEventKind) -> Bool {
    if case .insert(let tableName) = eventKind {
      return tableName == "_sqlitedata_replication_outbox"
    }
    return false
  }

  func databaseDidChange(with event: DatabaseEvent) {
    hasChanges = true
    stopObservingDatabaseChangesUntilNextTransaction()
  }

  func databaseDidCommit(_ db: Database) {
    if hasChanges { wakeups.yield(()) }
    hasChanges = false
  }

  func databaseDidRollback(_ db: Database) {
    hasChanges = false
  }
}
