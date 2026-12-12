public import Foundation

/// Identifies the one dataset that may be replicated into a local SQLite database.
public struct ReplicationScope: Codable, Equatable, Sendable {
  public let dataset: String
  public let accountID: UUID
  public let schemaVersion: Int

  public init(dataset: String, accountID: UUID, schemaVersion: Int) {
    self.dataset = dataset
    self.accountID = accountID
    self.schemaVersion = schemaVersion
  }
}

/// Maps the primary key and all other columns of an independent SQLite table to a remote table.
public struct ReplicatedTable: Codable, Equatable, Sendable {
  public let localName: String
  public let remoteName: String
  public let primaryKey: String
  public let columns: [String: String]

  public init(
    _ localName: String,
    remoteName: String,
    primaryKey: String = "id",
    columns: [String: String]
  ) {
    self.localName = localName
    self.remoteName = remoteName
    self.primaryKey = primaryKey
    self.columns = columns
  }
}

public enum ReplicationValue: Codable, Equatable, Sendable {
  case null
  case integer(Int64)
  case real(Double)
  case text(String)

  public init(from decoder: any Decoder) throws {
    let value = try decoder.singleValueContainer()
    if value.decodeNil() {
      self = .null
    } else if let integer = try? value.decode(Int64.self) {
      self = .integer(integer)
    } else if let real = try? value.decode(Double.self), real.isFinite {
      self = .real(real)
    } else {
      self = .text(try value.decode(String.self))
    }
  }

  public func encode(to encoder: any Encoder) throws {
    var value = encoder.singleValueContainer()
    switch self {
    case .null: try value.encodeNil()
    case .integer(let integer): try value.encode(integer)
    case .real(let real): try value.encode(real)
    case .text(let text): try value.encode(text)
    }
  }
}

/// A full row, or a tombstone when `values` is nil.
public struct ReplicationRow: Codable, Equatable, Sendable {
  public let table: String
  public let id: UUID
  public let values: [String: ReplicationValue]?

  public init(table: String, id: UUID, values: [String: ReplicationValue]?) {
    self.table = table
    self.id = id
    self.values = values
  }
}

public struct ReplicationMutation: Codable, Equatable, Sendable {
  public let id: UUID
  public let row: ReplicationRow

  public init(id: UUID, row: ReplicationRow) {
    self.id = id
    self.row = row
  }
}

public struct ReplicationChange: Codable, Equatable, Sendable {
  public let revision: Int64
  public let row: ReplicationRow

  public init(revision: Int64, row: ReplicationRow) {
    self.revision = revision
    self.row = row
  }
}

/// Implementations throw `transient` to request automatic retry. Other errors pause automatic sync.
public enum ReplicationBackendError: Error, Equatable, Sendable {
  case transient
  case rejected(status: Int)
}

public protocol ReplicationBackend: Sendable {
  var scope: ReplicationScope { get }

  /// Applies mutations in order and returns all IDs after they are durable.
  /// Repeating an ID must return its receipt without applying the mutation again.
  func push(_ mutations: [ReplicationMutation]) async throws -> [UUID]

  /// Returns up to `limit` changes with strictly increasing revisions after the checkpoint.
  func pull(after checkpoint: Int64, limit: Int) async throws -> [ReplicationChange]
}
