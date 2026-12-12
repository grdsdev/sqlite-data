public import Foundation
public import SQLiteData

#if canImport(FoundationNetworking)
  import FoundationNetworking
#endif

/// An adapter for compatible Supabase projects using the `sync_push` and `sync_pull` RPCs.
public struct SupabaseReplicationBackend: ReplicationBackend {
  public let scope: ReplicationScope

  private let projectURL: URL
  private let publishableKey: String
  private let accessToken: @Sendable () async throws -> String

  public init(
    projectURL: URL,
    publishableKey: String,
    accountID: UUID,
    schemaVersion: Int,
    accessToken: @escaping @Sendable () async throws -> String
  ) {
    self.projectURL = projectURL
    self.publishableKey = publishableKey
    self.accessToken = accessToken
    self.scope = ReplicationScope(
      dataset: projectURL.absoluteURL.absoluteString,
      accountID: accountID,
      schemaVersion: schemaVersion
    )
  }

  public func push(_ mutations: [ReplicationMutation]) async throws -> [UUID] {
    try await call(
      "sync_push",
      body: Push(
        expected_account: scope.accountID,
        schema_version: scope.schemaVersion,
        mutations: mutations
      )
    )
  }

  public func pull(after checkpoint: Int64, limit: Int) async throws -> [ReplicationChange] {
    try await call(
      "sync_pull",
      body: Pull(
        expected_account: scope.accountID,
        schema_version: scope.schemaVersion,
        after_revision: checkpoint,
        page_size: limit
      )
    )
  }

  private func call<Response: Decodable>(
    _ function: String,
    body: some Encodable
  ) async throws -> Response {
    let url = projectURL.appending(path: "rest/v1/rpc/\(function)")
    var request = URLRequest(url: url)
    request.httpMethod = "POST"
    request.setValue(publishableKey, forHTTPHeaderField: "apikey")
    let token = try await accessToken()
    request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
    request.setValue("application/json", forHTTPHeaderField: "Content-Type")
    request.httpBody = try JSONEncoder().encode(body)
    let data: Data
    let response: URLResponse
    do {
      (data, response) = try await URLSession.shared.data(for: request)
    } catch let error as URLError {
      if error.code == .cancelled { throw CancellationError() }
      switch error.code {
      case .timedOut, .cannotFindHost, .cannotConnectToHost, .networkConnectionLost,
        .dnsLookupFailed, .notConnectedToInternet, .resourceUnavailable:
        throw ReplicationBackendError.transient
      default:
        throw error
      }
    }
    guard let http = response as? HTTPURLResponse else {
      throw ReplicationBackendError.transient
    }
    if http.statusCode == 408 || http.statusCode == 429 || (500..<600).contains(http.statusCode) {
      throw ReplicationBackendError.transient
    }
    guard (200..<300).contains(http.statusCode) else {
      throw ReplicationBackendError.rejected(status: http.statusCode)
    }
    return try JSONDecoder().decode(Response.self, from: data)
  }

  private struct Push: Encodable {
    let expected_account: UUID
    let schema_version: Int
    let mutations: [ReplicationMutation]
  }

  private struct Pull: Encodable {
    let expected_account: UUID
    let schema_version: Int
    let after_revision: Int64
    let page_size: Int
  }
}
