#if os(macOS)
  import Foundation
  import GRDB
  import SQLiteData
  import SQLiteDataSupabase
  import Testing

  @Suite(.enabled(if: ProcessInfo.processInfo.environment["SQLITEDATA_SUPABASE_TEST_URL"] != nil))
  struct SupabaseReplicationTests {
    @Test func localStack() async throws {
      let environment = ProcessInfo.processInfo.environment
      let url = try #require(
        environment["SQLITEDATA_SUPABASE_TEST_URL"].flatMap { URL(string: $0) }
      )
      let key = try #require(environment["SQLITEDATA_SUPABASE_TEST_KEY"])
      let container = try #require(environment["SQLITEDATA_SUPABASE_TEST_DB_CONTAINER"])
      try #require(url.host == "127.0.0.1" || url.host == "localhost")
      let firstAccount = try await Session.signUp(at: url, key: key)
      let otherAccount = try await Session.signUp(at: url, key: key)
      let firstBackend = firstAccount.backend(url: url, key: key)
      let otherBackend = otherAccount.backend(url: url, key: key)
      let first = try ReplicationTests.database()
      let second = try ReplicationTests.database()
      let other = try ReplicationTests.database()
      let sender = try ReplicationTests.engine(first, firstBackend)
      let receiver = try ReplicationTests.engine(second, firstBackend)
      let isolated = try ReplicationTests.engine(other, otherBackend)
      let item = UUID()

      try await ReplicationTests.put(item, title: "offline first", in: first)
      try await ReplicationTests.put(item, title: "offline second", in: second)
      try await sender.syncOnce()
      try await receiver.syncOnce()
      try await sender.syncOnce()
      try await isolated.syncOnce()
      #expect(try await ReplicationTests.title(item, in: first) == "offline second")
      #expect(try await ReplicationTests.title(item, in: other) == nil)

      let wrongAccount = SupabaseReplicationBackend(
        projectURL: url, publishableKey: key, accountID: firstAccount.user.id, schemaVersion: 1
      ) { otherAccount.access_token }
      await #expect(throws: ReplicationBackendError.rejected(status: 403)) {
        _ = try await wrongAccount.pull(after: 0, limit: 100)
      }

      let mutation = ReplicationMutation(
        id: UUID(),
        row: ReplicationRow(
          table: "items", id: item,
          values: [
            "title": .text("deduplicated"), "quantity": .integer(Int64.max), "note": .null,
          ]
        )
      )
      #expect(try await firstBackend.push([mutation]) == [mutation.id])
      let afterFirst = try await firstBackend.pull(after: 0, limit: 100)
      #expect(afterFirst.last?.row.values?["quantity"] == .integer(Int64.max))
      #expect(try await firstBackend.push([mutation]) == [mutation.id])
      #expect(try await firstBackend.pull(after: 0, limit: 100) == afterFirst)
      let checkpoint = try #require(afterFirst.last?.revision)

      let owner = firstAccount.user.id
      let concurrentRows = [UUID(), UUID()]
      async let earlier: String = sql(
        container,
        """
        set application_name = 'sqlitedata-integration-earlier';
        begin;
        insert into public.items (owner_id, id, title, quantity)
        values ('\(owner)', '\(concurrentRows[0])', 'earlier', 1);
        select pg_sleep(2);
        commit;
        """)
      try await waitForQuery(
        container, application: "sqlitedata-integration-earlier", event: "PgSleep"
      )
      async let later: String = sql(
        container,
        """
        set application_name = 'sqlitedata-integration-later';
        insert into public.items (owner_id, id, title, quantity)
        values ('\(owner)', '\(concurrentRows[1])', 'later', 2);
        """)
      try await waitForQuery(
        container, application: "sqlitedata-integration-later", event: "advisory"
      )
      #expect(try await firstBackend.pull(after: checkpoint, limit: 100).isEmpty)
      _ = try await (earlier, later)
      let concurrentFeed = try await firstBackend.pull(after: checkpoint, limit: 100)
      #expect(concurrentFeed.map(\.row.id) == concurrentRows)

      _ = try await sql(
        container,
        """
        update public.items set title = 'server edit' where owner_id = '\(owner)' and id = '\(item)';
        insert into public.items (owner_id, id, title, quantity)
        select '\(owner)', gen_random_uuid(), 'bulk', item from generate_series(1, 105) as item;
        """)
      try await sender.syncOnce()
      try await receiver.syncOnce()
      #expect(try await ReplicationTests.title(item, in: second) == "server edit")
      let firstCount = try await first.read {
        try Int.fetchOne($0, sql: "SELECT count(*) FROM items")
      }
      let secondCount = try await second.read {
        try Int.fetchOne($0, sql: "SELECT count(*) FROM items")
      }
      #expect(firstCount == 108)
      #expect(secondCount == firstCount)

      _ = try await sql(
        container,
        """
        delete from public.items where owner_id = '\(owner)' and id = '\(item)';
        """)
      try await receiver.syncOnce()
      try await isolated.syncOnce()
      #expect(try await ReplicationTests.title(item, in: second) == nil)
      #expect(try await other.read { try Int.fetchOne($0, sql: "SELECT count(*) FROM items") } == 0)
    }

    private func waitForQuery(_ container: String, application: String, event: String) async throws
    {
      let deadline = ContinuousClock.now + .seconds(5)
      while ContinuousClock.now < deadline {
        let active = try await sql(
          container,
          """
          select exists (
            select 1 from pg_stat_activity
            where application_name = '\(application)' and wait_event = '\(event)'
          );
          """)
        if active.trimmingCharacters(in: .whitespacesAndNewlines) == "t" { return }
        try await Task.sleep(for: .milliseconds(25))
      }
      throw IntegrationError.waitEvent(event)
    }

    private func sql(_ container: String, _ statement: String) async throws -> String {
      try await Task.detached {
        let process = Process()
        let output = Pipe()
        process.executableURL = URL(filePath: "/usr/bin/env")
        process.arguments = [
          "docker", "exec", container, "psql", "-U", "postgres", "-d", "postgres",
          "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", statement,
        ]
        process.standardOutput = output
        process.standardError = output
        try process.run()
        let result = String(
          decoding: output.fileHandleForReading.readDataToEndOfFile(), as: UTF8.self)
        process.waitUntilExit()
        guard process.terminationStatus == 0 else { throw IntegrationError.sql(result) }
        return result
      }.value
    }

    private enum IntegrationError: Error {
      case http(Int)
      case sql(String)
      case waitEvent(String)
    }

    private struct Session: Decodable, Sendable {
      struct User: Decodable, Sendable { let id: UUID }
      let access_token: String
      let user: User

      static func signUp(at url: URL, key: String) async throws -> Self {
        var request = URLRequest(url: url.appending(path: "auth/v1/signup"))
        request.httpMethod = "POST"
        request.setValue(key, forHTTPHeaderField: "apikey")
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.httpBody = try JSONEncoder().encode([
          "email": "replication-\(UUID())@example.com",
          "password": UUID().uuidString,
        ])
        let (data, response) = try await URLSession.shared.data(for: request)
        let status = (response as? HTTPURLResponse)?.statusCode ?? 0
        guard (200..<300).contains(status) else { throw IntegrationError.http(status) }
        return try JSONDecoder().decode(Self.self, from: data)
      }

      func backend(url: URL, key: String) -> SupabaseReplicationBackend {
        SupabaseReplicationBackend(
          projectURL: url, publishableKey: key, accountID: user.id, schemaVersion: 1
        ) { access_token }
      }
    }
  }
#endif
