import GRDB
public import StructuredQueries

extension ReplicatedTable {
  /// Maps a table declared with StructuredQueries.
  public init<T: PrimaryKeyedTable>(
    _ table: T.Type,
    remoteName: String,
    columns: [String: String]
  ) where T.TableColumns.PrimaryColumn: WritableTableColumnExpression {
    self.init(T.tableName, remoteName: remoteName, primaryKey: T.primaryKey.name, columns: columns)
  }
}

func hasNonPrimaryUniqueIndex(_ table: String, in db: Database) throws -> Bool {
  try Bool.fetchOne(
    db,
    sql: """
      SELECT EXISTS (SELECT 1 FROM pragma_index_list(?) WHERE "unique" AND origin != 'pk')
      """,
    arguments: [table]
  ) == true
}
