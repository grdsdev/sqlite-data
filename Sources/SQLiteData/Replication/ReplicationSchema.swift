import GRDB
public import StructuredQueries

#if swift(>=6.2)
  public typealias _SendableMetatype = SendableMetatype
#else
  public typealias _SendableMetatype = Any
#endif
package protocol SynchronizableTable<Base>: Hashable, Sendable {
  associatedtype Base: PrimaryKeyedTable & _SendableMetatype
  where
    Base.PrimaryKey.QueryOutput: IdentifierStringConvertible,
    Base.TableColumns.PrimaryColumn: WritableTableColumnExpression
  var base: Base.Type { get }
}

package struct SynchronizedTable<
  Base: PrimaryKeyedTable & _SendableMetatype
>: SynchronizableTable
where
  Base.PrimaryKey.QueryOutput: IdentifierStringConvertible,
  Base.TableColumns.PrimaryColumn: WritableTableColumnExpression
{
  package init(for table: Base.Type = Base.self) {}
  package var base: Base.Type { Base.self }
}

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

@TaskLocal package var _isSynchronizingChanges = false
