import { SqlSession, memorySource, type Column, type SqlRow, type SqlValue } from 'spark-sql';

export interface Relation {
  columns: readonly Column[];
  rows: readonly object[];
}

/** Register complete inputs, including their schema when the current batch is empty. */
export async function sql(
  statement: string,
  inputs: Readonly<Record<string, Relation>>,
  parameters: SqlRow = [],
): Promise<Record<string, SqlValue>[]> {
  const session = new SqlSession();
  for (const [name, { columns, rows }] of Object.entries(inputs)) {
    const tuples = rows.map((row) =>
      columns.map(({ name }) => (Object.hasOwn(row, name) ? (Reflect.get(row, name) ?? null) : null)),
    );
    session.register(name, memorySource(columns, tuples));
  }
  const result = await session.query(statement, { parameters });
  const names = result.columns.map((column) => column.name);
  if (new Set(names).size !== names.length) throw new Error('Give duplicate SQL columns distinct aliases');
  return result.rows.map((row) => Object.fromEntries(names.map((name, index) => [name, row[index]!])));
}
