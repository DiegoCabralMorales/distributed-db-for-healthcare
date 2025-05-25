import { Pool, QueryResult, QueryResultRow } from 'pg';

// 1) Configure o pool de conexões
const pool = new Pool({
  user: process.env.PG_USER     || 'postgres',
  host: process.env.PG_HOST     || 'localhost',
  database: process.env.PG_DB    || 'meubanco',
  password: process.env.PG_PASS  || 'postgres',
  port: Number(process.env.PG_PORT) || 5432,
});

// 2) Função genérica de query
export async function query<T extends QueryResultRow = any>(
  text: string,
  params?: any[]
): Promise<QueryResult<T>> {
  const client = await pool.connect();
  try {
    return await client.query<T>(text, params);
  } finally {
    client.release();
  }
}

// 3) Helpers de exemplo

// GET: retorna todas as linhas de uma tabela
export async function getAll<T extends QueryResultRow = any>(table: string): Promise<T[]> {
  const { rows } = await query<T>(`SELECT * FROM ${table}`);
  return rows;
}

// INSERT: insere colunas/valores e retorna o registro criado
export async function insert<T extends QueryResultRow = any>(
  table: string,
  columns: string[],
  values: any[]
): Promise<T> {
  const cols = columns.join(', ');
  const placeholders = columns.map((_, i) => `$${i + 1}`).join(', ');
  const text = `INSERT INTO ${table} (${cols}) VALUES (${placeholders}) RETURNING *`;
  const { rows } = await query<T>(text, values);
  return rows[0];
}

// UPDATE: atualiza campos com base em condição e retorna o(s) registro(s) atualizado(s)
export async function update<T extends QueryResultRow = any>(
  table: string,
  updates: Record<string, any>,
  condition: string,
  conditionParams: any[] = []
): Promise<T[]> {
  const setClauses = Object.keys(updates)
    .map((col, i) => `${col} = $${i + 1}`)
    .join(', ');
  const values = Object.values(updates);
  const text = `UPDATE ${table} SET ${setClauses} WHERE ${condition} RETURNING *`;
  const { rows } = await query<T>(text, [...values, ...conditionParams]);
  return rows;
}
