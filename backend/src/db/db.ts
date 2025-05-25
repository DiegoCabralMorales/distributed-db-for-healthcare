import { Pool, PoolClient, QueryResult, QueryResultRow } from 'pg';

const pool = new Pool({
  user: process.env.PG_USER || 'replicator',
  host: process.env.PG_HOST || 'localhost',
  database: process.env.PG_DB || 'hospital',
  password: process.env.PG_PASS || 'rep_pass',
  port: Number(process.env.PG_PORT) || 5432,
});

// Operações básicas (sem lógica de negócio)
export const db = {
  // Executa qualquer query
  async query<T extends QueryResultRow = any>(
    text: string,
    params?: any[],
    client?: PoolClient
  ): Promise<T[]> {
    const connection = client || await pool.connect();
    try {
      const result = await connection.query<T>(text, params);
      return result.rows;
    } finally {
      if (!client) connection.release(); // Não libera se for transação
    }
  },

  // Gerencia transações
  async transaction<T>(callback: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const result = await callback(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }
};

export const sql = {
   insert(table: string, data: Record<string, any>) {
    const keys = Object.keys(data);
    const values = Object.values(data);
    return {
      text: `INSERT INTO ${table} (${keys.join(', ')}) VALUES (${keys.map((_, i) => `$${i + 1}`).join(', ')}) RETURNING *`,
      values
    };
  },

  update(table: string, updates: Record<string, any>, where: string): { text: string, values: any[] } {
    const set = Object.keys(updates)
      .map((key, i) => `${key} = $${i + 1}`)
      .join(', ');
    
    const values = [...Object.values(updates)];
    const text = `
      UPDATE ${table}
      SET ${set}
      WHERE ${where}
      RETURNING *
    `;
    return { text, values };
  }
};