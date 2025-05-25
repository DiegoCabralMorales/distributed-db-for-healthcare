import { db, sql } from '../db/db';
import {Medicine} from '../types/medicine'

export async function getMedicines(payload: { productId?: number }): Promise<Medicine | Medicine[] | null> {
  try {
    console.log(`payload.productId = ${payload.productId}`)
    const query = payload.productId ? `SELECT * FROM remedio WHERE id = ${payload.productId}` : 'SELECT * FROM remedio'
    // Consulta todos os medicamentos
    const result = await db.query<Medicine>(query);
    // Retorna o array de medicamentos (pode ser vazio)
    return result;
    
  } catch (error) {
    console.error('Erro em getMedicines:', error);
    throw error;
  }
}

export async function createMedicine(payload: Omit<Medicine, 'id'>) {
  const { text, values } = sql.insert('remedio', {
    tarja: payload.tarja,
    substancia: payload.substancia,
    cnpj: payload.cnpj,
    laboratorio: payload.laboratorio,
    ggrem: payload.ggrem,
    registro: payload.registro,
    apresentacao: payload.apresentacao,
    classe_terapeutica: payload.classe_terapeutica || null,
    tipo_produto: payload.tipo_produto || null,
    regime_produto: payload.regime_produto || null
  });
  
  const [newMedicine] = await db.query<Medicine>(text, values);
  return newMedicine;
}