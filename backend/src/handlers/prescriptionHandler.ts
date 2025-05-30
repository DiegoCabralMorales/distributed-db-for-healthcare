// src/services/prescriptionService.ts
import { db, sql } from '../db/db';
import { PrescriptionDeliveryParams } from '../types/prescription';

// 1. GET Operation
export async function getPrescription(prescriptionId?: number) { //
  let query = `SELECT * FROM entregar_paciente`; //
  const params: any[] = []; //

  if (prescriptionId !== undefined) { //
    query += ` WHERE id = $1`; //
    params.push(prescriptionId); //
  }

  const result = await db.query(query, params); //

  // Retorno adaptado à estrutura real
  if (prescriptionId !== undefined) { //
    // CORREÇÃO AQUI: Retorne null se não encontrar, em vez de lançar um erro
    if (result.length === 0) {
      return null; // <--- MUDANÇA NESTA LINHA
    }
    return result[0]; // Retorna o objeto único da prescrição
  }

  return result; // Retorna o array completo de prescrições quando não há ID
}

export async function insertPrescription(params: {
  patientRg: string,
  medicineId: number,
  pharmacistRg: string,
  quantity: number,
}) {
  const result = await db.query(
    `INSERT INTO entregar_paciente 
     (rg_paciente, GGREM, rg_farmaceutico, quantidade, horario)
     VALUES ($1, $2, $3, $4, NOW()::varchar(20))
     RETURNING id`,
    [
      params.patientRg,
      params.medicineId,
      params.pharmacistRg,
      params.quantity,
    ]
  );

  return {
    success: true,
    id: result[0].id
  };
}