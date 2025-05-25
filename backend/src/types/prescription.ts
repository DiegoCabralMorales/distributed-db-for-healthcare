export interface PrescriptionDeliveryParams {
  patientRg: string;          // Previously 'pacienteRg'
  medicineId: number;         // Previously 'remedioId' (GGREM in DB)
  pharmacistRg: string;       // Previously 'farmaceuticoRg'
  quantity: number;           // Previously 'quantidade'
}