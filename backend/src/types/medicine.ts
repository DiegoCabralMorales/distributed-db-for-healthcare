export interface Medicine {
  id: number;
  tarja: string;
  substancia: string;
  cnpj: string;
  laboratorio: string;
  ggrem: string;
  registro: string;
  apresentacao: string;
  classe_terapeutica?: string;
  tipo_produto?: string;
  regime_produto?: string;
}