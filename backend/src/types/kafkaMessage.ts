export interface Message {
  topic: 'read' | 'write';
  action: 'get' | 'insert' | 'update' | 'delete';
  entity: string;
  objectId: number | null;
  correlationId: string;
  payload?: Record<string, any>;
  timestamp?: number;
}
