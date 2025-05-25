export interface Message {
  topic: 'read' | 'write';
  action: 'get' | 'insert' | 'update' | 'delete';
  entity: string;
  correlationId: string;
  payload?: Record<string, any>;
  timestamp?: number;
}
