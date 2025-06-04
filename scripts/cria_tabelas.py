import psycopg2
from psycopg2 import sql

class PostgreSQLDatabase:
    def __init__(self, host, port, dbname, user, password):
        """Inicializa a classe com os parâmetros de conexão."""
        self.host = host
        self.port = port
        self.dbname = dbname
        self.user = user
        self.password = password
        self.conn = None
        self.cur = None

        # Dicionário para armazenar as definições das tabelas
        self.tables = {
            'farmaceutico': {
                'columns': [
                    ('rg', 'VARCHAR(20) PRIMARY KEY'),
                    ('nome', 'VARCHAR(100) NOT NULL'),
                ]
            },
            'paciente': {
                'columns': [
                    ('rg', 'VARCHAR(20) PRIMARY KEY'),
                    ('nome', 'VARCHAR(100) NOT NULL'),
                ]
            },
            'medico': {
                'columns': [
                    ('rg', 'VARCHAR(20) PRIMARY KEY'),
                    ('nome', 'VARCHAR(100) NOT NULL'),
                ]
            },
            'remedio': {
                'columns': [
                    ('id', 'SERIAL PRIMARY KEY'),
                    ('tarja', 'VARCHAR(100)'),
                    ('substancia', 'VARCHAR(100)'),
                    ('cnpj', 'VARCHAR(100)'),
                    ('laboratorio', 'VARCHAR(100)'),
                    ('ggrem', 'VARCHAR(100)'),
                    ('registro', 'VARCHAR(100)'),
                    ('earn1', 'VARCHAR(100)'),
                    ('earn2', 'VARCHAR(100)'),
                    ('earn3', 'VARCHAR(100)'),
                    ('apresentacao', 'VARCHAR(100)'),
                    ('classe_terapeutica', 'VARCHAR(100)'),
                    ('tipo_produto', 'VARCHAR(100)'),
                    ('regime_produto', 'VARCHAR(100)'),
                ]
            },
            'entregar_paciente': {
                'columns': [
                    ('id', 'SERIAL PRIMARY KEY'),
                    ('rg_paciente', 'VARCHAR(20) NOT NULL'),
                    ('GGREM', 'INT NOT NULL'),
                    ('rg_farmaceutico', 'VARCHAR(20) NOT NULL'),
                    ('horario', 'VARCHAR(20) NOT NULL'),
                    ('quantidade', 'INT')
                ],
                'constraints': [
                    'FOREIGN KEY (rg_paciente) REFERENCES paciente(rg)',
                    'FOREIGN KEY (GGREM) REFERENCES remedio(id)',
                    'FOREIGN KEY (rg_farmaceutico) REFERENCES farmaceutico(rg)'
                ]
            },
            'estoque_local': {
                'columns': [
                    ('id', 'SERIAL PRIMARY KEY'),
                    ('endereco', 'VARCHAR(100) NOT NULL'),
                ]
            },
            'possuir_estoque': {
                'columns': [
                    ('id_estoque', 'INT NOT NULL'),
                    ('GGREM', 'INT NOT NULL')
                ],
                'constraints': [
                    'FOREIGN KEY (id_estoque) REFERENCES estoque_local(id)',
                    'FOREIGN KEY (GGREM) REFERENCES remedio(id)',
                    'PRIMARY KEY (id_estoque, GGREM)'
                ]
            },
            'receita': {
                'columns': [
                    ('id', 'SERIAL PRIMARY KEY'),
                    ('rg_paciente', 'VARCHAR(20) NOT NULL'),
                    ('GGREM', 'INT NOT NULL'),
                    ('rg_medico', 'VARCHAR(20) NOT NULL'),
                    ('horario', 'VARCHAR(20) NOT NULL'),
                    ('quantidade', 'INT'),
                    ('prontidao', 'VARCHAR(5)')
                ],
                'constraints': [
                    'FOREIGN KEY (rg_paciente) REFERENCES paciente(rg)',
                    'FOREIGN KEY (rg_medico) REFERENCES medico(rg)',
                    'FOREIGN KEY (GGREM) REFERENCES remedio(id)'
                ]
            },
            'movimento_estoque': {
                'columns': [
                    ('id', 'SERIAL'),
                    ('GGREM', 'INT NOT NULL'),
                    ('id_estoque', 'INT NOT NULL'),
                    ('rg_farmaceutico', 'VARCHAR(20) NOT NULL'),
                    ('horario', 'VARCHAR(20) NOT NULL'),
                    ('quantidade', 'INT')
                ],
                'constraints': [
                    'FOREIGN KEY (id_estoque) REFERENCES estoque_local(id)',
                    'FOREIGN KEY (rg_farmaceutico) REFERENCES farmaceutico(rg)',
                    'PRIMARY KEY (id, GGREM)'
                ]
            },
            'spark_action_counts': {
                'columns': [
                    ('entity_action', 'VARCHAR(255) PRIMARY KEY'), # Ex: 'medicine:insert'
                    ('count', 'BIGINT NOT NULL'),
                    ('last_update', 'TIMESTAMP DEFAULT CURRENT_TIMESTAMP')
                ]
            }
        }

    def connect(self):
        """Estabelece a conexão com o banco de dados."""
        try:
            self.conn = psycopg2.connect(
                host=self.host,
                port=self.port,
                dbname=self.dbname,
                user=self.user,
                password=self.password
            )
            self.cur = self.conn.cursor()
            print("Conexão bem-sucedida!")
        except Exception as e:
            print(f"Erro ao conectar ao banco de dados: {e}")

    def create_table(self, table_name):
        """Cria uma tabela no banco de dados, dado o nome da tabela."""
        if self.conn is None:
            print("Conexão não estabelecida. Conecte-se primeiro ao banco de dados.")
            return
        
        if table_name not in self.tables:
            print(f"Tabela '{table_name}' não definida no dicionário.")
            return
        
        try:
            # Construir a string de criação da tabela
            table_def = self.tables[table_name]
            columns = ', '.join([f"{col[0]} {col[1]}" for col in table_def['columns']])
            
            # Adicionar constraints se existirem
            if 'constraints' in table_def:
                constraints = ', ' + ', '.join(table_def['constraints'])
            else:
                constraints = ''
            
            create_table_query = f"""
                CREATE TABLE IF NOT EXISTS {table_name} (
                    {columns}{constraints}
                );
            """
            
            self.cur.execute(create_table_query)
            self.conn.commit()
            print(f"Tabela '{table_name}' criada com sucesso!")
        except Exception as e:
            print(f"Erro ao criar tabela '{table_name}': {e}")
            self.conn.rollback()

    def create_all_tables(self):
        """Cria todas as tabelas, apagando as existentes primeiro."""
        # Ordem inversa da criação para DROP ou usar CASCADE
        drop_order = [
            'movimento_estoque', 'receita', 'possuir_estoque',
            'entregar_paciente', 'estoque_local', 'spark_action_counts', # Adicionar spark_action_counts aqui
            'remedio', 'medico', 'paciente', 'farmaceutico'
        ]
        print("Apagando tabelas existentes...")
        for table_name in drop_order:
            try:
                self.cur.execute(sql.SQL(f"DROP TABLE IF EXISTS {table_name} CASCADE;"))
                self.conn.commit()
                print(f"Tabela '{table_name}' apagada com sucesso.")
            except Exception as e:
                print(f"Erro ao apagar tabela '{table_name}': {e}")
                self.conn.rollback()

        # Ordem específica para garantir que tabelas referenciadas existam primeiro
        creation_order = [
            'farmaceutico', 'paciente', 'medico', 'remedio',
            'estoque_local', 'entregar_paciente',
            'possuir_estoque', 'receita', 'movimento_estoque',
            'spark_action_counts'
        ]
        
        for table_name in creation_order:
            self.create_table(table_name)

    def close(self):
        """Fecha a conexão e o cursor com o banco de dados."""
        if self.cur is not None:
            self.cur.close()
        if self.conn is not None:
            self.conn.close()
        print("Conexão fechada.")


if __name__ == "__main__":
    # Instância da classe
    db = PostgreSQLDatabase(
        host='localhost',
        port='5432',
        dbname='hospital',
        user='replicator',
        password='rep_pass'
    )
    
    # Conecte ao banco de dados
    db.connect()

    # Crie todas as tabelas
    db.create_all_tables()

    # Feche a conexão
    db.close()