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
                    ('rg', 'VARCHAR(20) NOT NULL'),
                    ('GGREM', 'INT NOT NULL'),
                    ('rg_farmaceutico', 'VARCHAR(20) NOT NULL'),
                    ('horario', 'VARCHAR(20) NOT NULL'),
                    ('quantidade', 'INT'),
                    ('FOREIGN KEY (rg) REFERENCES paciente(rg)'),
                    ('FOREIGN KEY (GGREM) REFERENCES remedio(id)'),
                    ('FOREIGN KEY (rg_farmaceutico) REFERENCES farmaceutico(rg)'),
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
                    ('GGREM', 'INT NOT NULL'),
                    ('FOREIGN KEY (id_estoque) REFERENCES estoque_local(id)'),
                    ('FOREIGN KEY (GGREM) REFERENCES remedio(id)'),
                    ('PRIMARY KEY (id_estoque, GGREM)'),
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
                    ('prontidao', 'VARCHAR(5)'),
                    ('FOREIGN KEY (rg_paciente) REFERENCES paciente(rg)'),
                    ('FOREIGN KEY (rg_medico) REFERENCES medico(rg)'),
                    ('FOREIGN KEY (GGREM) REFERENCES remedio(id)'),
                    ('PRIMARY KEY (id)'),
                ]
            },
            'movimento_estoque': {
                'columns': [
                    ('id', 'SERIAL PRIMARY KEY'),
                    ('GGREM', 'INT NOT NULL'),
                    ('id_estoque', 'INT NOT NULL'),
                    ('rg_farmaceutico', 'VARCHAR(20) NOT NULL'),
                    ('horario', 'VARCHAR(20) NOT NULL'),
                    ('quantidade', 'INT'),
                    ('FOREIGN KEY (id_estoque) REFERENCES estoque_local(id)'),
                    ('FOREIGN KEY (rg_farmaceutico) REFERENCES farmaceutico(rg)'),
                    ('PRIMARY KEY (id, GGREM)'),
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
            # Definição da consulta para criação da tabela
            columns = ', '.join([f"{col[0]} {col[1]}" for col in self.tables[table_name]['columns']])
            create_table_query = sql.SQL("""
                CREATE TABLE IF NOT EXISTS {table} (
                    {columns}
                );
            """).format(
                table=sql.Identifier(table_name),
                columns=sql.SQL(columns)
            )
            
            self.cur.execute(create_table_query)
            self.conn.commit()
            print(f"Tabela '{table_name}' criada com sucesso!")
        except Exception as e:
            print(f"Erro ao criar tabela '{table_name}': {e}")

    def create_all_tables(self):
        """Cria todas as tabelas definidas no dicionário."""
        for table_name in self.tables:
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
        host='localhost',  # Pode ser o IP do container
        port='5432',
        dbname='seu_banco',
        user='seu_usuario',
        password='sua_senha'
    )
    
    # Conecte ao banco de dados
    db.connect()

    # Crie todas as tabelas
    db.create_all_tables()

    # Feche a conexão
    db.close()
