import psycopg2
from psycopg2 import sql
import random
from faker import Faker
from datetime import datetime, timedelta

# Reutiliza a classe PostgreSQLDatabase do cria_tabelas.py
# Para manter populate_db.py autocontido, copiamos a classe.
class PostgreSQLDatabase:
    def __init__(self, host, port, dbname, user, password):
        self.host = host
        self.port = port
        self.dbname = dbname
        self.user = user
        self.password = password
        self.conn = None
        self.cur = None

        self.tables = {
            'farmaceutico': {
                'columns': [('rg', 'VARCHAR(20) PRIMARY KEY'), ('nome', 'VARCHAR(100) NOT NULL')]
            },
            'paciente': {
                'columns': [('rg', 'VARCHAR(20) PRIMARY KEY'), ('nome', 'VARCHAR(100) NOT NULL')]
            },
            'medico': {
                'columns': [('rg', 'VARCHAR(20) PRIMARY KEY'), ('nome', 'VARCHAR(100) NOT NULL')]
            },
            'remedio': {
                'columns': [
                    ('id', 'SERIAL PRIMARY KEY'), ('tarja', 'VARCHAR(100)'), ('substancia', 'VARCHAR(100)'),
                    ('cnpj', 'VARCHAR(100)'), ('laboratorio', 'VARCHAR(100)'), ('ggrem', 'VARCHAR(100)'),
                    ('registro', 'VARCHAR(100)'), ('earn1', 'VARCHAR(100)'), ('earn2', 'VARCHAR(100)'),
                    ('earn3', 'VARCHAR(100)'), ('apresentacao', 'VARCHAR(100)'), ('classe_terapeutica', 'VARCHAR(100)'),
                    ('tipo_produto', 'VARCHAR(100)'), ('regime_produto', 'VARCHAR(100)'),
                ]
            },
            'entregar_paciente': {
                'columns': [
                    ('id', 'SERIAL PRIMARY KEY'), ('rg_paciente', 'VARCHAR(20) NOT NULL'), ('GGREM', 'INT NOT NULL'),
                    ('rg_farmaceutico', 'VARCHAR(20) NOT NULL'), ('horario', 'VARCHAR(20) NOT NULL'), ('quantidade', 'INT')
                ],
                'constraints': [
                    'FOREIGN KEY (rg_paciente) REFERENCES paciente(rg)',
                    'FOREIGN KEY (GGREM) REFERENCES remedio(id)',
                    'FOREIGN KEY (rg_farmaceutico) REFERENCES farmaceutico(rg)'
                ]
            },
            'estoque_local': {
                'columns': [('id', 'SERIAL PRIMARY KEY'), ('endereco', 'VARCHAR(100) NOT NULL')]
            },
            'possuir_estoque': {
                'columns': [('id_estoque', 'INT NOT NULL'), ('GGREM', 'INT NOT NULL')],
                'constraints': [
                    'FOREIGN KEY (id_estoque) REFERENCES estoque_local(id)',
                    'FOREIGN KEY (GGREM) REFERENCES remedio(id)',
                    'PRIMARY KEY (id_estoque, GGREM)'
                ]
            },
            'receita': {
                'columns': [
                    ('id', 'SERIAL PRIMARY KEY'), ('rg_paciente', 'VARCHAR(20) NOT NULL'), ('GGREM', 'INT NOT NULL'),
                    ('rg_medico', 'VARCHAR(20) NOT NULL'), ('horario', 'VARCHAR(20) NOT NULL'), ('quantidade', 'INT'), ('prontidao', 'VARCHAR(5)')
                ],
                'constraints': [
                    'FOREIGN KEY (rg_paciente) REFERENCES paciente(rg)',
                    'FOREIGN KEY (rg_medico) REFERENCES medico(rg)',
                    'FOREIGN KEY (GGREM) REFERENCES remedio(id)'
                ]
            },
            'movimento_estoque': {
                'columns': [
                    ('id', 'SERIAL'), ('GGREM', 'INT NOT NULL'), ('id_estoque', 'INT NOT NULL'),
                    ('rg_farmaceutico', 'VARCHAR(20) NOT NULL'), ('horario', 'VARCHAR(20) NOT NULL'), ('quantidade', 'INT')
                ],
                'constraints': [
                    'FOREIGN KEY (id_estoque) REFERENCES estoque_local(id)',
                    'FOREIGN KEY (rg_farmaceutico) REFERENCES farmaceutico(rg)',
                    'PRIMARY KEY (id, GGREM)'
                ]
            },
            'spark_action_counts': {
                'columns': [
                    ('entity_action', 'VARCHAR(255) PRIMARY KEY'),
                    ('count', 'BIGINT NOT NULL'),
                    ('last_update', 'TIMESTAMP DEFAULT CURRENT_TIMESTAMP')
                ]
            }
        }

    def connect(self):
        try:
            self.conn = psycopg2.connect(
                host=self.host, port=self.port, dbname=self.dbname, user=self.user, password=self.password
            )
            self.cur = self.conn.cursor()
            print("Conexão bem-sucedida!")
        except Exception as e:
            print(f"Erro ao conectar ao banco de dados: {e}")
            raise # Re-lança o erro para parar o script

    def query(self, query_text, params=None):
        try:
            self.cur.execute(query_text, params)
            if self.cur.description: # Se for um SELECT
                return self.cur.fetchall()
            self.conn.commit()
            return [] # Para INSERT/UPDATE/DELETE
        except Exception as e:
            print(f"Erro na query: {query_text} com params {params}: {e}")
            self.conn.rollback()
            raise # Re-lança o erro

    def close(self):
        if self.cur is not None:
            self.cur.close()
        if self.conn is not None:
            self.conn.close()
        print("Conexão fechada.")

# --- Configurações do Banco de Dados ---
DB_HOST = 'localhost'
DB_PORT = '5432'
DB_NAME = 'hospital'
DB_USER = 'replicator'
DB_PASS = 'rep_pass'

# --- Instância do Faker ---
fake = Faker('pt_BR')

# --- Funções de População ---

def generate_rg():
    return fake.unique.numerify('##.###.###-#')

def generate_cnpj():
    return fake.unique.numerify('##.###.###/####-##')

def populate_farmaceuticos(db: PostgreSQLDatabase, num_farmaceuticos: int) -> list[str]:
    print(f"Populando {num_farmaceuticos} farmacêuticos...")
    rgs = []
    for _ in range(num_farmaceuticos):
        rg = generate_rg()
        nome = fake.name()
        try:
            db.query("INSERT INTO farmaceutico (rg, nome) VALUES (%s, %s)", (rg, nome))
            rgs.append(rg)
        except psycopg2.errors.UniqueViolation:
            print(f"RG {rg} já existe, gerando outro...")
            continue
    print(f"Concluído: {len(rgs)} farmacêuticos adicionados.")
    return rgs

def populate_pacientes(db: PostgreSQLDatabase, num_pacientes: int) -> list[str]:
    print(f"Populando {num_pacientes} pacientes...")
    rgs = []
    for _ in range(num_pacientes):
        rg = generate_rg()
        nome = fake.name()
        try:
            db.query("INSERT INTO paciente (rg, nome) VALUES (%s, %s)", (rg, nome))
            rgs.append(rg)
        except psycopg2.errors.UniqueViolation:
            print(f"RG {rg} já existe, gerando outro...")
            continue
    print(f"Concluído: {len(rgs)} pacientes adicionados.")
    return rgs

def populate_medicos(db: PostgreSQLDatabase, num_medicos: int) -> list[str]:
    print(f"Populando {num_medicos} médicos...")
    rgs = []
    for _ in range(num_medicos):
        rg = generate_rg()
        nome = fake.name()
        try:
            db.query("INSERT INTO medico (rg, nome) VALUES (%s, %s)", (rg, nome))
            rgs.append(rg)
        except psycopg2.errors.UniqueViolation:
            print(f"RG {rg} já existe, gerando outro...")
            continue
    print(f"Concluído: {len(rgs)} médicos adicionados.")
    return rgs

def populate_remedios(db: PostgreSQLDatabase, num_remedios: int) -> list[int]:
    print(f"Populando {num_remedios} remédios...")
    ids = []
    tarjas = ["Tarja Preta", "Tarja Vermelha", "Sem Tarja"]
    apresentacoes = ["Comprimido 500mg", "Gotas 200mg/mL", "Xarope 100mL", "Injetável 1mL"]
    tipos_produto = ["Referência", "Genérico", "Similar"]
    regimes_produto = ["Não Controlado", "Comum"] # Adicione mais se necessário

    for _ in range(num_remedios):
        substancia = fake.unique.word().capitalize() + " " + fake.word() # Ex: "Paracetamol", "Dipirona"
        cnpj = generate_cnpj()
        laboratorio = fake.company()
        ggrem = fake.unique.numerify('#############') # 13 dígitos
        registro = fake.unique.numerify('#.####.####.###-#') # ANVISA format
        tarja = random.choice(tarjas)
        apresentacao = random.choice(apresentacoes)
        classe_terapeutica = fake.bs() # Business Service como classe terapêutica genérica
        tipo_produto = random.choice(tipos_produto)
        regime_produto = random.choice(regimes_produto)
        
        try:
            # RETURNING id é crucial para pegar o ID gerado pelo SERIAL
            result = db.query(
                "INSERT INTO remedio (tarja, substancia, cnpj, laboratorio, ggrem, registro, apresentacao, classe_terapeutica, tipo_produto, regime_produto) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
                (tarja, substancia, cnpj, laboratorio, ggrem, registro, apresentacao, classe_terapeutica, tipo_produto, regime_produto)
            )
            if result:
                ids.append(result[0][0]) # O ID está na primeira linha, primeira coluna do resultado
        except psycopg2.errors.UniqueViolation:
            print(f"GGREM {ggrem} já existe, gerando outro para remédio...")
            continue
    print(f"Concluído: {len(ids)} remédios adicionados.")
    return ids

def populate_estoque_local(db: PostgreSQLDatabase, num_estoques: int) -> list[int]:
    print(f"Populando {num_estoques} estoques locais...")
    ids = []
    for _ in range(num_estoques):
        endereco = fake.address()
        result = db.query("INSERT INTO estoque_local (endereco) VALUES (%s) RETURNING id", (endereco,))
        if result:
            ids.append(result[0][0])
    print(f"Concluído: {len(ids)} estoques locais adicionados.")
    return ids

def populate_possuir_estoque(db: PostgreSQLDatabase, estoque_ids: list[int], remedio_ids: list[int], num_registros: int):
    print(f"Populando {num_registros} registros de posse de estoque...")
    if not estoque_ids or not remedio_ids:
        print("IDs de estoque ou remédios vazios. Pulando posse de estoque.")
        return
    
    added_pairs = set() # Para garantir chaves primárias únicas
    for _ in range(num_registros):
        id_estoque = random.choice(estoque_ids)
        ggrem = random.choice(remedio_ids)
        
        pair = (id_estoque, ggrem)
        if pair in added_pairs:
            continue # Evita duplicatas se já adicionado nesta sessão

        try:
            db.query("INSERT INTO possuir_estoque (id_estoque, GGREM) VALUES (%s, %s)", (id_estoque, ggrem))
            added_pairs.add(pair)
        except psycopg2.errors.UniqueViolation:
            # Já existe no DB de uma execução anterior, ignore
            continue
    print(f"Concluído: {len(added_pairs)} registros de posse de estoque adicionados/atualizados.")

def populate_entregar_paciente(db: PostgreSQLDatabase, paciente_rgs: list[str], remedio_ids: list[int], farmaceutico_rgs: list[str], num_entregas: int):
    print(f"Populando {num_entregas} entregas a pacientes...")
    if not paciente_rgs or not remedio_ids or not farmaceutico_rgs:
        print("IDs de paciente, remédios ou farmacêuticos vazios. Pulando entregas a pacientes.")
        return
    
    for _ in range(num_entregas):
        rg_paciente = random.choice(paciente_rgs)
        ggrem = random.choice(remedio_ids)
        rg_farmaceutico = random.choice(farmaceutico_rgs)
        quantidade = random.randint(1, 5)
        horario = fake.date_time_between(start_date="-1y", end_date="now").strftime("%Y-%m-%d %H:%M:%S")
        
        db.query(
            "INSERT INTO entregar_paciente (rg_paciente, GGREM, rg_farmaceutico, horario, quantidade) VALUES (%s, %s, %s, %s, %s)",
            (rg_paciente, ggrem, rg_farmaceutico, horario, quantidade)
        )
    print(f"Concluído: {num_entregas} entregas a pacientes adicionadas.")

def populate_receitas(db: PostgreSQLDatabase, paciente_rgs: list[str], remedio_ids: list[int], medico_rgs: list[str], num_receitas: int):
    print(f"Populando {num_receitas} receitas...")
    if not paciente_rgs or not remedio_ids or not medico_rgs:
        print("IDs de paciente, remédios ou médicos vazios. Pulando receitas.")
        return
    
    prontidao_options = ["sim", "nao"]

    for _ in range(num_receitas):
        rg_paciente = random.choice(paciente_rgs)
        ggrem = random.choice(remedio_ids)
        rg_medico = random.choice(medico_rgs)
        quantidade = random.randint(1, 5)
        horario = fake.date_time_between(start_date="-1y", end_date="now").strftime("%Y-%m-%d %H:%M:%S")
        prontidao = random.choice(prontidao_options)

        db.query(
            "INSERT INTO receita (rg_paciente, GGREM, rg_medico, horario, quantidade, prontidao) VALUES (%s, %s, %s, %s, %s, %s)",
            (rg_paciente, ggrem, rg_medico, horario, quantidade, prontidao)
        )
    print(f"Concluído: {num_receitas} receitas adicionadas.")

def populate_movimento_estoque(db: PostgreSQLDatabase, remedio_ids: list[int], estoque_ids: list[int], farmaceutico_rgs: list[str], num_movimentos: int):
    print(f"Populando {num_movimentos} movimentos de estoque...")
    if not remedio_ids or not estoque_ids or not farmaceutico_rgs:
        print("IDs de remédios, estoque ou farmacêuticos vazios. Pulando movimentos de estoque.")
        return
    
    for _ in range(num_movimentos):
        ggrem = random.choice(remedio_ids)
        id_estoque = random.choice(estoque_ids)
        rg_farmaceutico = random.choice(farmaceutico_rgs)
        quantidade = random.randint(1, 10)
        horario = fake.date_time_between(start_date="-1y", end_date="now").strftime("%Y-%m-%d %H:%M:%S")

        db.query(
            "INSERT INTO movimento_estoque (GGREM, id_estoque, rg_farmaceutico, horario, quantidade) VALUES (%s, %s, %s, %s, %s)",
            (ggrem, id_estoque, rg_farmaceutico, horario, quantidade)
        )
    print(f"Concluído: {num_movimentos} movimentos de estoque adicionados.")


if __name__ == "__main__":
    db = PostgreSQLDatabase(
        host=DB_HOST, port=DB_PORT, dbname=DB_NAME, user=DB_USER, password=DB_PASS
    )
    
    try:
        db.connect()

        # --- Definir quantidades de dados a serem gerados ---
        NUM_PACIENTES = 10
        NUM_FARMACEUTICOS = 5
        NUM_MEDICOS = 5
        NUM_REMEDIOS = 20
        NUM_ESTOQUES = 3
        
        # Dados que dependem de outras tabelas
        NUM_POSSUIR_ESTOQUE = 15 # Registros de qual remédio está em qual estoque
        NUM_ENTREGAS_PACIENTE = 30
        NUM_RECEITAS = 25
        NUM_MOVIMENTOS_ESTOQUE = 50

        # --- População das tabelas sem chaves estrangeiras de entrada ---
        print("\n--- Populando Tabelas Base ---")
        farmaceutico_rgs = populate_farmaceuticos(db, NUM_FARMACEUTICOS)
        paciente_rgs = populate_pacientes(db, NUM_PACIENTES)
        medico_rgs = populate_medicos(db, NUM_MEDICOS)
        remedio_ids = populate_remedios(db, NUM_REMEDIOS)
        estoque_ids = populate_estoque_local(db, NUM_ESTOQUES)

        # --- População das tabelas com chaves estrangeiras ---
        print("\n--- Populando Tabelas Dependentes ---")
        populate_possuir_estoque(db, estoque_ids, remedio_ids, NUM_POSSUIR_ESTOQUE)
        populate_entregar_paciente(db, paciente_rgs, remedio_ids, farmaceutico_rgs, NUM_ENTREGAS_PACIENTE)
        populate_receitas(db, paciente_rgs, remedio_ids, medico_rgs, NUM_RECEITAS)
        populate_movimento_estoque(db, remedio_ids, estoque_ids, farmaceutico_rgs, NUM_MOVIMENTOS_ESTOQUE)
        
        print("\n--- População do Banco de Dados Concluída! ---")

        # Salvar RGs para o Locust usar
        if paciente_rgs:
            with open("locust/locust_data_paciente_rgs.txt", "w") as f:
                for rg in paciente_rgs:
                    f.write(f"{rg}\n")
            print("RGs de pacientes salvos em locust/locust_data_paciente_rgs.txt")

        if farmaceutico_rgs:
            with open("locust/locust_data_farmaceutico_rgs.txt", "w") as f:
                for rg in farmaceutico_rgs:
                    f.write(f"{rg}\n")
            print("RGs de farmacêuticos salvos em locust/locust_data_farmaceutico_rgs.txt")


    except Exception as e:
        print(f"Ocorreu um erro durante a população do banco: {e}")
    finally:
        db.close()