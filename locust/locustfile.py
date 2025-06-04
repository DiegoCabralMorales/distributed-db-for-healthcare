from locust import HttpUser, task, between
import random
import os # Para ler os arquivos

NUM_REMEDIOS_POPULADOS_PELO_SCRIPT = 20

class ApiUser(HttpUser):
    wait_time = between(1, 3)
    host = "http://host.docker.internal:8080"

    # Listas para armazenar os RGs lidos dos arquivos
    available_patient_rgs = []
    available_pharmacist_rgs = []

    def on_start(self):
        """
        Chamado quando um usuário virtual (Locust) é iniciado.
        Usamos para carregar dados preexistentes.
        """
        print("Usuário Locust iniciando, carregando RGs...")
        try:
            base_path = os.path.dirname(__file__) # Pega o diretório do locustfile.py
            pacientes_file = os.path.join(base_path, "..", "locust/locust_data_paciente_rgs.txt")
            farmaceuticos_file = os.path.join(base_path, "..", "locust/locust_data_farmaceutico_rgs.txt")

            if os.path.exists(pacientes_file):
                with open(pacientes_file, "r") as f:
                    self.available_patient_rgs = [line.strip() for line in f if line.strip()]
                if self.available_patient_rgs:
                    print(f"Carregados {len(self.available_patient_rgs)} RGs de pacientes.")
                else:
                    print("Arquivo de RGs de pacientes vazio ou não encontrado.")
            else:
                print(f"Arquivo {pacientes_file} não encontrado.")


            if os.path.exists(farmaceuticos_file):
                with open(farmaceuticos_file, "r") as f:
                    self.available_pharmacist_rgs = [line.strip() for line in f if line.strip()]
                if self.available_pharmacist_rgs:
                    print(f"Carregados {len(self.available_pharmacist_rgs)} RGs de farmacêuticos.")
                else:
                    print("Arquivo de RGs de farmacêuticos vazio ou não encontrado.")
            else:
                print(f"Arquivo {farmaceuticos_file} não encontrado.")

        except Exception as e:
            print(f"Erro ao carregar RGs no on_start: {e}")

        if not self.available_patient_rgs:
            print("AVISO: Nenhum RG de paciente carregado. As tarefas de prescrição podem falhar.")
        if not self.available_pharmacist_rgs:
            print("AVISO: Nenhum RG de farmacêutico carregado. As tarefas de prescrição podem falhar.")


    @task(1)
    def create_medicine(self):
        cnpj_num = random.randint(10000000000000, 99999999999999)
        ggrem_num_locust = random.randint(1000000, 9999999)
        self.client.post("/medicine/insert", json={
            "substancia": f"MedicamentoLocust_{ggrem_num_locust}",
            "cnpj": f"{cnpj_num}",
            "laboratorio": f"LabLocust_{random.choice(['Delta', 'Epsilon', 'Gama'])}",
            "ggrem": f"LOCUST{ggrem_num_locust}"
        }, headers={"Content-Type": "application/json"}, name="/medicine/insert")


    @task(2)
    def create_prescription_delivery(self):
        if not self.available_patient_rgs or not self.available_pharmacist_rgs:
            print("Pulando create_prescription_delivery por falta de RGs pré-carregados.")
            return

        patient_rg = random.choice(self.available_patient_rgs)
        pharmacist_rg = random.choice(self.available_pharmacist_rgs)
        medicine_id = random.randint(1, NUM_REMEDIOS_POPULADOS_PELO_SCRIPT)
        quantity = random.randint(1, 4)

        self.client.post("/prescription/insert", json={
            "patientRg": patient_rg,
            "medicineId": medicine_id,
            "pharmacistRg": pharmacist_rg,
            "quantity": quantity
        }, headers={"Content-Type": "application/json"}, name="/prescription/insert")

    @task(4)
    def get_all_medicines(self):
        self.client.get("/medicine", name="/medicine (all)")

    @task(8)
    def get_one_medicine(self):
        med_id = random.randint(1, NUM_REMEDIOS_POPULADOS_PELO_SCRIPT)
        self.client.get(f"/medicine?id={med_id}", name="/medicine?id=[id]")

    @task(3)
    def get_all_prescription_deliveries(self):
        self.client.get("/prescription", name="/prescription (all deliveries)")