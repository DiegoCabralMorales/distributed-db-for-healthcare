from locust import HttpUser, task, between
import random

class ApiUser(HttpUser):
    # Define o tempo (em segundos) que um usuário espera entre as tarefas
    wait_time = between(1, 3) # Espera entre 1 e 3 segundos

    # Define o host base da API. Usamos host.docker.internal
    # porque o Locust rodará em Docker e precisa acessar o backend
    # que está rodando no host (sua máquina) na porta 8080.
    host = "http://host.docker.internal:8080"

    @task(1) # A tarefa 'create_medicine' tem peso 1 (será chamada com frequência)
    def create_medicine(self):
        cnpj_num = random.randint(10000000000000, 99999999999999)
        ggrem_num = random.randint(10000, 99999)

        self.client.post("/medicine/insert", json={
            "substancia": f"Remedio_{ggrem_num}",
            "cnpj": f"{cnpj_num}",
            "laboratorio": f"Lab_{random.choice(['A', 'B', 'C'])}",
            "ggrem": f"{ggrem_num}"
        }, headers={"Content-Type": "application/json"})

    @task(2) # A tarefa 'create_prescription' tem peso 2 (será chamada 2x mais)
    def create_prescription(self):
        patient_rg = random.randint(1000000, 9999999)
        medicine_id = random.randint(1, 10) # Ajuste se precisar de IDs específicos
        pharma_rg = random.randint(1000, 9999)
        quantity = random.randint(1, 5)

        self.client.post("/prescription/insert", json={
            "patientRg": f"{patient_rg}",
            "medicineId": medicine_id,
            "pharmacistRg": f"CRF{pharma_rg}",
            "quantity": quantity
        }, headers={"Content-Type": "application/json"})

    # Você pode adicionar mais tarefas @task para outras rotas (GETs, etc.)
    # @task(1)
    # def get_medicines(self):
    #     self.client.get("/medicine")