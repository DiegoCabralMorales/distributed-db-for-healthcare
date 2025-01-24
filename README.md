[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/DZMiT5I-)
<img src="https://imagens.usp.br/wp-content/uploads/USP-Bras%C3%A3o.jpg" alt="Logo da Instituição" style="width: 50px; height: auto; margin-right: 20px;">

# Manipulação Distribuída de Dados de um Sistema de Saúde
## Projeto da Disciplina: Sistemas Distribuídos
  
<img src="./img/example.png" alt="Exemplo estrutural do banco de dados a ser gerenciado" style="max-width: 50%; height: auto;">

# Especificação

Os grupos deverão desenvolver uma modelagem de um banco de dados para gestão de medicamentos disponíveis gratuitamente pelo [SUS / ANVISA](https://www.gov.br/anvisa/pt-br/assuntos/medicamentos/cmed/precos). Cada grupo ficará responsável por modelar o banco de dados utilizando um tipo de modelo de armazenamento de dados (Relacional, Orientado a Documento, Orientado a Coluna, Chave Valor e Orientado a Grafos). Os bancos de dados deverão ser o PostgreSQL, MongoDB, Cassandra, Redis, OrientDB, e o grupo pode escolher um deles.
Adicionalmente, o Apache Kafka deve ser utilizado para conexão com o banco de dados e gerenciamento de filas de requisições. Rotinas de processamento distribuído devem ser desenvolvidas, utilizando uma das seguintes ferramentas do grupo Apache, como Hadoop, Spark, Drill ou Storm. A escolha de qual ferramenta utilizar fica a critério do grupo.
O fluxo de processamento deverá ser realizado por meio de requisições aos dados armazenados no banco de dados por meio do Apache Kafka. Um monitoramento da sua aplicação deve ser realizado através das ferramentas sugeridas. Outro ponto para ressalva, são as ferramentas para teste de carga. Essas tem o propósito de testar a escalabilidade das aplicações desenvolvidas pelos grupos.

O detalhamento das ferramentas sugeridas e maiores informações podem ser encontradas na [página do e-disciplinas](https://edisciplinas.usp.br/mod/assign/view.php?id=5595547).

# Acesso à VMs

Abaixo, seguem informações de login e senha para que o grupo possa acessar a VM disponível para a realização do projeto.

**login: gsdgrad14**

**senha: TBinT3m14**
 
O acesso via SSH pode ser feito seguindo:

```bash
ssh <login>@andromeda.lasdpc.icmc.usp.br -p porta
```

Com esta VM, o Docker pode ser utilizado, junto da criação do projeto da disciplina. 

O login do seu grupo tem poder de root, de modo que vocês podem instalar e configurar o que precisam. O Docker já está configurado para uso e não precisa ser instalado. Em caso de qualquer dúvida ou dificuldade de acesso, consultar o monitor PAE, felipe.tavoni@usp.br. 
