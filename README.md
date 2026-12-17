# Bootcamp Engenheiro de Dados

### Objetivo
O tema do projeto é a construção de **Pipelines ETL** com integração **Kafka** com banco de dados **PostgreSQL** usando **Kafka Connect** e entrega em **Data Lake**. Todos os serviços que compõe o **Kafka** e o **PostgreSQL**, que servirá de fonte de dados, serão implantados com **docker-compose**.

Portanto, será desenvolvida uma solução prática de **Engenharia de Dados** que implemente a criação de **Pipelines ETL** utilizando o modelo **Bronze**, **Silver** e **Gold**, processados com **Apache Spark SQL API** e integrados a um **Data Lake** no **Amazon S3** via **Kafka Connect**.

### Requisitos

1. **Pipeline Bronze (Ingestão Bruta)**

    - Fonte de Dados: arquivo **JSON** fornecido (com sujeiras e duplicações);
    - Ferramenta: **Spark SQL** para carregar os dados e criar uma tabela temporária ou persistente (formato **Parquet** ou **Delta**);
    - Processamento: carregar dados brutos para a camada **Bronze**, sem transformação além da validação do esquema em um banco de dados **PostgreSQL**.

2. **Pipeline Silver (Limpeza e Transformação)**

    - Fonte de dados: Tabela **Bronze**;
    - Ferramenta: **Spark SQL** para limpeza e transformação;
    - Processamento:
        - Remover duplicações;
        - Tratar dados ausentes (ex.: preencher valores nulos ou descartar registros inválidos);
        - Ajustar colunas para um formato consistente (ex.: normalizar nomes);
        - Salvar os dados limpos em uma tabela **Silver** em um banco de dados **PostgreSQL**.

3. **Pipeline Gold (Agregação e Enriquecimento)**

    - Fonte de dados: Tabela **Silver**;
    - Ferramenta: **Spark SQL** para realizar agregações e cálculos;
    - Processamento:
        - Gerar métricas agregadas (ex.: número de usuários ativos, média de idade);
        - Criar a camada **Gold** contendo dados prontos para consumo analítico em um banco de dados **PostgreSQL**

### Entregáveis

1. Screenshots que comprovem as tabelas carregadas no **PostgreSQL**;
2. Screenshots ou **logs** que comprovem os códigos **Spark** para os pipelines (incluindo consultas **Spark SQL**);
3. Screenshots ou **logs** que comprovem os dados processados no **Amazon S3** organizados e particionados.
