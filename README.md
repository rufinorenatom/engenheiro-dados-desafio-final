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

## Solução

1. Instalação do **WSL** (**Ubuntu**) no **Windows**;
2. Instalação e configuração do **Docker Desktop** e **Docker CLI**;
3. Criação do **docker-compose** para configuração e deploy das VMs do **Zookeeper** e **Kafka**;

![Fig. 1 - Containers do Zookeeper e Kafka](/evidencias/zookeepeer_kafka.png)
**Fig. 1** - Containers do Zookeeper e Kafka

4. Configuração das chaves de acesso no **IAM** da **AWS**;
5. Configuração do arquivo **.env_kafka_connect** com as chaves de acesso criadas no passo anterior;
6. Criação dos buckets no **Amazon S3**;

![Fig. 2 - Buckets do Amazon S3](/evidencias/buckets_s3.png)
**Fig. 2** - Buckets do Amazon S3

7. Arquivos de **Sink** foram ajustados para os endereços dos novos **buckets**;
8. Realizado o **build** da imagem do **Kafka-connect**;

![Fig. 3 - Imagem connect-custom criada no Docker](/evidencias/connect_custom_kafka.png)
**Fig. 3** - Imagem **connect-custom** criada no **Docker**

9. Instalação do **PostgreSQL** usando o **docker-composer** e instalação do **DBeaver**;
10. Processamento do **ETL** para criar as tabelas no  **Postgres**;

![Fig. 4 - Tabela de dados do Tesouro IPCA](/evidencias/dados_tesouro_ipca.png)
**Fig. 4** - Tabela de dados do **Tesouro IPCA**

![Fig. 5 - Tabela de dados do Tesouro Pré](/evidencias/dados_tesouro_pre.png)
**Fig. 5** - Tabela de dados do **Tesouro Pré**

11. Inicialização dos tópicos do **Kafka**;

![Fig. 6 - Inicialização Tópicos Kafka](/evidencias/inicializacao_topicos_kafka.png)
**Fig. 6** - Inicialização Tópicos **Kafka**

12. Registro dos conectores do **Kafka Source**;

![Fig. 7 - Verificação Tópicos Kafka](/evidencias/verificacao_topicos_kafka.png)
**Fig. 7** - Verificação Tópicos **Kafka**

13. Configuração do **Sink Connectors** para envio dos dados para o **Amazon S3**;

14. Verificação dos dados enviados para o **Amazon S3**;

![Fig. 8 - Dados do bucket-rrm-01](/evidencias/dados_bucket_rrm-01.png)
**Fig. 8** - Dados do bucket-rrm-01

![Fig. 9 - Dados do bucket-rrm-02](/evidencias/dados_bucket_rrm-02.png)
**Fig. 9** - Dados do bucket-rrm-02

15. Configuração das permissões nos **buckets**;

![Fig. 10 - Permissões do bucket-rrm-01](/evidencias/permissoes_bucket_rrm-01.png)
**Fig. 10** - Permissões do bucket-rrm-01

![Fig. 11 - Permissões do bucket-rrm-02](/evidencias/permissoes_bucket_rrm-02.png)
**Fig. 11** - Permissões do bucket-rrm-02

16. Instalação do **Apache Spark** utilizando o contêiner;

![Fig. 12 - Container Spark](/evidencias/container_spark.png)
**Fig. 12** - Container **Spark**

![Fig. 13 - Log spark-worker](/evidencias/logs_spark_worker.png)
**Fig. 13** - Log spark-worker

17. Acesso **Jupyter Notebook**;

![Fig. 14 - Jupyter Notebook](/evidencias/jupyter_notebook.png)
**Fig. 14** - Acesso **Jupyter Notebook**

18. Upload do arquivo etl-spark.ipynb;
19. Ao executar o **notebook**, ocorreram erros para carregar os dados do **Amazon S3**. A solução foi alterar todas as URIs do S3 para: **s3a://bucket-rrm-XX/**;
20. Após a execução do notebook, os dados foram criados no **Amazon S3** para as camadas **Silver** e **Gold**;

![Fig. 15 - Camada Silver (processed-data) e Gold (analytics) criadas no Amazon S3](/evidencias/silver_gold_s3.png)
**Fig. 15** - Camada **Silver** (processed-data) e **Gold** (analytics) criadas no **Amazon S3**

21. Leitura na camada **Bronze**;

![Fig. 16 - Resultado da leitura na camada Bronze](/evidencias/leitura_camada_bronze.png)
**Fig. 16** - Resultado da leitura na camada **Bronze**

22. Transformação na camada **Silver**;

![Fig. 17 - Transformação dos dados na camada Silver](/evidencias/transformacao_camada_silver.png)
**Fig. 17** - Transformação dos dados na camada **Silver**

23. Agregação dos dados na camada **Gold**;

![Fig. 18 - Agregação dos dados na camada Gold](/evidencias/agregacao_camada_gold.png)
**Fig. 18** - Agregação dos dados na camada **Gold**

### Conclusão

Compreender o funcionamento do processo de ETL e das pipelines foi fundamental para a execução do desafio. Apesar das dificuldades encontradas, foi possível resolver os problemas de forma rápida e assertiva. O uso das ferramentas foi simples e intuitivo para quem já domina os principais aspectos da programação. Alguns pontos foram mais difíceis de resolver e demandaram mais experiência para obter a solução adequada.

A implementação das funcionalidades cumpriu o propósito do desafio e os resultados foram satisfatórios, atingindo o objetivo proposto. Como pontos de melhoria, destaco a organização da estrutura de pastas e arquivos para evitar confusões e erros durante a execução. Além disso, a documentação detalhada de cada etapa do processo pode facilitar futuras manutenções e aprimoramentos.

Em resumo, o desafio proporcionou uma excelente oportunidade para aprofundar conhecimentos em ETL e pipelines, e a experiência adquirida será valiosa para projetos futuros.