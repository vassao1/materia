# materia  - o data lakehouse do wikimedia

Projeto de estudo de um data lakehouse em tempo real rodando 100% localmente, consumindo as edições ao vivo da Wikimedia e processando tudo com serviços da AWS emulados no LocalStack.

A ideia aqui foi montar o fluxo inteiro na mão, da ingestão até o SQL analítico, para entender na prática como funcionam streaming, arquitetura orientada a eventos, infraestrutura como código e formato colunar.

## Como funciona o fluxo

```text
Wikimedia SSE (stream ao vivo)
      │
      ▼
Producer (Python) ──► Kinesis Data Streams      
                            │
                            ▼
                    Lambda Bronze (PyArrow)
                            │
                            ▼
              S3 Bronze (Parquet + Snappy)
                            │
                            ▼
                    Lambda Silver (PyArrow)
                            │
                            ▼
              S3 Silver (limpo e enriquecido)
                            │
                            ▼
                 DuckDB (SQL direto no S3)
```

### Resumo de cada parte
- **Infraestrutura (`infra/`):** Provisionada com Terraform apontando para o LocalStack. Cria os buckets S3, o stream Kinesis, a role IAM da Lambda, as duas funções Lambda e seus gatilhos.
- **Ingestão (`producer/`):** Conecta no stream SSE da Wikimedia (`recentchange`), filtra eventos do tipo *edit* e *new*, normaliza os campos e envia em lotes de 50 registros para o Kinesis.
- **Camada Bronze (`lambdas/bronze/`):** Acionada em micro-lotes pelo Kinesis (até 100 registros ou janela de 5s). Aplica um schema fixo com PyArrow e grava em Parquet (compressão Snappy) no S3 usando particionamento Hive em UTC (`edits/year=YYYY/month=MM/day=DD/hour=HH/`).
- **Camada Silver (`lambdas/silver/`):** Acionada automaticamente pelo S3 sempre que um parquet novo cai no bucket bronze. Remove duplicatas dentro do lote, converte o timestamp para UTC e adiciona classificações úteis para análise (porte da edição, direção adição/remoção, projeto Wikimedia e um sinalizador simples de possível vandalismo).
- **Análise (`analytics/`):** Scripts usando DuckDB para rodar queries SQL direto nos arquivos Parquet do S3 local, sem precisar baixar os arquivos.

## Pré-requisitos e como rodar localmente
- Docker e Docker Compose
- Terraform
- Python 3.12+
- Token gratuito do LocalStack (plano Hobby em app.localstack.cloud)

### 1. Configurar o ambiente e subir o LocalStack
Crie um arquivo `.env` na raiz (baseado no `.envEXAMPLE`) com seu token:
```env
LOCALSTACK_AUTH_TOKEN=seu_token_aqui
```

Suba o container:
```powershell
docker compose up -d
```

### 2. Criar o ambiente virtual Python e instalar dependências
```powershell
python -m venv .venv
.\.venv\Scripts\activate
pip install -r producer/requirements.txt
pip install -r analytics/requirements.txt
```

### 3. Empacotar as Lambdas (Linux / Python 3.12)
Como as Lambdas rodam em containers Linux no LocalStack e o `pyarrow` tem binários compilados, o empacotamento baixa a versão Linux (`manylinux2014_x86_64`) antes de gerar os `.zip`:

```powershell
# Lambda Bronze
pip install pyarrow --target lambdas/bronze/build --platform manylinux2014_x86_64 --implementation cp --python-version 3.12 --only-binary=:all:
Copy-Item lambdas/bronze/handler.py lambdas/bronze/build/
python -c "import shutil; shutil.make_archive('lambdas/bronze/bronze_lambda', 'zip', 'lambdas/bronze/build')"

# Lambda Silver (reaproveitando o build do pyarrow)
Copy-Item lambdas/bronze/build lambdas/silver/build -Recurse -Force
Copy-Item lambdas/silver/handler.py lambdas/silver/build/ -Force
python -c "import shutil; shutil.make_archive('lambdas/silver/silver_lambda', 'zip', 'lambdas/silver/build')"
```

### 4. Subir a infraestrutura com Terraform
```powershell
cd infra
terraform init
terraform apply
cd ..
```

### 5. Rodar o Producer e consultar os dados
Inicie o producer por alguns segundos (ou minutos) para alimentar o stream e aperte `Ctrl+C` quando quiser parar:
```powershell
python producer/producer.py
```

Depois, rode as análises no DuckDB:
```powershell
python analytics/bronze_query.py
python analytics/silver_query.py
```

## Limitações conhecidas e próximos passos

Por ser um ambiente local de estudo, existem alguns pontos que seriam diferentes em produção e que ficam como próximas melhorias:
- **Small files:** gravar lotes de até 100 eventos gera muitos arquivos Parquet pequenos (~6 KB). Em produção, o ideal seria usar Kinesis Data Firehose com buffer maior ou uma rotina de compactação (ou Iceberg/Delta).
- **Deduplicação global:** hoje a Silver remove duplicatas apenas dentro do mesmo arquivo. Para deduplicação global, seria necessário persistir o ID único do evento da Wikimedia (`meta.id`) e fazer merge entre arquivos.
- **Tratamento de falhas nas Lambdas:** adicionar uma Dead Letter Queue (SQS) e limite de retries para isolar registros malformados.
- **Particionamento por *event time*:** usar o timestamp do próprio evento da Wikipédia para montar a partição Hive, em vez do horário em que a Lambda processou o lote.
- **Testes unitários:** adicionar testes com `pytest` para as funções de parsing e transformação.
