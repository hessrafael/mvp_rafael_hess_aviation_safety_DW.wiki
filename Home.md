# Projeto de Construção de Pipeline de Dados para BI na Nuvem - Pós PUC-Rio - Julho de 2024
## Autor: Rafael Hess Almaleh
### Descrição: 

O presente projeto destina-se à construção de pipeline de dados para construção de estrutura de BI, permitindo realização de consultas de negócio.

Os dados escolhidos para análise foram extraídos da Aviation Safety Network, uma rede colaborativa para reporte de acidentes aéreos no mundo inteiro. Foram escolhidos os dados dos anos de 2023 e 2024 para análise

## Objetivo

O objetivo deste projeto era conseguir realizar análises sobre os acidentes aéreos ocorridos no mundo todo entre 2023 e 2024. Dentre as perguntas que queremos responder, temos as seguintes:

* Qual as top 5 regiões com maior quantidade de acidentes em 2023?
* Qual a idade média das aeronaves que se acidentaram em 2024?
* Em quais países são fabricadas as aeronaves que mais se acidentaram em 2023 e 2024?
* Quais são as aeronaves que mais se acidentaram em 2023 e 2024?
* Qual a fase de voo com mais acidentes por região?
* Quantas vítimas fatais tivemos por ano?
* De quais países são as companhias aéreas mais fatais?

## Coleta

Para conseguir responder as perguntas-objetivo do nosso trabalho, o primeiro passo era conseguir acesso ao um dataset sobre acidentes aéreos. Para isso, utilizou-se os dados presentes no site https://asn.flightsafety.org/ (Aviation Safety Network).

Foi desenvolvido um scraper (presente no arquivo accidents_scraper.py) para extrair 3 arquivos CSV, explicados a seguir:

### Arquivo **accidents_data.csv**

Trazendo as seguintes informações sobre os acidentes aéreos:
* "Index:" - Valor único por acidente aéreo na base
* "Date:" - Data de ocorrência do acidente aéreo
* "Time:" - Horário de ocorrência do acidente aéreo
* "Type:" - O modelo da aeronave
* "Type Code:" - O código do modelo da aeronave
* "Owner/operator:" - O dono ou operador da aeronave
* "Registration:" - O código de registro da aeronave
* "MSN:" - O código de série do fabricante
* "Year of manufacture:" - O ano de manufatura da aeronave
* "Engine model:" - O modelo do motor
* "Total airframe hrs:" - A quantidade de horas de voo da aeronave
* "Cycles:" - O número de voos da aeronave
* "Fatalities:" - O número de vítimas que estavam na aeronave
* "Other fatalities:" - O número de vítimas que não estavam na aeronave
* "Aircraft damage:" - O dano ocorrido na aeronave
* "Category:" - A categoria do acidente
* "Location:" - O local onde ocorreu o acidente
* "Phase:" - A fase de voo quando ocorreu o acidente
* "Nature:" - A natureza do voo
* "Departure airport:" - O aeroporto de partida
* "Destination airport:" - O aeroporto de destino
* "Investigating agency:" - A agencia encarregada pela investigação
* "Confidence Rating:" - O índice de confiança das informações

### Arquivo **countries_data.csv**
Este arquivo traz informações sobre as diferentes regiões do mundo onde um acidente pode ocorrer. Composto de:
* "Country Name" - O nome do país ou região do mundo
* "Country Code" - O código do país ou região do mundo

Foi necessária a construção deste arquivo pois as informações sobre os países e regiões são apresentadas de maneira diferentes na informação sobre acidentes e na informação sobre os modelos de aeronaves

### Arquivo **aircrafts_data.csv**
Este arquivo traz informações sobre as aeronaves de todo o mundo. Cada aeronave possui os seguintes atributos:
* "Aircraft Name" - O nome do modelo da aeronave
* "Aircraft Code" - O código do modelo de uma aeronave
* "Year of First Flight" - O ano do primeiro voo deste modelo de aeronave
* "Manufacturer Country" - O país ou região que fabrica esta aeronave

Os CSVs foram construídos e salvos na nuvem em um drive público presente em [Arquivos CSV](https://drive.google.com/drive/folders/1oI54T9iTgmrHUMdUjaBo9SPe1VtoVbfS?usp=drive_link).

É a partir deste link que o pipeline de dados recupera os arquivos para processamento na nuvem.

Nas imagens a seguir, podemos ver que os dados extraídos via scraping estão bem "sujos", o que é esperado dado que eles não são oriundos de uma base de dados e sim de uma página web.

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/bc9a549c-80a4-4d3c-80b4-623569b24e65)
_Captura de tela mostrando o arquivo accidents_data.csv_

## Modelagem de Dados e do Problema e Catalogo de Dados por Camada
Uma vez apresentado o problema e os arquivos de origem, vamos falar um pouco sobre a modelagem.

Falando de infraestrutura, vamos utilizar a solução Databricks Community para realizar as operações em Nuvem. Esta solução permite a criação gratuita de clusters simples com 15GB de RAM. Vamos utilizar PySpark, Delta Tables e SQL para realizar as análises.

Falando agora de dados, vimos na seção de Coletas que eles possuem um certo nível de sujeira que precisamos tratar. Assim, vamos trabalhar numa estrutura de 3 camadas de Dados: Bronze, Silver e Gold.

A cada camada, a qualidade dos dados aumenta. A seguir apresentamos um diagrama de como essas camadas se relacionam:
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/1f7cc96a-13e2-488f-a02e-fb036d8c3326)


Cada camada possui um banco de dados segregado, assim temos: bronze_database, silver_database e gold_database.

### Camada Bronze
Na camada Bronze é onde armazenamos os dados "as-is", ou seja, não realizamos nenhum tipo de transformação, apenas pegamos os dados crus oriundos dos CSVs e salvamos no formato Delta na Nuvem. Trazer os dados crus para a nuvem permite que as análises e transformações posteriores no pipeline sejam feitas de maneira mais rápida, podendo utilizar tecnologias e frameworks de processamento paralelo como PySpark.

Como temos 3 CSVs como origem de dados, teremos 3 tabelas dentro do bronze_database: bronze_accidents, bronze_aircrafts e bronze_countries.

Todos as atributos das tabelas são do tipo "String", dado que não há nenhum tipo de tratamento após a importação dos CSVs. A qualidade dos dados é baixa nesta camada e não há nenhum valor máximo ou mínimo esperado para os dados.

A seguir apresentamos o **Catálogo de Dados** de cada uma das tabelas (basicamente os mesmos atributos presentes no CSV, porém com os nomes sanitizados para fins de compatilibidade). Nesta etapa não há valor mínimo ou máximo esperado.

bronze_countries
| Coluna     | Tipo de Dado | Comentário |
|--------------|-----------|---------|
| country_name | string    | O nome do país ou região do mundo    |
| country_code | string    | O código do país ou região do mundo    |

bronze_aircrafts
| Coluna             | Tipo de Dado | Comentário |
|----------------------|-----------|---------|
| aircraft_name        | string    | O nome do modelo da aeronave    |
| aircraft_code        | string    | O código do modelo de uma aeronave    |
| year_of_first_flight | string    | O ano do primeiro voo deste modelo de aeronave    |
| manufacturer_country | string    | O país ou região que fabrica esta aeronave    |

bronze_accidents:

| Coluna             | Tipo de Dado | Comentário |
|----------------------|-----------|---------|
| index                | string    | Valor único por acidente aéreo na base    |
| date                 | string    | Data de ocorrência do acidente aéreo    |
| time                 | string    | Horário de ocorrência do acidente aéreo    |
| type                 | string    | O modelo da aeronave    |
| owner_operator       | string    | O dono ou operador da aeronave    |
| registration         | string    | O código de registro da aeronave    |
| msn                  | string    | O código de série do fabricante    |
| year_of_manufacture  | string    | O ano de manufatura da aeronave    |
| engine_model         | string    | O modelo do motor    |
| total_airframe_hrs   | string    | A quantidade de horas de voo da aeronave    |
| cycles               | string    | O número de voos da aeronave    |
| fatalities           | string    | O número de vítimas que estavam na aeronave    |
| other_fatalities     | string    | O número de vítimas que não estavam na aeronave    |
| aircraft_damage      | string    | O dano ocorrido na aeronave    |
| category             | string    | A categoria do acidente    |
| location             | string    | O local onde ocorreu o acidente    |
| phase                | string    | A fase de voo quando ocorreu o acidente    |
| nature               | string    | A natureza do voo    |
| departure_airport    | string    | O aeroporto de partida    |
| destination_airport  | string    | O aeroporto de destino    |
| investigating_agency | string    | A agencia encarregada pela investigação    |
| confidence_rating    | string    | O índice de confiança das informações    |
| type_code            | string    | O código do modelo da aeronave    |





### Camada Silver
Na camada Silver, realizamos a limpeza dos dados da camada Bronze. Esta etapa apresenta uma etapa de "limpeza pesada" dos dados. É nela onde tratamos os valores faltantes, configuramos o tipo de dado adequado, filtramos e eventualmente aumentamos. No entanto, ainda preservamos a estrutura da camada Bronze. Ou seja, se temos 3 tabelas na camada Bronze, teremos 3 tabelas na camada Silver: silver_accidents, silver_aircrafts e silver_countries.

As etapas de transformação realizadas serão apresentadas posteriormente na seção "Carga", mas a seguir apresentamos os **Catalogos de Dados** da camada Silver

silver_countries
| Coluna     | Tipo de Dado | Comentário | Val. Min | Val. Max|
|--------------|-----------|---------|-------|------|
| country_name | string    | O nome do país ou região do mundo    ||
| country_code | string    | O código do país ou região do mundo    ||

silver_aircrafts
| Coluna             | Tipo de Dado | Comentário | Val. Min | Val. Max |
|----------------------|-----------|---------|-------|-------|
| aircraft_name        | string    | O nome do modelo da aeronave    |||
| aircraft_code        | string    | O código do modelo de uma aeronave    |||
| year_of_first_flight | int    | O ano do primeiro voo deste modelo de aeronave, deve ser entre 1903 - data do primeiro avião da história - e 2024 - pois não podemos ter aviões fabricados no futuro   | 1903 | 2024 |
| manufacturer_country | string    | O país ou região que fabrica esta aeronave, valor deve estar dentre os valores de country_code de silver_countries |||

silver_accidents:
| Coluna             | Tipo de Dado | Comentário | Val. Min | Val. Max |
|--------------------------|-----------|---------|--------|---------|
| index                    | int       | Valor único por acidente aéreo na base    |||
| date                     | date      | Data de ocorrência do acidente aéreo    |2023-01-01|2024-12-31|
| time                     | string    | Horário de ocorrência do acidente aéreo no formato hhmm    | 0000 |2359|
| aircraft_type            | string    | O modelo da aeronave    |||
| owner_operator           | string    | O dono ou operador da aeronave    |||
| registration             | string    | O código de registro da aeronave    |||
| msn                      | string    | O código de série do fabricante    |||
| year_of_manufacture      | int       | O ano de manufatura da aeronave, deve ser entre 1903 - data do primeiro avião da história - e 2024 - pois não podemos ter aviões fabricados no futuro   | 1903 | 2024|
| engine_model             | string    | O modelo do motor    |||
| total_airframe_hrs       | int       | A quantidade de horas de voo da aeronave    |0||
| cycles                   | int       | O número de voos da aeronave    |0||
| other_fatalities         | int       | O número de vítimas que não estavam na aeronave    |0||
| aircraft_damage          | string    | O dano ocorrido na aeronave    |||
| category                 | string    | A categoria do acidente    |||
| approx_location          | string    | O local aproximado onde ocorreu o acidente    |||
| phase                    | string    | A fase de voo quando ocorreu o acidente    |||
| nature                   | string    | A natureza do voo    |||
| departure_airport        | string    | O nome do aeroporto de partida    |||
| destination_airport      | string    | O nome do aeroporto de chegada    |||
| investigating_agency     | string    | A agencia encarregada pela investigação    |||
| confidence_rating        | string    | O índice de confiança das informações    |||
| aircraft_type_code       | string    | O código do modelo da aeronave, deve ser um valor entre os possíveis de aircraft_code da tabela silver_aircrafts    |||
| weekday                  | string    | O dia da semana que ocorreu o acidente, em inglês [Monday, Tuesday, Wednesday, Thursday, Friday, Saturday, Sunday]  |Monday|Sunday|
| nb_fatalities            | int       | O número de vítimas que estavam na aeronave    |0||
| nb_occupants             | int       | O número de ocupantes da aeronave    |0||
| country_or_region        | string    | O país ou região onde ocorreu o acidente, valor deve estar entre os possíveis de country_name da tabela silver_countries    |||
| departure_airport_IATA   | string    | O código IATA do aeroporto de origem, deve ter 3 caracteres    |||
| departure_airport_ICAO   | string    | O código ICAO do aeroporto de origem, deve ter 4 caracteres    |||
| destination_airport_IATA | string    | O código IATA do aeroporto de destino, deve ter 3 caracteres    |||
| destination_airport_ICAO | string    | O código ICAO do aeroporto de destino, deve ter 4 caracteres    |||

### Camada Gold
É na camada Gold onde as análises de negócio são realizadas. No presente projeto, visando a facilidade e velocidade das consultas, adotou-se uma modelagem do tipo Estrela.

Nesta modelagem, cada fato é modelado como uma tabela de fato. E cada dimensão é modelado como uma tabela de dimensão, que se liga diretamente na tabela fato.

No presente caso, com base nas perguntas que queremos responder apresentadas na seção "Objetivo", nosso fato de interesse são os acidentes, com as dimensões sendo as aeronaves, a data, o tempo, os aeroportos e os países. 

Temos então 5 tabelas dimensão e uma tabela fato. O esquema da modelagem é apresentado a seguir:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/2aa846bf-c469-4446-8267-084118ff14d8)
_Por diferenças entre a ferramenta GenMyModel e o PySpark, leia-se 'string' onde está escrito 'varchar(0)' na imagem acima_

Vamos apresentar agora o **Catálogo de Dados** de cada tabela da camada Gold:

gold_countries_dim
| Coluna     | Tipo de Dado | Comentário | Val. Min | Val. Max|
|--------------|-----------|---------|-------|------|
| country_name | string    | O nome do país ou região do mundo    ||
| country_code | string    | O código do país ou região do mundo    ||

gold_aircraft_type_dim
| Coluna     | Tipo de Dado | Comentário | Val. Min | Val. Max|
|--------------|-----------|---------|-------|------|
| aircraft_type                 | string    | O modelo da aeronave    |||
| owner_operator                | string    | O dono ou operador da aeronave    |||
| registration                  | string    | O código de registro da aeronave    |||
| msn                           | string    | O código de série do fabricante    |||
| year_of_manufacture           | int       | O ano de manufatura da aeronave, deve ser entre 1903 - data do primeiro avião da história - e 2024 - pois não podemos ter aviões fabricados no futuro    |1903|2024|
| engine_model                  | string    | O modelo do motor    |||
| total_airframe_hours          | int       | A quantidade de horas de voo da aeronave    |0||
| cycles                        | int       | O número de voos da aeronave    |0||
| manufacturer_country_name     | string    | O país ou região de manufatura do avião, valor deve estar entre os possíveis de country_name da tabela gold_countries_dim    |||
| year_of_first_flight_of_model | int       | O ano do primeiro voo deste modelo de aeronave, deve ser entre 1903 - data do primeiro avião da história - e 2024 - pois não podemos ter aviões fabricados no futuro    |1903|2024|
| aircraft_id                   | string    | Chave primária surrogate do tipo UUID para identificar uma aeronave única    |||

gold_airport_dim
| Coluna     | Tipo de Dado | Comentário | Val. Min | Val. Max|
|--------------|-----------|---------|-------|------|
| airport_name           | string    | O nome do aeroporto    |||
| airport_ICAO_code      | string    | O código ICAO do aeroporto, deve ter 4 caracteres    |||
| airport_IATA_code      | string    | O código IATA do aeroporto, deve ter 3 caracteres    |||

gold_data_dim
| Coluna     | Tipo de Dado | Comentário | Val. Min | Val. Max|
|--------------|-----------|---------|-------|------|
| date_id  | string    | Identificador único da data    |20230101|20241231|
| year     | int       | O ano da data    |2023|2024|
| month    | int       | O mês da data    |1|12|
| day      | int       | O dia da data    |1|31|
| weekday  | string    | O dia da semana, em inglês [Monday, Tuesday, Wednesday, Thursday, Friday, Saturday, Sunday]   |Monday|Sunday|

gold_time_dim
| Coluna     | Tipo de Dado | Comentário | Val. Min | Val. Max|
|--------------|-----------|---------|-------|------|
| time_id  | string    | Identificador único do tempo    |0000|2359|
| hour     | int    | A hora do tempo    |0|23|
| minute   | int    | O minuto do tempo    |0|59|

gold_accidents_fact
| Coluna     | Tipo de Dado | Comentário | Val. Min | Val. Max|
|--------------|-----------|---------|-------|------|
| index                    | int       | Valor único por acidente aéreo na base    |||
| other_fatalities         | int       | O número de vítimas que não estavam na aeronave    |0||
| aircraft_damage          | string    | O dano ocorrido na aeronave no acidente    |||
| category                 | string    | A categoria do acidente    |||
| approx_location          | string    | A localização aproximada de onde ocorreu o acidente    |||
| phase                    | string    | A fase de voo quando ocorreu o acidente    |||
| nature                   | string    | A natureza do voo    |||
| departure_airport_ICAO   | string    | Codigo ICAO do aeroporto de origem - FK apontando para a tabela gold_airport_dim      |||
| departure_airport_IATA   | string    | Codigo IATA do aeroporto de origem - FK apontando para a tabela gold_airport_dim      |||
| destination_airport_ICAO | string    | Codigo ICAO do aeroporto de destino - FK apontando para a tabela gold_airport_dim      |||
| destination_airport_IATA | string    | Codigo IATA do aeroporto de destiono - FK apontando para a tabela gold_airport_dim     |||
| nb_fatalities            | int       | O número de vítimas que estavam na aeronave    |0||
| nb_occupants             | int       | O número de ocupantes da aeronave    |0||
| country_code             | string    | Identificador do país ou região de onde ocorreu o acidente - FK apontando para a tabela gold_countries_dim    |||
| investigation_agency     | string    | A agencia encarregada pela investigação    |||
| confidence_rating        | string    | O índice de confiança das informações    |||
| date_id                  | string    | Identificador da data do acidente - FK apontando para a tabela gold_data_dim    |20230101|20241231|
| time_id                  | string    | Identificador do horário do acidente - FK apontando para a tabela gold_time_dim    |0000|2359|
| aircraft_id              | string    | Identificador da aeronave do acidente - FK apontando para a tabela gold_aircraft_type_dim    |||

## Carga
Uma vez apresentada a modelagem de dados e do problema, bem como o catalogo dos dados, vamos falar agora sobre como deu-se a carga dos dados e o pipeline de ETL.

Para a implementação da solução em nuvem foi utilizada a solução gratuita Databricks Community, que possui algumas limitações, como a impossibilidade de criação de pipelines de maneira "gráfica". Para contornar essa limitação, utilizamos notebooks que realizam a chamada de outros notebooks para simular um pipeline.
### Estrutura básica do Pipeline ETL

A estrutura montada é apresentada a seguir. Cada camada apresenta um conjunto de notebooks em que cada um realiza uma determinada função. Ao final, cada camada apresenta um notebook que executa todos os demais notebooks na ordem. Abaixo, apresentamos o exemplo da camada Silver:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/8324689a-9e80-4584-ab8d-50ab3e17ea1b)
Esta camada é composta de 3 notebooks que executam as transformações da camada Silver, além de um notebook com funções compartilhadas entre os 3 notebooks (shared_silver_functions) e de um notebooks que representa o pipeline da camada Silver, o silver_pipeline.

Abaixo, apresentamos a título de exemplo, a estrutura do silver_pipeline para mostrar que ele executa todos os notebooks da camada Silver de maneira sequencial.
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/2840ef38-04cd-4586-8e7a-b581bea13b1f)

O mesmo racional é seguido nas demais camadas, cada uma apresentando um pipeline que executa os seus notebooks. Ao final, temos também o notebook full_pipeline, que executa os pipelines bronze, silver e gold, respectivamente. Abaixo apresentamos um exemplo deste notebook.

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/68ed3808-41a0-45d4-86f1-0ea810c9dd0e)

Assim, a estrutura final dos pipelines é a seguinte:

```
├── full_pipeline
│   ├── gold_pipeline
|   |   ├── build_date_dim
|   |   ├── build_time_dim
|   |   ├── build_country_dim
|   |   ├── build_airport_dim
|   |   ├── build_aircraft_type_dim
│   │   └── build_accidents_fact
│   ├── silver_pipeline
|   |   ├── clean_bronze_data_countries
|   |   ├── clean_bronze_data_aircrafts
|   |   └── clean_bronze_data_accidents 
│   └── bronze_pipeline
│       └── ingest_bronze_data

```
De modo que podemos executar o notebook full_pipeline ao invés de executar notebook a notebook manualmente.

A seguir, vamos passar notebook a notebook de cada camada explicando quais foram as entradas e transformações realizadas. Os notebooks citados estão disponíveis para consulta diretamente na raiz do presente repositório.

### Camada Bronze

A estrutura de arquivos da camada Bronze é apresentada a seguir
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/ecd8d518-333e-4c52-aa9a-6a80f41ede71)


o arquivo bronze_pipeline chama o único notebook da camada Bronze, que é responsável por importar os 3 CSVs do drive (arquivos presentes [aqui](https://drive.google.com/drive/u/1/folders/1oI54T9iTgmrHUMdUjaBo9SPe1VtoVbfS)) e salva-los em uma delta table, sem realizar nenhuma transformação

Primeiro definimos funções para realizar o import dos dados
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/83afc996-88da-4845-b052-ceb53aa77262)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/3ed80055-1f35-4f62-b415-e95870293d18)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/bdc3b919-437f-4ec6-9cf3-5be9e8f182d9)

Depois chamamos a função process_data em cada um dos 3 arquivos CSV e verificamos que eles foram inseridos em tabelas Delta:
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/b8f6994b-2096-42d8-9ae0-bfcd62246ac9)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/0ac36d83-7350-46d0-85ef-8ccf3b20259a)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/144015c7-8a13-45d5-95c0-5ced654bb4c2)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/2059f3f0-3e87-4b99-8309-bde643f32a47)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/d3a8da43-5ff0-4dfe-8ea9-f9639bbaea7f)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/24cfe985-3110-4f33-8a68-64b6f8acc367)



Na interface do Databricks podemos ver uma amostra dos dados de bronze_countries:
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/fee1caca-af17-4b94-956d-09bbc7783541)

Na interface do Databricks podemos ver uma amostra dos dados de bronze_aircrafts:
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/efcf52ab-f53f-4723-933b-01a7e65ed40b)

Na interface do Databricks podemos ver uma amostra dos dados de bronze_accidents:
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/1377360d-05f1-4e04-8710-326d29c028df)

### Camada Silver
A camada Silver é responsável por ler os dados da bronze_database e sanitiza-los. Não há realização de junções, é realizada apenas a limpeza das tabelas bronze_accidents, bronze_countries e bronze_aircrafts que, ao final do processo, tem seus dados sanitizados salvos na silver_database nas tabelas silver_accidentes, silver_countries e silver_aircrafts, respectivamente. A seguir, vamos acompanhar cada uma das etapas desse pipeline.

Começamos pelo primeiro notebook, clean_bronze_data_countries, cujo objetivo é limpar a tabela bronze_countries.

1. Importando funções de uso comum e inicializando a sessão spark
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/79488ecd-eece-497b-8308-9d233e27f872)

2. Realizando processamento para limpeza dos dados de países
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/25522723-54aa-4919-b899-1f442fdb5599)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/78331cf2-af47-4c2f-85bc-c9242f18bb8b)

3. Avaliando a qualidade dos dados
Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_silver_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se não há a presença de valores nulos em nenhum dos dois atributos da tabela
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/efc12ea6-310f-4b8d-bf94-488bdc025f5a)

4. Registrando dados no banco
Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco silver, em nova tabela
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/36a2c222-f664-4cb9-990f-2fbabcb94fd1)









