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

Antes dos notebooks de transformação, vamos apresentar o shared_silver_functions, para mostrar as funções compartilhadas entre a camada silver, em especial as que realizam os testes de qualidade de dados

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/4ae5300c-8057-4d7d-b186-4bedb9c2a327)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/3e5a4de0-2ce2-42ef-a3b2-2797eeabba24)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/c2fd5077-ecb5-4082-bb86-767b6a5eed6d)

Apresentadas as funções commpartilhadas, vamos para o primeiro notebook, clean_bronze_data_countries, cujo objetivo é limpar a tabela bronze_countries.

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

Depois temos o notebook clean_bronze_data_aircrafts, onde realizamos a limpeza de bronze_aircrafts

1. Começamos importando as funções comuns da camada silver e inicializando a sessão Spark com os dados bronze
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/c3311b63-ce7b-40d4-ab38-4bdaff860a36)

2. Começamos o processamento para realizar uma limpeza básica nas aeronaves 
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/a5952ef4-d1fe-4d16-86d5-33c03fb3cd99)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/f4d25b07-e41c-49d6-a1e3-3c7b71788863)

3. Fazemos demais transformações para arrumar o tipo da coluna ano para Inteiro e verificar os seus limites aceitáveis
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/b33a7a5a-2a97-44b9-b564-a976fb2eb83e)

4. Precisamos verificar se os códigos de países da base estão dentro dos valores esperados conforme o que encontramos em silver_countries
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/3ba99fa7-e4e3-4b81-8a28-f2dd3f67d4a1)
Vemos que temos um código de páis inválido, que transformamos em Null

5. Avaliando a qualidade dos dados

Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_silver_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se:
- Não há valores nulos em aircraft_name
- Não há valores nulos em aircraft_code
- Faixa dos valores do ano de primeiro voo entre 1903 e o ano atual
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/2c665047-8915-4c83-92c7-7c906959916d)

6. Registrando dados no banco

Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco silver, em nova tabela
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/cfd11b7a-2525-4064-90e7-09bb546814b1)

O último notebook da camada Silver é o clean_bronze_data_accidents, onde realizamos a limpeza de bronze_accidents

1. Começamos importando as funções comuns da camada silver e inicializando a sessão Spark com os dados bronze
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/97199c82-e73a-4805-b7d1-bc6997b76d0e)

2. Começamos o processamento para realizar uma limpeza básica nos acidentes
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/b509cd01-265e-4997-b854-15d640b68de7)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/417e824a-002f-4fe6-abae-aeae832db7d6)

3. Vamos realizar limpeza adicional em colunas conforme o seu tipo

   1. Começamos com a coluna Index

      Vamos remover as linhas cujo Index seja null e transforma-lo em inteiro
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/03306d84-dcce-4867-baf0-49f4f5e69351)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/cb65fcda-5f3e-49da-a469-80dd53939895)

   2. Coluna Date

      Esta coluna vamos quebrar em duas, uma para apresentar o dia da semana e o outro a data no formato numérico. Para isso, precisamos fazer um split com base numa pesquisa Regex
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/eb867381-b31d-4d2c-b8b7-a9ee89b72206)
      Vemos que há apenas 7 valores distintos para os dias de semana, conforme o esperado
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/18075378-0f90-41f3-83ed-b4ee7f125b8b)
      Podemos ver o resultado da coluna Date e da coluna Weekday após a transformação

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/28d1f479-14e6-458d-a67f-64450b56420d)
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/ea12ea08-6a6c-4431-a086-ddf67c401d70)

   3. Coluna Time
      
      Está coluna apresenta desafios pois há diferentes formatos de preenchimento. Nosso objetivo é deixa-la no formato militar hhmm (ex: 0900 para 9h, 1640 para 16h40)
      Vamos começar apresentando alguns registros para mostrar os diferentes tipos de preenchimento:
      
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/1f701170-dd79-4b6f-9a66-49d065d741d7)

      Reparem que temos texto antes e depois dos números, caracteres para dividir as horas dos minutos, as vezes apenas o valor das horas, sem os minutos...
     
      Vamos então tratar os dados.

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/79c0db5b-e10d-4a77-904a-ce0c440a9ce5)
      
      Ao final do tratamento, vemos que os dados ficaram no padrão esperado:     
      
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/9494324b-df67-4dd7-bc9a-f3ab846df263)

   4. Coluna type e type_code
     
      Começamos renomeando a coluna type para aircraft_type, para deixar mais explícito o seu significado
      
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/4db15903-f445-4d77-9d71-c9d49948557e)

      Depois passamos para type_code onde vamos verificar se os códigos das aeronaves estão dentro dos valores válidos de silver_aircrafts

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/114fd238-2e1f-43bc-8364-0597c75f190e)

   5. Colunas do tipo Número Inteiro
     
      Vamos aplicar um mesmo tratamento às colunas total_airframe_hrs, cycles, other_fatalities  year_of_manufacture que são números inteiros


       ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/2469aefa-b6a4-4453-aad9-ff85a16f0e41)

   6. Coluna Fatalities
     
      Esta coluna apresenta os valores de vítimas e de ocupantes das aeronaves como uma string. Vamos separar em duas novas colunas e salvar como inteiro

      Valores antes da transformação:

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/14220edb-4311-4ee5-b16f-731425b90c72)


      Valores após a transformação:

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/256abe23-4f03-45cd-8780-48040743a9f5)

   7. Coluna Location
     
      Esta coluna apresenta os valores de Localização do acidente. Ela é um campo string que apresenta o local do acidente - como o nome da cidade, do aeroporto ou alguma outra referência - seguido do nome do país ou região. Vamos dar uma olhada nos valores

      Valores antes da transformação:

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/ad56d1bb-7b5a-49d1-bb2f-73688954f394)

      Vamos então realizar uma série de transformações para conseguir extrair o nome do país e região da localidade do acidente, dado que esse é um dado mais padronizado que podemos verificar em silver_countries. A seguir são descritas e apresentadas as transformações realizadas:

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/8d83cdae-128c-4ade-977b-04846d594ae7)
      
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/a532ebf7-5343-47dd-900b-d57e1c72f233)
      Precisamos realizar a tradução dos países "United States of America" e "Congo (Democratic Republic)" para os valores previstos em silver_countries. Este dicionário de tradução poderá ser incrementado à medida que novos dados forem carregados
    
      Podemos fazer isso mostrando em tela quais são os registros com países inválidos e avaliar os valores, atribuindo uma tradução adequada conforme silver_countries:

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/d8022900-9b8e-4ff3-adaf-09a76bc5f713)

      Assim ficam os dados após a transformação:

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/6b42e020-9d93-4fb8-ad38-c6184e609d2d)
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/9f8e75bf-a6ec-4969-97bd-788d5c2366d0)

   8. Colunas Departure Airport e Destination Airport
     
      Estas colunas apresentam o nome dos aeroportos de partida e destino seguidos de um código padronizado de identificação entre parêntesis. Este código pode estar no padrão ICAO ou IATA (ou ambos!). Nosso objetivo é extrair esse código e salvar em colunas separadas, para fácil tratamento posterior.

      Vamos olhar os valores antes da transformação:

      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/7aa16f6c-a7e4-4313-bba3-dd1e92c1b054)

      Para realizar a transformação, definimos uma User Defined Function para extrair o código IATA ou ICAO, conforme o seu tamanho:
    
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/b81b036e-5509-4e2d-95e5-72babfc8c997)
      ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/c84448b5-2d06-4ef6-9e11-72609f88a5d1)


     
       Valores após transformação:
     
       ![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/e512a5d7-2eba-40d6-a30c-102e306246cd)

5. Avaliando a qualidade dos dados

Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_silver_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se:
- Não há nulos em index
- A maior data é menor que o dia atual (dado que não podem ter acidentes no futuro)
- A coluna tempo está com os valores entre 0000 e 2359 (dado que esses são os limites de um dia)
- O ano de fabricação de uma aeronave é menor ou igual ao ano atual ou então maior ou igual a 1903 (dado que não existia avião antes disso)
- Os valores total_airframe_hrs, cycles, other_fatalities, nb_fatalities e nb_occupants são não negativos ou nulos (não podemos ter número negativo de vítimas, por exemplo)
- Os valores de weekday estão entre os 7 valores aceitáveis
- Os códigos IATA tem 3 caracteres
- Os códigos ICAO tem 4 caracteres
- Os números de ocupantes de um acidente é maior igual ao número de vítimas (dado que não podemos ter mais vítimas do que ocupantes)

Esse é o conjunto de dados silver com maior número de testes, dado que ele é o mais completo de todos. Assim estes testes são de suma importância para garantir a completude e a coerência dos valores transformados

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/0e47fb2e-fed7-466a-8084-a20656452f21)

Aqui vemos cada uma das execuções que, ao passarem, significam que os testes estão passando:
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/efa0517a-dd5a-4176-a29b-c189f4545d81)

6. Registrando dados no banco

Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco silver, em nova tabela

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/a2621202-2120-4e4e-b18c-292fb932b0c0)

Com isto, finalizamos os processamentos da camada Silver

Na interface do Databricks podemos ver uma amostra dos dados de silver_countries:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/6d3e5793-7c93-49b5-864c-2f9069a44bf4)


Na interface do Databricks podemos ver uma amostra dos dados de silver_aircrafts:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/a2c5b613-ad3c-4b9a-9ee0-9e46503b4278)


Na interface do Databricks podemos ver uma amostra dos dados de silver_accidents:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/6497af32-2f89-48e2-a3c9-38d1b8b18029)





### Camada Gold
A camada Gold é a camada final, onde realizaremos as análises de negócio. Ela foi modelada no esquema estrela conforme apresentado anteriormente na seção de modelagem. Assim, temos um notebook para a criação da tabela fato e outros notebooks para a criação de cada uma das dimensões. Nesta camada iremos realizar junções entre as tabelas silvers. Os notebooks executados são: build_date_dim, build_time_dim, build_airport_dim, build_aircraft_type_dim, build_accidents_fact.

Relembrando a estrutura da nossa Camada Gold:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/2aa846bf-c469-4446-8267-084118ff14d8)



A seguir, vamos acompanhar cada uma das etapas desse pipeline.

Antes disso, vamos apresentar o notebook shared_gold_functions, que define funções compartilhadas entre os notebooks dessa camada, em especial as funções de teste para garantir a qualidade dos dados

#### Notebook Shared Gold

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/b3697940-5187-4e88-967f-89b3c6ff5acf)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/6e92be07-9905-4b88-845a-772852b96645)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/3920bb8f-1e3d-4272-8ab5-1e183de4b4d7)

#### Construindo tabela date_dim

Apresentadas as funções compartilhadas, vamos para o primeiro notebook, **build_date_dim**, cujo objetivo é construir a dimensão da data

1. Importando funções de uso comum, inicializando a sessão spark e definindo o schema da tabela final
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/78acc765-226c-4fa2-b097-466f2595fe77)


2. Realizando processamento para criação da dimensão

Esta dimensão busca atribuir um id único para cada tupla dia <> mês <> ano. Para isso, criamos uma sequência de datas indo de 01/01/2023 até 31/12/2024 e depois separamos os valores de dia, mês e ano em suas respectivas colunas

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/f0b3fdf5-e1c3-46b1-bd2a-4ea2b2d10fbc)

Dataframe com sequência de datas:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/43dcbc9a-1309-42ba-98d7-7c04d1fd5246)

Dataframe no schema final:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/869d746d-1d5a-4669-a2cb-f76c2e80c4f3)




3. Avaliando a qualidade dos dados

Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_gold_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se:
-  Não há nulos em date_id
- A menor data é 20230101
- A maior data é 20241231
- Os meses vão de 1 a 12
- Os dias vão de 1 a 31
- Os anos vão de 2023 a 2024
- Os valores de weekday estão entre os valores aceitos

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/be23829e-5e02-4085-96f5-21ddf68413ed)


4. Registrando dados no banco

Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco gold, em nova tabela

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/e7c86157-b1d1-43a9-b0f1-cb3bed03e551)


#### Construindo tabela time_dim

Vamos apresentar o notebook **build_time_dim**, cujo objetivo é construir a dimensão do tempo

1. Importando funções de uso comum, inicializando a sessão spark e definindo o schema da tabela final

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/f6455128-af65-476b-9b94-115642cc96e0)

2. Realizando processamento para criação da dimensão

Esta dimensão busca atribuir um id único para cada tupla hora <> minuto. Para isso, criamos uma combinação das 24h de um dia com os 60 minutos de uma hora

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/8fbf24ff-f00b-44d1-960b-33fcfb7bd601)


3. Avaliando a qualidade dos dados

Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_gold_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se:
- Não há nulos em time_id
- A menor data é 0000
- A maior data é 2359
- As horas vão de 0 a 23
- Os minutos vão de 0 a 59

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/1f1f2119-a1ef-48d6-be30-556f0e1e715a)

4. Registrando dados no banco

Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco gold, em nova tabela

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/fc06df58-55c0-4908-879c-562d6c3d05bc)


#### Construindo tabela country_dim

Vamos apresentar o notebook **build_country_dim**, cujo objetivo é construir a dimensão do país ou região

1. Importando funções de uso comum, inicializando a sessão spark, definindo o schema da tabela final e importando dados silver

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/e1c59bc7-37f2-44dc-a255-46efd3d0aff4)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/e1c020c2-673c-4af1-aeab-9d6d5d627baf)



2. Realizando processamento para limpeza dos dados de países

O processamento desta tabela é relativamente simples, dado que os dados da dimensão são praticamente os mesmos da camada Silver. O que precisamos garantir é que não há eventuais duplicatas

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/e04777e9-9ebd-4afb-9baf-1c5592e80a73)



3. Avaliando a qualidade dos dados

Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_gold_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se:
- Não há nulos na coluna country_code
- Não há nulos na coluna country_name

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/5b4d94e8-ed00-4a56-91d8-c8a170ba4e3e)


4. Registrando dados no banco

Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco gold, em nova tabela

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/02fc7871-f355-4bcf-bb80-6a5a2cd0da26)


#### Construindo tabela airport_dim

Vamos apresentar o notebook **build_airport_dim**, cujo objetivo é construir a dimensão aeroporto

1. Importando funções de uso comum, inicializando a sessão spark, definindo o schema da tabela final e importando dados silver

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/3ea94222-2092-4625-ae5f-74e7e79d2698)


2. Realizando processamento para limpeza dos dados e captura dos códigos dos aeroportos

No dataset silver_accidents, temos 6 colunas que relacionam codigos de aeroportos e sua descrição (3 para aeroportos de "departure" e 3 para aeroportos de "destination"). Na nossa etapa de processamento, vamos extrair os códigos únicos e condensar os dados em uma única lista

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/ed283964-7040-412f-b356-603c1ca487eb)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/4efb9c20-0b7f-4b0e-866a-04a4fd410d15)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/c407c476-4efe-413b-a6fd-5f332cf6adfd)



3. Avaliando a qualidade dos dados

Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_gold_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se:
- Código IATA tem 3 caracteres
- Código ICAO tem 4 caracteres

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/0b90fee5-3087-49e5-bc3e-84ada72d7252)

4. Registrando dados no banco

Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco gold, em nova tabela

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/8396bfef-bf32-4cba-863b-a829f40533d5)


#### Construindo tabela aircraft_type_dim

Vamos apresentar o notebook **build_aircraft_type_dim**, cujo objetivo é construir a dimensão do tipo de aeronave

1. Importando funções de uso comum, inicializando a sessão spark, definindo o schema da tabela final e importando dados silver

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/87a55ede-f86d-4bd2-9c20-fe661065232b)


2. Realizando processamento para limpeza dos dados, junções e construção da dimensão

Esta dimensão vai ser composta da junção entre silver_accidents, silver_aircrafts e gold_countries_dim. Iremos capturar as aeronaves envolvidas nos acidentes, atribuir um identificador único e realizar alguns procedimentos que detalhamos a seguir:

Começamos por tratar silver_aircrafts

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/9f4107de-3a9d-4cda-90b8-c7851df66ffa)

Vemos que temos 19 aeronaves com nomes diferentes e códigos iguais (2 casos marcados para fins de realce)

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/352cf7c0-17ff-4dac-b2e1-caaa8e0945c5)


Repare que com a agregação eliminamos 19 nomes com códigos duplicados, que eram os da lista acima

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/e9afcd86-b5c1-4edf-a9d6-5d06e215bef8)

Agora vamos pegar as informações sobre os países em gold_countries_dim

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/48b09987-e68e-4280-ba30-f6acf8e22e60)

Selecionamos as colunas de interesse em silver_accidents que representam os dados da aeronave envolvida no acidente, criando um dataframe de aeronaves. Adicionamos então um uuid (em verde na imagem abaixo) e realizamos uma junção (join) das aeronaves com as informações dos países (em vermelho na imagem abaixo)

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/908c458f-da30-46ca-b7b4-70bd056d4a10)

Realizamos uma junção entre as informações de manufacturer_code das aeronaves com o country_code, para obter o country_name

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/fdd11ea1-e2b8-460b-a9dc-e106f3e4b226)

Realizamos uma verificação e criamos o dataframe final da dimensão

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/0b4c7063-6958-43d9-aa11-6654457e7d21)

Com os seguintes dados:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/11dcd629-9182-4297-be9b-2133d92bb78a)



3. Avaliando a qualidade dos dados

Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_gold_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se:
- Aircraft_id não possui nulo
- total_airframe_hours é um valor não negativo
- cycles é um valor não negativo
- year_of_manufacture é menor ou igual ao ano atual (não podemos ter aeronaves do futuro)
- year_of_manufacture é maior ou igual a 1903 (fabricação do primeiro avião da história)
- year_of_manufacture é maior ou igual ao year_of_first_flight_of_model (não podemos ter um avião fabricado antes do ano do primeiro voo do modelo)

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/29716e23-e42c-42d9-984a-8f8cbf2b8748)


4. Registrando dados no banco

Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco gold, em nova tabela

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/ed53980f-c1bd-4db7-a83e-693f2de09e04)


#### Construindo tabela accidents_fact

Vamos apresentar o notebook **build_accidents_fact**, cujo objetivo é construir a tabela de fatos


1. Importando funções de uso comum, inicializando a sessão spark, definindo o schema da tabela final e importando dados silver

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/1c5755ba-5b65-430e-a148-5b67aa960e0d)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/9dbc8f72-4b03-4e8e-a6fd-83ae5ad52704)


2. Realizando processamento para limpeza dos dados e construção da tabela fato

Esta etapa de processamento consistirá em remover as colunas que não dizem respeito aos acidentes, substituindo-as pelas FKs para as tabelas de dimensão criadas previamente

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/b882c040-3465-46a2-8d94-f7bb8cfaf0b4)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/7d2aaec2-0321-464d-815c-7c412287970c)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/393f9f88-d74e-4a50-b422-6e5569e63d94)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/e5e1005f-cca5-4979-8db4-852275366c68)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/27a63d32-ae35-400a-a76e-077b9e0cc8c4)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/ffb07bfb-2a51-4e5f-a100-600f304f003c)
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/f8a12ae8-e25e-4d7d-a6f3-ee5a5b35ed4b)




3. Avaliando a qualidade dos dados

Esta é uma etapa importante e repetida em cada um dos notebooks em todos as camadas em que há tratamento dos dados. No notebooks shared_gold_functions foram definidas funções de teste que fazem assertions e comparações para ver se os dados das tabelas atendem a um certo critério. Aqui, verificamos se:
- Index não possui nulo
- Aircraft_id não possui nulo
- As 4 colunas de aeroportos estão com os códigos ICAO e IATA íntegros
- O número de outras vítimas é não negativo
- O número de vítimas é não negativo
- O número de ocupantes é não negativo
- O número de ocupantes é maior ou igual ao número de vítimas (não podemos ter mais vítimas que ocupantes)
- A maior data presente na FK é menor que a data atual
- O tempo presente na FK está entre 0000 e 2359
- As FKs estão dentre os valores possíveis comparando dataframe a dataframe das dimensões

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/3fc98d93-bafe-4807-af3a-028956349b27)

Precisamos verificar a integridade das FKs

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/db239416-8894-495a-93a9-5de7e629824b)

Vemos que os testes estão passando

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/49897986-7e2c-4402-9caa-e09b33a35a4f)


4. Registrando dados no banco

Finalizado o processamento e com a qualidade dos dados atestada, é hora de registrar os dados no banco gold, em nova tabela

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/87eb9692-269e-428d-be86-efeb526fca24)

Com isto, finalizamos os processamentos da camada Gold

Na interface do Databricks podemos ver uma amostra dos dados de gold_date_dim:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/8d68ee81-6445-43c7-ae1d-21f6325e5c14)

Na interface do Databricks podemos ver uma amostra dos dados de gold_time_dim:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/49589924-7465-4f50-9aca-f99bc609d36b)

Na interface do Databricks podemos ver uma amostra dos dados de gold_countries_dim:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/476215db-046c-453e-bb52-3ed5c6bdff80)

Na interface do Databricks podemos ver uma amostra dos dados de gold_airport_dim:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/5122b2ea-3977-4925-8865-348453f45ca7)

Na interface do Databricks podemos ver uma amostra dos dados de gold_aircraft_type_dim:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/80c13b42-e650-4a97-affb-9561b482a793)

Na interface do Databricks podemos ver uma amostra dos dados de gold_accidents_fact:

![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/19a4a13e-aa2c-48f7-b87a-3c96d143b1d4)

Com isto, finalizamos a etapa de Carga e Processamento dos dados

## Análise

### Qualidade dos Dados

### Solução dos Problemas





























    




      















