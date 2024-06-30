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

## Modelagem de Dados e do Problema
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

A seguir apresentamos o catalogo de dados de cada uma das tabelas (basicamente os mesmos atributos presentes no CSV, porém com os nomes sanitizados para fins de compatilibidade)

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

bronze_aircrafts
| Coluna             | Tipo de Dado | Comentário |
|----------------------|-----------|---------|
| aircraft_name        | string    | O nome do modelo da aeronave    |
| aircraft_code        | string    | O código do modelo de uma aeronave    |
| year_of_first_flight | string    | O ano do primeiro voo deste modelo de aeronave    |
| manufacturer_country | string    | O país ou região que fabrica esta aeronave    |

bronze_countries
| Coluna     | Tipo de Dado | Comentário |
|--------------|-----------|---------|
| country_name | string    | O nome do país ou região do mundo    |
| country_code | string    | O código do país ou região do mundo    |

### Camada Silver
Na camada Silver, realizamos a limpeza dos dados da camada Bronze. Esta etapa apresenta uma etapa de "limpeza pesada" dos dados. É nela onde tratamos os valores faltantes, configuramos o tipo de dado adequado, filtramos e eventualmente aumentamos. No entanto, ainda preservamos a estrutura da camada Bronze. Ou seja, se temos 3 tabelas na camada Bronze, teremos 3 tabelas na camada Silver

## Carga

### Camada Bronze

Na interface do Databricks podemos ver uma amostra dos dados de bronze_accidents:
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/1377360d-05f1-4e04-8710-326d29c028df)

Na interface do Databricks podemos ver uma amostra dos dados de bronze_aircrafts:
![image](https://github.com/hessrafael/mvp_rafael_hess_aviation_safety_DW/assets/46797053/efcf52ab-f53f-4723-933b-01a7e65ed40b)








