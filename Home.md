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

Cada camada possui um banco de dados segregado, assim temos: bronze_database, silver_database e gold_database.

### Camada Bronze
Na camada Bronze é onde armazenamos os dados "as-is", ou seja, não realizamos nenhum tipo de transformação, apenas pegamos os dados crus oriundos dos CSVs e salvamos no formato Delta na Nuvem. Trazer os dados crus para a nuvem permite que as análises e transformações posteriores no pipeline sejam feitas de maneira mais rápida, podendo utilizar tecnologias e frameworks de processamento paralelo como PySpark.

Como temos 3 CSVs como origem de dados, teremos 3 tabelas dentro do bronze_database: 








