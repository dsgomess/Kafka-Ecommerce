# 🚀 Kafka → Python → Snowflake Data Pipeline

Este projeto implementa um pipeline de dados em tempo quase real utilizando **Apache Kafka, Python e Snowflake**, simulando uma arquitetura Bronze → Silver para ingestão, limpeza e persistência de eventos.

O projeto foi desenvolvido a partir do acompanhamento de um tutorial no YouTube, porém todo o código foi analisado, adaptado e compreendido por mim durante a implementação, com foco em entender o fluxo end-to-end de dados.

---

## 🧠 O que eu aprendi com este projeto

Durante a construção do pipeline, pude praticar e entender:

- Como funciona o **Apache Kafka** e o conceito de tópicos.
- O papel do **Producer e Consumer**.
- Como usar Python como camada de processamento (Silver Layer).
- Validação e filtragem de eventos.
- Criação de tópicos e grupos de consumo.
- Integração do Kafka com o Snowflake.
- Criação de bases, schemas e tabelas no Snowflake.
- Noções de arquitetura de dados em tempo real.

---

## 🏗 Arquitetura do Pipeline

```text
Producer → Kafka (raw_events)
              ↓
        Python Consumer (Silver)
              ↓
        Kafka (clean_events)
              ↓
        Python → Snowflake
