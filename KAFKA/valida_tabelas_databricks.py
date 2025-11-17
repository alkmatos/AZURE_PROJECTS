from pyspark.sql import functions as f
from datetime import datetime
from typing import List, Dict, Any

def validate_databricks_tables_report(
    catalog_name: str,              # Nome do catálogo no Databricks (ex: 'hive_metastore' ou 'dv_supconrisreg')
    schema_name: str,               # Nome do schema (database) dentro do catálogo
    table_names_list: List[str],   # Lista com os nomes das tabelas a serem validadas
    partition_column: str = 'digtao_ptcao'  # Nome da coluna usada como partição (default: 'digtao_ptcao')
) -> Dict[str, Any]:  # A função retorna um dicionário com chaves do tipo string e valores de qualquer tipo (str, bool, int, lista, etc.)
    """
    Função para validar tabelas em um catálogo/schema no Databricks.

    Validações realizadas:
    - Se o catálogo e schema existem
    - Se cada tabela existe
    - Se cada tabela possui dados (count aplicado apenas na última partição)
    - Qual a última data de partição (formato 'yyyyMMdd')
    - Se todas as tabelas possuem a mesma data de partição

    Retorno:
        dict: Relatório com os resultados de validação.
    """

    # Estrutura do relatório de saída
    report = {
        "catalog": catalog_name,
        "schema": schema_name,
        "catalog_schema_valid": False,         # Indica se o catálogo e schema existem
        "tables": [],                          # Lista com o resultado da validação de cada tabela
        "partition_dates_consistent": None,    # Indica se todas as datas de partição são iguais
        "partition_date_reference": None,      # Valor da data de partição usada como referência
        "messages": []                         # Mensagens explicativas da execução
    }

    try:
        # Verifica se o schema existe dentro do catálogo informado
        schemas = spark.sql(f"SHOW SCHEMAS IN {catalog_name}").collect()
        schema_names = [row['namespace'] for row in schemas]
        if schema_name in schema_names:
            report["catalog_schema_valid"] = True
            report["messages"].append(f"Catálogo '{catalog_name}' e schema '{schema_name}' encontrados.")
        else:
            report["messages"].append(f"Schema '{schema_name}' não encontrado no catálogo '{catalog_name}'.")
            return report  # Encerra a função se o schema não existe
    except Exception as e:
        report["messages"].append(f"Erro ao validar catálogo/schema: {str(e)}")
        return report  # Encerra em caso de erro crítico

    datas_particao = []  # Lista para armazenar as datas de partição encontradas

    for table_name in table_names_list:
        full_table_path = f"{catalog_name}.{schema_name}.{table_name}"
        table_info = {
            "table_name": table_name,
            "full_path": full_table_path,
            "exists": False,
            "has_content": False,
            "record_count": 0,
            "last_partition_date": None,
            "status": ""
        }

        try:
            # Verifica se a tabela existe
            exists = spark._jsparkSession.catalog().tableExists(full_table_path)
            table_info["exists"] = exists

            if not exists:
                table_info["status"] = "Tabela não existe."
                report["tables"].append(table_info)
                continue  # Passa para a próxima tabela

            df = spark.table(full_table_path)

            # Verifica se a coluna de partição existe
            if partition_column in df.columns:
                # Busca a maior data da coluna de partição
                last_raw = df.select(f.max(f.col(partition_column)).cast("string")).collect()[0][0]
                if last_raw:
                    try:
                        # Converte a string (formato 'yyyyMMdd') para objeto datetime.date
                        last_date = datetime.strptime(last_raw, "%Y%m%d").date()
                        table_info["last_partition_date"] = str(last_date)
                        datas_particao.append(last_date)

                        # Filtra apenas os registros da última partição para evitar full scan
                        df_filtered = df.filter(f.col(partition_column) == f.lit(last_raw))
                        count = df_filtered.count()
                        table_info["record_count"] = count
                        table_info["has_content"] = count > 0
                        
                        # Valida quantidade de registros por partição
                        if count > 0:
                            table_info["status"] = f"Tabela válida. {count} registros na partição {last_date}."
                        else:
                            table_info["status"] = f"Tabela com partição {last_date}, mas sem registros."
                    except ValueError:
                        table_info["status"] = f"Formato inválido na coluna '{partition_column}': {last_raw}."
                else:
                    table_info["status"] = f"Coluna '{partition_column}' existe, mas valor máximo é nulo."
            else:
                table_info["status"] = f"Coluna '{partition_column}' não encontrada."
        except Exception as e:
            table_info["status"] = f"Erro ao processar tabela: {str(e)}"

        # Adiciona o resultado da tabela ao relatório
        report["tables"].append(table_info)

    # Verifica se todas as tabelas possuem a mesma data de partição
    datas_unicas = set(datas_particao)
    if len(datas_particao) == len(table_names_list):
        if len(datas_unicas) == 1:
            report["partition_dates_consistent"] = True
            report["partition_date_reference"] = str(datas_particao[0])
            report["messages"].append(f"Todas as tabelas possuem a mesma data de partição: {datas_particao[0]}")
        else:
            report["partition_dates_consistent"] = False
            report["messages"].append(f"Inconsistência nas datas de partição entre tabelas: {[str(d) for d in datas_unicas]}")
    else:
        report["partition_dates_consistent"] = False
        report["messages"].append("Nem todas as tabelas possuem data de partição válida.")

    return report



# EXECUTA
resultado = validate_databricks_tables_report(
    catalog_name="dv_supconrisreg",
    schema_name="d4215s175_controladoria_aage",
    table_names_list=["evtosalf", "evtarifa", "evctadep", "evsdopro", "evestorn"],
    partition_column="digtao_ptcao"
)

import json
print(json.dumps(resultado, indent=2, ensure_ascii=False))  # Visualiza o relatório em formato legível
