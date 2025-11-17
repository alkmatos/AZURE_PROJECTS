from datetime import date, datetime, timedelta
from dateutil.relativedelta import relativedelta

# Tipagem e utilitários
from typing import List, Dict, Any
from functools import wraps
import json

# PySpark: estrutura e funções
from pyspark.sql import SparkSession, DataFrame, Row
from pyspark.sql import functions as f
from pyspark.sql.functions import (
    col, lit, to_date, concat, sum, when, max, concat_ws, coalesce, substring, length, when, regexp_replace, first, count, 
    date_format, trunc
)
from pyspark.sql.types import StructType, StructField, StringType, DateType, DecimalType, DoubleType, FloatType, IntegerType

# Delta Lake
from delta.tables import DeltaTable

from pyspark.sql.window import Window



def define_ambiente():
    """
    Identifica o ambiente de execução (dv, ho, pr) a partir das tags do cluster Databricks.
    
    Returns:
        str: Nome do ambiente (ex: 'dv', 'ho', 'pr') ou None se não encontrado.
    """
    all_tags = {}
    for tag in json.loads(spark.conf.get("spark.databricks.clusterUsageTags.clusterAllTags")):
        all_tags[tag['key']] = tag['value']
    return all_tags.get('ambiente')
    
    
    
def validar_tabelas_para_consolidacao(
    STR_CATALOGO: str,
    STR_SCHEMA: str,
    table_names_list: List[str],
    partition_column: str = 'digtao_ptcao'
) -> Dict[str, Any]:
    """
    Função simplificada para validar tabelas em um catálogo/schema no Databricks.
    Validações realizadas:
    - Se o catálogo e schema existem
    - Se cada tabela existe
    - Se cada tabela possui dados (count aplicado apenas na última partição)

    Args:
        STR_CATALOGO (str): Nome do catálogo.
        STR_SCHEMA (str): Nome do schema.
        table_names_list (List[str]): Lista de nomes das tabelas para validar.
        partition_column (str): Nome da coluna de partição usada para verificar o count de dados.

    Returns:
        dict: Relatório com os resultados de validação.
    """

    report = {
        "catalog": STR_CATALOGO,
        "schema": STR_SCHEMA,
        "catalog_schema_valid": False,
        "tables": [],
        "overall_status": "PENDING", # Status geral: OK, PARTIAL_SUCCESS, FAILED
        "messages": []
    }
    
    overall_success = True # Flag para o status geral

    try:
        # 1. Verifica se o catálogo e schema existem
        schemas = spark.sql(f"SHOW SCHEMAS IN `{STR_CATALOGO}`").collect()
        schema_names = [row['databaseName'] for row in schemas]
        if STR_SCHEMA in schema_names:
            report["catalog_schema_valid"] = True
            report["messages"].append(f"Catálogo '{STR_CATALOGO}' e schema '{STR_SCHEMA}' encontrados.")
        else:
            report["messages"].append(f"Schema '{STR_SCHEMA}' não encontrado no catálogo '{STR_CATALOGO}'.")
            overall_success = False # Falha geral
            report["overall_status"] = "FAILED"
            return report # Encerra a função se o schema não existe
    except Exception as e:
        report["messages"].append(f"Erro ao validar catálogo/schema: {str(e)}")
        overall_success = False # Falha geral
        report["overall_status"] = "FAILED"
        return report # Encerra em caso de erro crítico (ex: catálogo não existe)

    # 2. e 3. Verifica se cada tabela existe e se possui dados na última partição
    for table_name in table_names_list:
        full_table_path = f"`{STR_CATALOGO}`.`{STR_SCHEMA}`.`{table_name}`"
        table_info = {
            "table_name": table_name,
            "full_path": full_table_path,
            "exists": False,
            "has_content_in_last_partition": False,
            "record_count_in_last_partition": 0,
            "last_partition_date_found": None, # Manter para depuração interna do count
            "status_message": ""
        }
        
        table_success = True

        try:
            # Verifica se a tabela existe
            exists = spark.catalog.tableExists(full_table_path)
            table_info["exists"] = exists

            if not exists:
                table_info["status_message"] = "Tabela não existe."
                table_success = False
            else:
                df = spark.table(full_table_path)

                # Verifica se a coluna de partição existe e busca a maior data para o count
                if partition_column in df.columns:
                    last_raw_partition = (df.select(f.max(f.col(partition_column)).cast("string")).collect()[0][0])
                    
                    if last_raw_partition:
                        table_info["last_partition_date_found"] = str(last_raw_partition)
                        
                        # Filtra apenas os registros da última partição para contar
                        df_filtered_by_partition = df.filter(f.col(partition_column) == f.lit(last_raw_partition))
                        count = df_filtered_by_partition.count()
                        
                        table_info["record_count_in_last_partition"] = count
                        table_info["has_content_in_last_partition"] = count > 0

                        if count > 0:
                            table_info["status_message"] = f"Tabela válida. {count} registros na partição '{last_raw_partition}'."
                        else:
                            table_info["status_message"] = f"Tabela existe com partição '{last_raw_partition}', mas sem registros."
                            table_success = False
                    else:
                        table_info["status_message"] = f"Coluna '{partition_column}' existe, mas valor máximo da partição é nulo."
                        table_success = False
                else:
                    table_info["status_message"] = f"Coluna de partição '{partition_column}' não encontrada."
                    table_success = False
        except Exception as e:
            table_info["status_message"] = f"Erro ao processar tabela: {str(e)}"
            table_success = False

        report["tables"].append(table_info)
        if not table_success:
            overall_success = False # Se alguma tabela falhou, o sucesso geral é FAILED
    
    # Define o status geral final
    if overall_success:
        report["overall_status"] = "OK"
        report["messages"].append("Todas as tabelas verificadas existem e possuem dados na última partição.")
    else:
        report["overall_status"] = "FAILED"
        report["messages"].append("Uma ou mais tabelas falharam nas verificações de existência ou conteúdo na última partição.")

    return report
    
    
    
# --- FUNÇÃO AUXILIAR PARA CHECAR SUCESSO 100% ---
def controlar_fluxo_consolidacao(report_data: Dict[str, Any]) -> bool:
    """
    Verifica se a validação das tabelas foi 100% bem-sucedida,
    baseando-se nos critérios do relatório retornado por validar_tabelas_para_consolidacao (simplificada).
    É um gatilho para liberar ou não as consolidações pois retorna TRUE ou False.
    """
    # A função validar_tabelas_para_consolidacao (simplificada) já retorna um 'overall_status'.
    # Podemos usar isso diretamente para uma verificação de 100% sucesso.
    if report_data.get("overall_status") == "OK":
        return True
    else:
        # Se o status geral não for "OK", significa que houve alguma falha
        # no catálogo/schema ou em alguma tabela (existência/conteúdo).
        return False

    # A lógica detalhada de loop por tabela e verificação de datas foi encapsulada
    # e sumarizada no 'overall_status' da função validar_tabelas_para_consolidacao (simplificada).
    # Portanto, o restante do código da função original não é mais necessário aqui.
    
    
def gerar_log_execucao_e_gerenciar_tabela(
    nome_notebook: str,
    nome_projeto: str,
    status: str,
    log_execucao: dict | str,
    log_table_full_path: str
):
    """
    Cria um DataFrame Spark com log de execução padronizado,
    salva-o em uma tabela Delta no modo append e gerencia a rotina de expurgo,
    mantendo os registros dos últimos 2 meses com base em 'data_execucao'.

    Args:
        nome_notebook (str): Nome do notebook que gerou o log.
        nome_projeto (str): Nome do projeto ao qual a execução pertence.
        status (str): Status final da execução ('OK', 'ERRO' ou INFORMATIVO).
        log_execucao (dict | str): Detalhes do log, pode ser um dicionário (será convertido para JSON string) ou uma string.
        log_table_full_path (str): Caminho completo da tabela Delta onde o log será salvo (e expurgado).
                                   Ex: "<catalogo>.<schema>.<tabela_de_log>".
    """
    agora = datetime.now()
    data_execucao = agora.date()
    hora_execucao = agora.strftime("%H:%M:%S")

    # Converter o log_execucao para string JSON se for um dicionário
    if isinstance(log_execucao, dict):
        log_str = json.dumps(log_execucao, ensure_ascii=False, indent=2)
    else:
        log_str = str(log_execucao)

    # Cria a Row e o DataFrame de log com o esquema padronizado
    log_row = Row(
        nome_notebook=nome_notebook,
        nome_projeto=nome_projeto,
        data_execucao=data_execucao,
        hora_execucao=hora_execucao,
        status=status,
        log_execucao=log_str
    )
    df_log = spark.createDataFrame([log_row])

    # --- 1. Salvar o DataFrame de log na tabela Delta  ---
    try:
        df_log.write.format("delta").mode("append").partitionBy("data_execucao").saveAsTable(log_table_full_path)
        #display(df_log)
        print(f"Log de execução salvo com sucesso em '{log_table_full_path}'.")
    except Exception as e:
        print(f"ERRO: Falha ao salvar o log em '{log_table_full_path}': {str(e)}")
        raise Exception(f"Falha crítica: Não foi possível gravar o log. {str(e)}")

    # --- 2. Rotina de Expurgo: Manter registros dos últimos 2 meses ---
    try:
        # Calcular a data limite para o expurgo
        data_expurgo = data_execucao - relativedelta(months=2)
        # Converter a data Python para um literal Spark DateType para a condição DELETE
        data_expurgo_literal = lit(data_expurgo)

        # Verificar se a tabela Delta existe antes de tentar operá-la
        if spark.catalog.tableExists(log_table_full_path):
            delta_table = DeltaTable.forName(spark, log_table_full_path)

            # Realizar a operação DELETE: deletar registros onde 'data_execucao' é anterior à data limite
            delete_condition = f.col("data_execucao") < data_expurgo_literal
            # Executar DELETE e capturar o número de linhas afetadas
            numero_linhas_deletadas = delta_table.delete(delete_condition)
            print(f"Rotina de expurgo concluída. Foram removidos {numero_linhas_deletadas.first()[0]} registros anteriores a {data_expurgo.strftime('%Y-%m-%d')} de '{log_table_full_path}'.")
        else:
            print(f"Tabela de log '{log_table_full_path}' não encontrada para expurgo. Pode ser a primeira execução.")
    except Exception as e:
        print(f"ERRO: Falha na rotina de expurgo para '{log_table_full_path}': {str(e)}")
        
        
        
def registrar_execucao_com_log(etapa: str, sucesso: str, erro: str):
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            # Extrair informações opcionais de contexto, com defaults
            nome_notebook = kwargs.pop("nome_notebook", NOME_NOTEBOOK)
            nome_projeto = kwargs.pop("nome_projeto", NOME_PROJETO)
            log_table_full_path = kwargs.pop("log_table_full_path", LOGS_EXECUCOES)
            try:
                resultado = func(*args, **kwargs)
                log_execucao = {
                    "etapa": etapa,
                    "mensagem": sucesso
                }

                gerar_log_execucao_e_gerenciar_tabela(
                    nome_notebook=nome_notebook,
                    nome_projeto=nome_projeto,
                    status="OK",
                    log_execucao=log_execucao,
                    log_table_full_path=log_table_full_path
                )
                return resultado
            except Exception as e:
                log_execucao = {
                    "etapa": etapa,
                    "mensagem": erro,
                    "erro": str(e)
                }

                gerar_log_execucao_e_gerenciar_tabela(
                    nome_notebook=nome_notebook,
                    nome_projeto=nome_projeto,
                    status="ERRO",
                    log_execucao=log_execucao,
                    log_table_full_path=log_table_full_path
                )
                raise e
        return wrapper
    return decorator
    
    
    
# Função auxiliar para log informativo
def log_informativo(etapa, mensagem, nome_notebook, nome_projeto, log_table):
    gerar_log_execucao_e_gerenciar_tabela(
        nome_notebook=nome_notebook,
        nome_projeto=nome_projeto,
        status="INFORMATIVO",
        log_execucao={"etapa": etapa, "mensagem": mensagem},
        log_table_full_path=log_table
    )
    
    
    
from pyspark.sql import functions as f
from pyspark.sql import Window, DataFrame

def aplicar_row_number_ultima_atualizacao(
    df: DataFrame,
    partition_cols: list,
    order_by_cols: list,
    order_desc: bool = True
) -> DataFrame:
    """
    Aplica a função row_number de forma determinística, usando múltiplas
    colunas de ordenação para desempate, garantindo a remoção de duplicatas.

    Args:
        df (DataFrame): O DataFrame de entrada.
        partition_cols (list): Lista de nomes de colunas para particionar (GROUP BY).
        order_by_cols (list): Lista de nomes de colunas para ordenar e desempatar.
        order_desc (bool): True para ordenar decrescentemente (mais recente = row_num 1).

    Returns:
        DataFrame: O DataFrame com apenas um registro por grupo de partição.
    """
    # MUDANÇA 2: Constrói a lista de expressões de ordenação
    if order_desc:
        order_exprs = [f.col(c).desc() for c in order_by_cols]
    else:
        order_exprs = [f.col(c).asc() for c in order_by_cols]
    
    # O '*' desempacota a lista de colunas de partição e de ordenação
    window_spec = Window.partitionBy(*partition_cols).orderBy(*order_exprs)

    # O resto da função é o mesmo
    df_com_row_number = df.withColumn(
        "row_num",
        f.row_number().over(window_spec)
    )

    df_ultima_atualizacao = df_com_row_number.filter(f.col("row_num") == 1).drop("row_num")
    
    return df_ultima_atualizacao
    
    
    
def create_id_contrato_generico(
    df: DataFrame, 
    new_column_name: str, 
    *columns_to_concat: str, 
    separator: str = ""
) -> DataFrame:
    """
    Cria uma nova coluna em um DataFrame concatenando um número variável de colunas existentes.

    Args:
        df (DataFrame): O DataFrame de entrada.
        new_column_name (str): O nome da nova coluna a ser criada.
        *columns_to_concat (str): Nomes das colunas a serem concatenadas, na ordem desejada.
        separator (str, optional): O separador a ser usado entre os valores. 
                                   O padrão é "" (sem separador).

    Returns:
        DataFrame: O DataFrame original com a nova coluna concatenada.
    """
    # Validação para garantir que pelo menos uma coluna foi passada
    if not columns_to_concat:
        raise ValueError("Pelo menos um nome de coluna deve ser fornecido para a concatenação.")
        
    # Converte a tupla de nomes de coluna (strings) em uma lista de objetos Column do Spark
    column_objects = [col(c) for c in columns_to_concat]
    
    return df.withColumn(
        new_column_name,
        concat_ws(
            separator,
            *column_objects # O '*' desempacota a lista para que cada item seja um argumento separado
        )
    )

    """
        Exemplos de como utilizar a nova Funfuncao

        1)
        # Supondo que 'seu_df' é o seu DataFrame de entrada
        df_com_id = create_concatenated_column(
            seu_df, 
            "ID_CONTRATO", 
            "agencia", "conta", "grupo", "subgrupo"
        )

        # O resultado é o mesmo da sua função original
        display(df_com_id)

        2)
        # Criando uma chave de produto com o separador '-'
        df_com_sk = create_concatenated_column(
            seu_df,
            "SK_PRODUTO",
            "COD_EMPRESA", "COD_PRODUTO",
            separator="-"
        )

        # O resultado seria uma coluna SK_PRODUTO com valores como "123-ABC"
        display(df_com_sk)
    """




