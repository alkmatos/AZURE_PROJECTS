"""
Projeto: DAV_SCMS - Pipeline de Consolidação
Versão: 2.0
Data: 2025-09-12
Autor: andre.d.matos@bradesco.com.br
Descrição: Pipeline para consolidação de saldos DAV com logging e validações.
"""

from pyspark.sql import functions as F

%run /Workspace/Users/andre.d.matos@bradesco.com.br/FUNCOES/FUNC_PRE_VALIDACAO_LOG


# Definicao de variaveis utilizadas na execução

AMBIENTE = define_ambiente() # retorna o prefixo do ambiente (ex.: prd, dev)
print("Ambiente de exec:", AMBIENTE)

# Variáveis de caminho das tabelas e de projeto (dinâmico pelo ambiente)
STR_CATALOGO = f"{AMBIENTE}_transc"
STR_SCHEMA = "ccms_ing"
CATALOGO_SCHEMA_DAV = f"{STR_CATALOGO}.{STR_SCHEMA}"
CATALOGO_SCHEMA_ESCRITA=f"{AMBIENTE}_explo.d4215s753_aage"

# TABELAS
TAB_FINAL = f"{CATALOGO_SCHEMA_ESCRITA}.dav_contr_consl"
TAB_HISTORICA =  f"{CATALOGO_SCHEMA_ESCRITA}.dav_saldos_052025"
TAB_FLAGS=f"{CATALOGO_SCHEMA_ESCRITA}.tab_flags"


#LOGS
LOGS_EXECUCOES = f"{CATALOGO_SCHEMA_ESCRITA}.logs_exec"

NOME_NOTEBOOK = "DAV_SCMS_FUNCOES_ENCAPSULADAS"
NOME_PROJETO = "DAV_SCMS"

print("CATALOGO_SCHEMA_DAV:", CATALOGO_SCHEMA_DAV)
print("TAB_FINAL: ", TAB_FINAL, "\n")

# Lista de tabelas envolvidas no processo para uma validacao iniciar
LISTA_TABELAS=["evtosalf", "evtarifa", "evctadep", "evsdopro", "evestorn"]

# Determinado para aplicar casting em agencia, conta, grupo e subgrupo e aplicar os zeros a esquerda pois esta como int
MAX_LENGTH_AGENCIA=5
MAX_LENGTH_CONTA=8
MAX_LENGTH_GRUPO=3
MAX_LENGTH_SUBGRUPO=3

# Pega o maior valor da partição de forma dinâmica conforme ambiente
table_evtosalf = f"{STR_CATALOGO}.{STR_SCHEMA}.evtosalf"
max_partition = spark.sql(f"select max(digtao_ptcao) from {table_evtosalf}").first()[0]
print(f"max_particon_original [{max_partition}]")

max_partition = datetime.strptime(max_partition, "%Y-%m-%d").date()
print(max_partition)

df_filtro = (
    spark.table(f"`{STR_CATALOGO}`.`{STR_SCHEMA}`.evtosalf")
    .filter(
        (col("salf_dt_movto") == col("salf_dt_evento")) &
        (col("digtao_ptcao") == max_partition) 
    ).select(
        col("salf_dt_movto"),
        col("salf_dt_evento"),
        col("digtao_ptcao"),
        to_date(
            col("salf_dt_movto").cast("string"), "yyyyMMdd"
        ).alias("dt_filtro")
    )
    .distinct()
)

data_ing=df_filtro.select("digtao_ptcao").first()[0]
print("data_ing: ",data_ing)
print(type(data_ing))
dt_evt=int(df_filtro.select("salf_dt_evento").first()[0])
data_ref = str(dt_evt)
data_ref = datetime.strptime(data_ref, "%Y%m%d").date()
print(f"dt_evt: {dt_evt}")
print(type(dt_evt))
ano_mes_competencia = str(dt_evt)[:6]
print(f"ano_mes_competencia: {ano_mes_competencia}")


# 1. Executar a validação das tabelas
resultado_validacao = validar_tabelas_para_consolidacao(
    STR_CATALOGO=f"{STR_CATALOGO}",
    STR_SCHEMA=f"{STR_SCHEMA}",
    table_names_list=LISTA_TABELAS,
    partition_column="digtao_ptcao"
)

# 2. Define o status do log de forma condicional e clara
sucesso_geral_validacao = controlar_fluxo_consolidacao(resultado_validacao)
log_type = 'OK' if sucesso_geral_validacao else 'ERRO'

gerar_log_execucao_e_gerenciar_tabela(
    nome_notebook=NOME_NOTEBOOK,
    nome_projeto=NOME_PROJETO,
    status=log_type,
    log_execucao=resultado_validacao,
    log_table_full_path=LOGS_EXECUCOES
)

if not sucesso_geral_validacao:
    dbutils.notebook.exit("Execução interrompida devido à falha na validação.")
    
    
"""
    Forçando uma data
"""
#data_ing="2025-06-03"
#dt_evt=20250530


#data_ing="2025-06-04"
#dt_evt=20250602

data_ing="2025-06-05"
dt_evt=20250603

#data_ing="2025-06-06"
#dt_evt=20250604

#data_ing="2025-06-07"
#dt_evt=20250605

#data_ing="2025-06-10"
#dt_evt=20250606

ano_mes_competencia = str(dt_evt)[:6]



# Carrega evtosalf
@registrar_execucao_com_log(
    etapa="CARGA_EVTOSALF",
    sucesso="Carga de evtosalf e agregação realizada com sucesso.",
    erro="Falha ao carregar ou agregar evtosalf."
)
def carregar_evtosalf():
    df_evtosalf = (
        spark.table(f"`{STR_CATALOGO}`.`{STR_SCHEMA}`.evtosalf")
        .filter(
            # Condição para validar se dt_evt consta em dt_movto ou dt_evento
            (                                   
                (col("salf_dt_movto") == dt_evt) | 
                (col("salf_dt_evento") == dt_evt)
            )
        )
        .select(
            f.lpad(col("salf_agencia").cast("string"), MAX_LENGTH_AGENCIA, "0").alias("CD_AGENCIA"),
            f.lpad(col("salf_conta").cast("string"), MAX_LENGTH_CONTA, "0").alias("CD_CONTA"),
            f.lpad(col("salf_grupo").cast("string"), MAX_LENGTH_GRUPO, "0").alias("CD_GRP_CONTABIL"),
            f.lpad(col("salf_subgrupo").cast("string"), MAX_LENGTH_SUBGRUPO, "0").alias("CD_SGRP_CONTABIL"),
            f.concat(col("CD_GRP_CONTABIL"), col("CD_SGRP_CONTABIL")).alias("CD_IND_PRODUTO"),
            col("salf_receita_dia").alias("RECEITA_DIA_BRUTA"),
            col("salf_saldo_vinculado").alias("VLR_SALDO_VINCULADO_CONTA"),
            col("salf_saldo_dv").alias("VLR_SALDO_CONTABIL"),
            col("salf_despesa_fgc_dia").alias("VLR_DESP_APROPRIAR"),
            col("salf_saldo_disponivel").alias("VLR_SALDO_DISPON_CONTA"),
            when(col("salf_saldo_disponivel") >= 0, col("salf_saldo_disponivel"))
                .otherwise(0).alias("VLR_SALDO_ATUAL_ATIVO"),
            when(col("salf_saldo_disponivel") < 0, col("salf_saldo_disponivel"))
                .otherwise(0).alias("VLR_SALDO_ATUAL_PASSIVO"),
            col("salf_saldo_dv").alias("VLR_SALDO_ATUAL"),
            col("salf_saldo_total").alias("VLR_SALDO_TOTAL_CONTA"),
            col("salf_variacao_saldo_dv").alias("VLR_VARIACAO_SALDO"),
            col("salf_dt_competencia").alias("ANO_MES_COMPETENCIA"),
            f.when(col('salf_dt_movto') == dt_evt, col('salf_dt_movto'))
                .when(col('salf_dt_evento') == dt_evt, col('salf_dt_evento'))
                .otherwise(f.lit(dt_evt))
                .alias('DT_REF'),
            f.col("digtao_ptcao")
        ).distinct()
    )

    if df_evtosalf.isEmpty():
        raise ValueError("df_evtosalf sem registros. Execução interrompida.")

    df_evtosalf_agg = (
        df_evtosalf
        .groupBy(
            col("CD_AGENCIA"),
            col("CD_CONTA"),
            col("CD_GRP_CONTABIL"),
            col("CD_SGRP_CONTABIL"),
            col("CD_IND_PRODUTO"),
            col("ANO_MES_COMPETENCIA"),
            col("DT_REF")
        )
        .agg(
            sum("VLR_SALDO_VINCULADO_CONTA").alias("VLR_SALDO_VINCULADO_CONTA"),
            sum("VLR_SALDO_CONTABIL").alias("VLR_SALDO_CONTABIL"),
            sum("VLR_SALDO_DISPON_CONTA").alias("VLR_SALDO_DISPON_CONTA"),
            sum("VLR_SALDO_ATUAL_ATIVO").alias("VLR_SALDO_ATUAL_ATIVO"),
            sum("VLR_SALDO_ATUAL_PASSIVO").alias("VLR_SALDO_ATUAL_PASSIVO"),
            sum("VLR_SALDO_ATUAL").alias("VLR_SALDO_ATUAL"),
            sum("VLR_SALDO_TOTAL_CONTA").alias("VLR_SALDO_TOTAL_CONTA"),
            sum("RECEITA_DIA_BRUTA").alias("VLR_DESP_APROPRIAR_DIA"),
            sum("VLR_DESP_APROPRIAR").alias("VLR_DESP_APROPRIAR"),
            sum("VLR_VARIACAO_SALDO").alias("VLR_VARIACAO_SALDO")
        )
    )
    
    # Cria o ID_CONTRATO no df_evtosalf_agg para simplificar join
    df_evtosalf_agg = create_id_contrato_generico(
        df_evtosalf_agg, 
        "ID_CONTRATO", 
        "CD_AGENCIA", "CD_CONTA"
    )

    #display(df_evtosalf_agg)

    return df_evtosalf_agg

df_evtosalf_agg = carregar_evtosalf()


tabela=f"`{STR_CATALOGO}`.`{STR_SCHEMA}`.evtarifa"

# Carrega evtarifa
@registrar_execucao_com_log(
    etapa="CARGA_EVTARIFA",
    sucesso="Carga de evtarifa e agregação realizada com sucesso.",
    erro="Falha ao carregar ou agregar evtarifa."
)
def carregar_evtarifa():
    """
        Valida se tem uma data de movimento em específico
        Caso contrário filtra pelo MAX digtao_ptcao
    """
    df_filtrado = spark.table(tabela).filter(
        (                                   
            (col("mov_dt_movto") == dt_evt) | 
            (col("mov_dt_evento") == dt_evt)
        )
    )

    if df_filtrado.isEmpty():
        # 1 - Carrega a tabela e encontra a data de ingestão máxima
        df_inicial = spark.table(tabela)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        # 2 - Filtra o DataFrame para trazer somente os registros da última data de ingestão
        df_filtrado = (
            df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
        )
    else:
        df_filtrado =  spark.table(tabela).filter(
            (col("digtao_ptcao") == data_ing) &
            (col("mov_dt_evento") == dt_evt) 
        )

    df_evtarifa = (
        df_filtrado
        .select(
            f.lpad(col("mov_agencia").cast("string"), MAX_LENGTH_AGENCIA, "0").alias("MOV_AGENCIA"),
            f.lpad(col("mov_conta").cast("string"), MAX_LENGTH_CONTA, "0").alias("MOV_CONTA"),
            f.lpad(col("mov_grupo").cast("string"), MAX_LENGTH_GRUPO, "0").alias("MOV_GRUPO"),
            f.lpad(col("mov_subgrupo").cast("string"), MAX_LENGTH_SUBGRUPO, "0").alias("MOV_SUBGRUPO"),
            f.concat(
                f.lpad(col("mov_grupo").cast("string"), MAX_LENGTH_GRUPO, "0"),
                f.lpad(col("mov_subgrupo").cast("string"), MAX_LENGTH_SUBGRUPO, "0")
            ).alias("MOV_CD_IND_PRODUTO"),
            col('mov_valor_lancto').alias("VLR_TARIFA"),
            # --- Lógica para DT_REF: Intercalar e trazer NULL se não combinar ---
            f.when(col('mov_dt_movto') == dt_evt, col('mov_dt_movto'))
            .when(col('mov_dt_evento') == dt_evt, col('mov_dt_evento'))
            .otherwise(f.lit(dt_evt))
            .alias('DT_REF'),
            f.col("digtao_ptcao")
        )
        .distinct()
    )

    if df_evtarifa.isEmpty():
        raise ValueError("df_evtarifa sem registros. Execução interrompida.")
    
    df_evtarifa_agg = (
        df_evtarifa
        .groupBy(
            col('MOV_AGENCIA'),
            col('MOV_CONTA'),
            col('MOV_GRUPO'),
            col('MOV_SUBGRUPO'),
            col("MOV_CD_IND_PRODUTO"),
            col('DT_REF')
        )
        .agg(
            sum('VLR_TARIFA').alias('VLR_TARIFA')
        )
    ) 

    # Cria o ID_CONTRATO no df_evtarifa_agg para simplificar join
    df_evtarifa_agg = create_id_contrato_generico(
        df_evtarifa_agg, 
        "ID_CONTRATO", 
        "MOV_AGENCIA", "MOV_CONTA"
    )
    #display(df_evtarifa_agg)
    
    return df_evtarifa_agg
    
df_evtarifa_agg = carregar_evtarifa()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_evtosalf_agg
nome_principal = "df_evtosalf_agg"

# Atributo 2: DataFrame Secundário
df_secundario = df_evtarifa_agg
nome_secundario = "df_evtarifa_agg"

# Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================

print("--- INICIANDO SCRIPT DE RECONCILIAÇÃO DE CHAVES ---")
print(f"Principal: {nome_principal}")
print(f"Secundário: {nome_secundario}")
print(f"Chave: {coluna_chave}\n")

try:
    # --- ETAPA DE PREPARAÇÃO ---
    # Para otimizar, vamos trabalhar apenas com as chaves distintas de cada DataFrame
    df_keys_principal = df_principal.select(coluna_chave).distinct()
    df_keys_secundario = df_secundario.select(coluna_chave).distinct()

    # Colocar em cache para acelerar as múltiplas consultas
    df_keys_principal.cache()
    df_keys_secundario.cache()

    # --- ANÁLISE 1: IDs de Contrato em COMUM (Intersecção) ---
    print(f"\n--- 1. Análise de IDs em COMUM ---")

    df_ids_comuns = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="inner"
    )

    total_ids_comuns = df_ids_comuns.count()
    print(f"Resultado: {total_ids_comuns} IDs de Contrato são comuns a ambos os DataFrames.")
    if total_ids_comuns > 0:
        print("Exemplos de IDs em comum:")
        display(df_ids_comuns.limit(10))

    # --- ANÁLISE 2: IDs de Contrato NÃO COMUNS (Diferenças) ---

    # --- 2.1: IDs exclusivos do DataFrame Principal ---
    print(f"\n--- 2. Análise de IDs EXCLUSIVOS do DataFrame '{nome_principal}' ---")
    df_principal_exclusivos = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="left_anti"
    )

    total_principal_exclusivos = df_principal_exclusivos.count()
    print(f"Resultado: {total_principal_exclusivos} IDs de Contrato existem APENAS no DataFrame principal.")
    if total_principal_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_principal}':")
        display(df_principal_exclusivos.limit(10))

    # --- 2.2: IDs exclusivos do DataFrame Secundário ---
    print(f"\n--- 3. Análise de IDs EXCLUSIVOS do DataFrame '{nome_secundario}' ---")
    df_secundario_exclusivos = df_keys_secundario.join(
        df_keys_principal,
        on=coluna_chave,
        how="left_anti"
    )

    total_secundario_exclusivos = df_secundario_exclusivos.count()
    print(f"Resultado: {total_secundario_exclusivos} IDs de Contrato existem APENAS no DataFrame secundário.")
    if total_secundario_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_secundario}':")
        display(df_secundario_exclusivos.limit(10))

    # --- SUMÁRIO DA RECONCILIAÇÃO ---
    print("\n--- ✅ SUMÁRIO FINAL DA RECONCILIAÇÃO ---")
    
    total_principal_calculado = total_ids_comuns + total_principal_exclusivos
    total_secundario_calculado = total_ids_comuns + total_secundario_exclusivos
    
    print(f"Contagem de chaves distintas em '{nome_principal}': {total_principal_calculado}")
    print(f"Contagem de chaves distintas em '{nome_secundario}': {total_secundario_calculado}")
    print(f"Contagem de chaves em comum: {total_ids_comuns}")
    print(f"Contagem de chaves divergentes (total): {total_principal_exclusivos + total_secundario_exclusivos}")

finally:
    # --- ETAPA DE LIMPEZA ---
    # Libera os DataFrames da memória cache
    df_keys_principal.unpersist()
    df_keys_secundario.unpersist()
    print("\nCache limpo.")
    
    
# 1º JOIN: df_evtosalf_agg (Tabela Principal) com df_evtarifa_agg
@registrar_execucao_com_log(
    etapa="CARGA_CONSOLIDADO_TARIFA",
    sucesso="Carga de consolidado tarifa realizada com sucesso.",
    erro="Falha ao carregar carga de consolidado tarifa."
)
def carregar_consolidado_tarifa():
    df_consolidado_tarifa = (
        df_evtosalf_agg.alias("base")
        .join(
            df_evtarifa_agg.alias("tarifa"),
            on="ID_CONTRATO",
            how="left"
        )
        .select(
            col("base.*"),             # todas as colunas da base principal
            col("tarifa.VLR_TARIFA")   # tarifa agregada
        )
    )
    if df_consolidado_tarifa.isEmpty():
        log_informativo(
            etapa="CARGA_CONSOLIDADO_TARIFA",
            mensagem="df_consolidado_tarifa sem registros.",
            nome_notebook=NOME_NOTEBOOK,
            nome_projeto=NOME_PROJETO,
            log_table=log_table_full_path
        )
        dbutils.notebook.exit("df_consolidado_tarifa sem registros.")
    
    #display(df_consolidado_tarifa)
    
    return df_consolidado_tarifa
    
df_consolidado_tarifa = carregar_consolidado_tarifa()



tabela = f"`{STR_CATALOGO}`.`{STR_SCHEMA}`.evestorn"

# Carrega evestorn
@registrar_execucao_com_log(
    etapa="CARGA_EVESTORN",
    sucesso="Carga de evestorn e agregação realizada com sucesso.",
    erro="Falha ao carregar ou agregar evestorn."
)
def carregar_evestorn():
    """
        Valida se tem uma data de movimento em específico
        Caso contrário filtra pelo MAX digtao_ptcao
    """
    
    df_filtrado_inicial = spark.table(tabela).filter(
        (col("salp_dt_movto") == dt_evt) |
        (col("salp_dt_evento") == dt_evt)
    )

    df_filtrado = None
    if df_filtrado_inicial.isEmpty():
        print("Vazio, pegando pelo max de digtao_ptcao")
        df_inicial = spark.table(tabela)
        # Otimização para evitar o .collect()
        max_data_ingestao_df = df_inicial.filter(col("digtao_ptcao") <= data_ing).select(f.max("digtao_ptcao"))
        df_filtrado = df_inicial.join(max_data_ingestao_df, df_inicial.digtao_ptcao == max_data_ingestao_df.columns[0]).drop(max_data_ingestao_df.columns[0])
    else:
        df_filtrado = df_filtrado_inicial

    df_evestorn_final = (
        df_filtrado
        .select(
            f.lpad(col("salp_agencia").cast("string"), MAX_LENGTH_AGENCIA, "0").alias("SALP_AGENCIA"),
            f.lpad(col("salp_conta").cast("string"), MAX_LENGTH_CONTA, "0").alias("SALP_CONTA"),
            f.lpad(col('salp_grupo').cast("string"), MAX_LENGTH_GRUPO, "0").alias("SALP_GRUPO"),
            f.lpad(col('salp_subgrupo').cast("string"), MAX_LENGTH_SUBGRUPO, "0").alias("SALP_SUBGRUPO"),
            f.concat(
                f.lpad(col("salp_grupo").cast("string"), MAX_LENGTH_GRUPO, "0"),
                f.lpad(col("salp_subgrupo").cast("string"), MAX_LENGTH_SUBGRUPO, "0")
            ).alias("SALP_CD_IND_PRODUTO"),
            f.when(col('salp_dt_movto') == dt_evt, col('salp_dt_movto'))
                .when(col('salp_dt_evento') == dt_evt, col('salp_dt_evento'))
                .otherwise(f.lit(dt_evt))
                .alias('DT_REF'),
            f.col("digtao_ptcao")
        )
        .distinct()
    )

    if df_evestorn_final.isEmpty():
        raise ValueError("df_evestorn sem registros após o distinct. Execução interrompida.")
    
    # A agregação (groupBy + agg) foi removida por ser desnecessária.
    # A função de criação do ID_CONTRATO é chamada diretamente no DataFrame resultante.
    df_evestorn_final = create_id_contrato_generico(
        df_evestorn_final, 
        "ID_CONTRATO",
        "SALP_AGENCIA", "SALP_CONTA"
    )

    #display(df_evestorn_final)

    return df_evestorn_final
    
df_evestorn_final = carregar_evestorn()



from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_consolidado_tarifa
nome_principal = "df_consolidado_tarifa"

# Atributo 2: DataFrame Secundário
df_secundario = df_evestorn_final
nome_secundario = "df_evestorn_final"

# Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================

print("--- INICIANDO SCRIPT DE RECONCILIAÇÃO DE CHAVES ---")
print(f"Principal: {nome_principal}")
print(f"Secundário: {nome_secundario}")
print(f"Chave: {coluna_chave}\n")

try:
    # --- ETAPA DE PREPARAÇÃO ---
    # Para otimizar, vamos trabalhar apenas com as chaves distintas de cada DataFrame
    df_keys_principal = df_principal.select(coluna_chave).distinct()
    df_keys_secundario = df_secundario.select(coluna_chave).distinct()

    # Colocar em cache para acelerar as múltiplas consultas
    df_keys_principal.cache()
    df_keys_secundario.cache()

    # --- ANÁLISE 1: IDs de Contrato em COMUM (Intersecção) ---
    print(f"\n--- 1. Análise de IDs em COMUM ---")

    df_ids_comuns = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="inner"
    )

    total_ids_comuns = df_ids_comuns.count()
    print(f"Resultado: {total_ids_comuns} IDs de Contrato são comuns a ambos os DataFrames.")
    if total_ids_comuns > 0:
        print("Exemplos de IDs em comum:")
        display(df_ids_comuns.limit(10))

    # --- ANÁLISE 2: IDs de Contrato NÃO COMUNS (Diferenças) ---

    # --- 2.1: IDs exclusivos do DataFrame Principal ---
    print(f"\n--- 2. Análise de IDs EXCLUSIVOS do DataFrame '{nome_principal}' ---")
    df_principal_exclusivos = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="left_anti"
    )

    total_principal_exclusivos = df_principal_exclusivos.count()
    print(f"Resultado: {total_principal_exclusivos} IDs de Contrato existem APENAS no DataFrame principal.")
    if total_principal_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_principal}':")
        display(df_principal_exclusivos.limit(10))

    # --- 2.2: IDs exclusivos do DataFrame Secundário ---
    print(f"\n--- 3. Análise de IDs EXCLUSIVOS do DataFrame '{nome_secundario}' ---")
    df_secundario_exclusivos = df_keys_secundario.join(
        df_keys_principal,
        on=coluna_chave,
        how="left_anti"
    )

    total_secundario_exclusivos = df_secundario_exclusivos.count()
    print(f"Resultado: {total_secundario_exclusivos} IDs de Contrato existem APENAS no DataFrame secundário.")
    if total_secundario_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_secundario}':")
        display(df_secundario_exclusivos.limit(10))

    # --- SUMÁRIO DA RECONCILIAÇÃO ---
    print("\n--- ✅ SUMÁRIO FINAL DA RECONCILIAÇÃO ---")
    
    total_principal_calculado = total_ids_comuns + total_principal_exclusivos
    total_secundario_calculado = total_ids_comuns + total_secundario_exclusivos
    
    print(f"Contagem de chaves distintas em '{nome_principal}': {total_principal_calculado}")
    print(f"Contagem de chaves distintas em '{nome_secundario}': {total_secundario_calculado}")
    print(f"Contagem de chaves em comum: {total_ids_comuns}")
    print(f"Contagem de chaves divergentes (total): {total_principal_exclusivos + total_secundario_exclusivos}")

finally:
    # --- ETAPA DE LIMPEZA ---
    # Libera os DataFrames da memória cache
    df_keys_principal.unpersist()
    df_keys_secundario.unpersist()
    print("\nCache limpo.")
    
    
    
# 2º JOIN: df_consolidado_tarifa com df_evestorn_final
@registrar_execucao_com_log(
    etapa="CARGA_CONSOLIDADO_EVESTORN_AGG",
    sucesso="Carga de consolidado_evestorn_agg realizada com sucesso.",
    erro="Falha ao carregar consolidado_evestorn_agg."
)
def carregar_consolidado_evestorn_agg():
    # Como a única coluna que era adicionada neste join ('ESTORNO_SALDO_PROVISORIO') foi removida
    # na etapa anterior, a operação de JOIN se tornou desnecessária.
    # O DataFrame resultante é simplesmente o DataFrame de entrada.
    df_consolidado_evestorn_agg = df_consolidado_tarifa
    
    if df_consolidado_evestorn_agg.isEmpty():
        log_informativo(
            etapa="CARGA_CONSOLIDADO_EVESTORN_AGG",
            mensagem="df_consolidado_evestorn_agg sem registros.",
            nome_notebook=NOME_NOTEBOOK,
            nome_projeto=NOME_PROJETO,
            log_table=log_table_full_path
        )
        dbutils.notebook.exit("df_consolidado_evestorn_agg sem registros.")
    
    #display(df_consolidado_evestorn_agg)

    return df_consolidado_evestorn_agg
    
df_consolidado_evestorn_agg = carregar_consolidado_evestorn_agg()



# Carrega evsdopro
tabela=f"`{STR_CATALOGO}`.`{STR_SCHEMA}`.evsdopro"

@registrar_execucao_com_log(
    etapa="CARGA_EVSDOPRO",
    sucesso="Carga de evsdopro e agregação realizada com sucesso.",
    erro="Falha ao carregar ou agregar evsdopro."
)
def carregar_evsdopro_agg():
    """
        Valida se tem uma data de movimento em específico
        Caso contrário filtra pelo MAX digtao_ptcao
    """
    df_filtrado = spark.table(tabela).filter(
        (col("salp_dt_movto") == dt_evt) |
        (col("salp_dt_evento") == dt_evt)
    )

    if df_filtrado.isEmpty():
        print("Vazio, pegando pelo max de digtao_ptcao")
        # 1 - Carrega a tabela e encontra a data de ingestão máxima
        df_inicial = spark.table(tabela)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        # 2 - Filtra o DataFrame para trazer somente os registros da última data de ingestão
        df_filtrado = (
            df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
        )

    df_evsdoprod = (
        df_filtrado
        .select(
            f.lpad(col("salp_agencia").cast("string"), MAX_LENGTH_AGENCIA, "0").alias("SALP_AGENCIA"),
            f.lpad(col("salp_conta").cast("string"), MAX_LENGTH_CONTA, "0").alias("SALP_CONTA"),
            f.lpad(col("salp_grupo").cast("string"), MAX_LENGTH_GRUPO, "0").alias("SALP_GRUPO"),
            f.lpad(col("salp_subgrupo").cast("string"), MAX_LENGTH_SUBGRUPO, "0").alias("SALP_SUBGRUPO"),
            f.concat(
                f.lpad(col("salp_grupo").cast("string"), MAX_LENGTH_GRUPO, "0"),
                f.lpad(col("salp_subgrupo").cast("string"), MAX_LENGTH_SUBGRUPO, "0")
            ).alias("SALP_CD_IND_PRODUTO"),
            f.when(col('salp_dt_movto') == dt_evt, col('salp_dt_movto'))
                .when(col('salp_dt_evento') == dt_evt, col('salp_dt_evento'))
                .otherwise(f.lit(dt_evt))
                .alias('DT_REF'),
                f.col("digtao_ptcao")
        ).distinct()
    )

    if df_evsdoprod.isEmpty():
        raise ValueError("df_evsdoprod sem registros. Execução interrompida.")

    df_evsdoprod = create_id_contrato_generico(
        df_evsdoprod, 
        "ID_CONTRATO",
        "SALP_AGENCIA", "SALP_CONTA"
    )

    #display(df_evsdoprod)
    
    return df_evsdoprod

df_evsdoprod = carregar_evsdopro_agg()



from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_consolidado_evestorn_agg
nome_principal = "df_consolidado_evestorn_agg"

# Atributo 2: DataFrame Secundário
df_secundario = df_evsdoprod
nome_secundario = "df_evsdoprod"

# Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================

print("--- INICIANDO SCRIPT DE RECONCILIAÇÃO DE CHAVES ---")
print(f"Principal: {nome_principal}")
print(f"Secundário: {nome_secundario}")
print(f"Chave: {coluna_chave}\n")

try:
    # --- ETAPA DE PREPARAÇÃO ---
    # Para otimizar, vamos trabalhar apenas com as chaves distintas de cada DataFrame
    df_keys_principal = df_principal.select(coluna_chave).distinct()
    df_keys_secundario = df_secundario.select(coluna_chave).distinct()

    # Colocar em cache para acelerar as múltiplas consultas
    df_keys_principal.cache()
    df_keys_secundario.cache()

    # --- ANÁLISE 1: IDs de Contrato em COMUM (Intersecção) ---
    print(f"\n--- 1. Análise de IDs em COMUM ---")

    df_ids_comuns = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="inner"
    )

    total_ids_comuns = df_ids_comuns.count()
    print(f"Resultado: {total_ids_comuns} IDs de Contrato são comuns a ambos os DataFrames.")
    if total_ids_comuns > 0:
        print("Exemplos de IDs em comum:")
        display(df_ids_comuns.limit(10))

    # --- ANÁLISE 2: IDs de Contrato NÃO COMUNS (Diferenças) ---

    # --- 2.1: IDs exclusivos do DataFrame Principal ---
    print(f"\n--- 2. Análise de IDs EXCLUSIVOS do DataFrame '{nome_principal}' ---")
    df_principal_exclusivos = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="left_anti"
    )

    total_principal_exclusivos = df_principal_exclusivos.count()
    print(f"Resultado: {total_principal_exclusivos} IDs de Contrato existem APENAS no DataFrame principal.")
    if total_principal_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_principal}':")
        display(df_principal_exclusivos.limit(10))

    # --- 2.2: IDs exclusivos do DataFrame Secundário ---
    print(f"\n--- 3. Análise de IDs EXCLUSIVOS do DataFrame '{nome_secundario}' ---")
    df_secundario_exclusivos = df_keys_secundario.join(
        df_keys_principal,
        on=coluna_chave,
        how="left_anti"
    )

    total_secundario_exclusivos = df_secundario_exclusivos.count()
    print(f"Resultado: {total_secundario_exclusivos} IDs de Contrato existem APENAS no DataFrame secundário.")
    if total_secundario_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_secundario}':")
        display(df_secundario_exclusivos.limit(10))

    # --- SUMÁRIO DA RECONCILIAÇÃO ---
    print("\n--- ✅ SUMÁRIO FINAL DA RECONCILIAÇÃO ---")
    
    total_principal_calculado = total_ids_comuns + total_principal_exclusivos
    total_secundario_calculado = total_ids_comuns + total_secundario_exclusivos
    
    print(f"Contagem de chaves distintas em '{nome_principal}': {total_principal_calculado}")
    print(f"Contagem de chaves distintas em '{nome_secundario}': {total_secundario_calculado}")
    print(f"Contagem de chaves em comum: {total_ids_comuns}")
    print(f"Contagem de chaves divergentes (total): {total_principal_exclusivos + total_secundario_exclusivos}")

finally:
    # --- ETAPA DE LIMPEZA ---
    # Libera os DataFrames da memória cache
    df_keys_principal.unpersist()
    df_keys_secundario.unpersist()
    print("\nCache limpo.")
    
    
    
# 3º JOIN: df_consolidado_evestorn_agg com df_evsdoprod
@registrar_execucao_com_log(
    etapa="CARGA_CONSOLIDADO_EVSDOPRO_AGG",
    sucesso="Carga de consolidado_evsdoprod_agg realizada com sucesso.",
    erro="Falha ao carregar consolidado_evsdoprod_agg."
)
def carregar_consolidado_evsdopro_agg():
    # Como a única coluna que era adicionada neste join ('SALDO_PROVISORIO') foi removida
    # na etapa anterior, a operação de JOIN se tornou desnecessária.
    # O DataFrame resultante é simplesmente o DataFrame de entrada.
    df_consolidado_evsdoprod_agg = df_consolidado_evestorn_agg
    
    if df_consolidado_evsdoprod_agg.isEmpty():
        log_informativo(
            etapa="CARGA_CONSOLIDADO_EVSDOPROD_AGG",
            mensagem="df_consolidado_evsdoprod_agg sem registros.",
            nome_notebook=NOME_NOTEBOOK,
            nome_projeto=NOME_PROJETO,
            log_table=log_table_full_path
        )
        dbutils.notebook.exit("df_consolidado_evsdoprod_agg sem registros.")
    
    return df_consolidado_evsdoprod_agg

df_consolidado_evsdoprod_agg = carregar_consolidado_evsdopro_agg()

#print("\nDataFrame final da etapa (sem alterações):")
#display(df_consolidado_evsdoprod_agg)



# Carrega evctadep
tabela=f"`{STR_CATALOGO}`.`{STR_SCHEMA}`.evctadep"

@registrar_execucao_com_log(
    etapa="CARGA_EVCTADEP",
    sucesso="Carga de evctadep realizada com sucesso.",
    erro="Falha ao carregar evctadep."
)
def carregar_evctadep():
    """
        Valida se tem uma data de movimento em específico
        Caso contrário filtra pelo MAX digtao_ptcao
    """
    # 1 - Carrega a tabela e encontra a data de ingestão máxima
    # Busca sempre por registros <= a ultima data de ingestao para poder trazer o maximo de registros cadastrais
    # Solicitação feita por Fulvio em 12/09/2025
    df_inicial = spark.read.table(tabela)
    max_data_ingestao = df_inicial.agg(f.max("digtao_ptcao")).collect()[0][0]

    df_filtrado = (
        df_inicial.filter(col("digtao_ptcao") <= max_data_ingestao)
    )

    df_evctadep = (
        df_filtrado
        .select(
            f.lpad(col("ctdp_agencia").cast("string"), MAX_LENGTH_AGENCIA, "0").alias("CTDP_AGENCIA"),
            f.lpad(col("ctdp_conta").cast("string"), MAX_LENGTH_CONTA, "0").alias("CTDP_CONTA"),
            f.lpad(col("ctdp_grupo").cast("string"), MAX_LENGTH_GRUPO, "0").alias("CTDP_GRUPO"),
            f.lpad(col("ctdp_subgrupo").cast("string"), MAX_LENGTH_SUBGRUPO, "0").alias("CTDP_SUBGRUPO"),
            f.concat(
                f.lpad(col("ctdp_grupo").cast("string"), MAX_LENGTH_GRUPO, "0"),       # Use col("ctdp_grupo")
                f.lpad(col("ctdp_subgrupo").cast("string"), MAX_LENGTH_SUBGRUPO, "0")  # Use col("ctdp_subgrupo")
            ).alias("CTDP_CD_IND_PRODUTO"),
            col("ctdp_tipo_pessoa").cast(StringType()).alias("TP_PESSOA"),
            col("ctdp_ccgc_cpf_num").cast(StringType()).alias("CPF_CNPJ_CORPO"),
            col("ctdp_ccgc_cpf_filial").cast(StringType()).alias("CPF_CNPJ_FILIAL"),
            col("ctdp_ccgc_cpf_controle").cast(StringType()).alias("CPF_CNPJ_CTRL"),
            f.when(col('ctdp_dt_movto') == dt_evt, col('ctdp_dt_movto'))
                .otherwise(f.lit(dt_evt))
                .alias('DT_REF'),
            f.col("digtao_ptcao")
        )
        .distinct()
    )

    if df_evctadep.isEmpty():
        raise ValueError("df_evctadep sem registros. Execução interrompida.")

    df_evctadep=create_id_contrato_generico(
        df_evctadep, 
        "ID_CONTRATO",
        "CTDP_AGENCIA", "CTDP_CONTA"
    )

    #df_evctadep = aplicar_row_number_ultima_atualizacao(
    #    df=df_evctadep,
    #    partition_cols=['ID_CONTRATO'],
    #    order_by_col='digtao_ptcao'
    #)
    df_evctadep = aplicar_row_number_ultima_atualizacao(
        df=df_evctadep,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["digtao_ptcao"],
        order_desc=True
    )

    

    # Aplica DT_EVT para a coluna DT_REF depois do row_number para ser particionado na data referida
    df_evctadep = df_evctadep.withColumn("DT_REF", F.lit(dt_evt))

    
    #display(df_evctadep)

    return df_evctadep

df_evctadep = carregar_evctadep()



from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_consolidado_evsdoprod_agg
nome_principal = "df_consolidado_evsdoprod_agg"

# Atributo 2: DataFrame Secundário
df_secundario = df_evctadep
nome_secundario = "df_evctadep"

# Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================

print("--- INICIANDO SCRIPT DE RECONCILIAÇÃO DE CHAVES ---")
print(f"Principal: {nome_principal}")
print(f"Secundário: {nome_secundario}")
print(f"Chave: {coluna_chave}\n")

try:
    # --- ETAPA DE PREPARAÇÃO ---
    # Para otimizar, vamos trabalhar apenas com as chaves distintas de cada DataFrame
    df_keys_principal = df_principal.select(coluna_chave).distinct()
    df_keys_secundario = df_secundario.select(coluna_chave).distinct()

    # Colocar em cache para acelerar as múltiplas consultas
    df_keys_principal.cache()
    df_keys_secundario.cache()

    # --- ANÁLISE 1: IDs de Contrato em COMUM (Intersecção) ---
    print(f"\n--- 1. Análise de IDs em COMUM ---")

    df_ids_comuns = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="inner"
    )

    total_ids_comuns = df_ids_comuns.count()
    print(f"Resultado: {total_ids_comuns} IDs de Contrato são comuns a ambos os DataFrames.")
    if total_ids_comuns > 0:
        print("Exemplos de IDs em comum:")
        display(df_ids_comuns.limit(10))

    # --- ANÁLISE 2: IDs de Contrato NÃO COMUNS (Diferenças) ---

    # --- 2.1: IDs exclusivos do DataFrame Principal ---
    print(f"\n--- 2. Análise de IDs EXCLUSIVOS do DataFrame '{nome_principal}' ---")
    df_principal_exclusivos = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="left_anti"
    )

    total_principal_exclusivos = df_principal_exclusivos.count()
    print(f"Resultado: {total_principal_exclusivos} IDs de Contrato existem APENAS no DataFrame principal.")
    if total_principal_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_principal}':")
        display(df_principal_exclusivos.limit(10))

    # --- 2.2: IDs exclusivos do DataFrame Secundário ---
    print(f"\n--- 3. Análise de IDs EXCLUSIVOS do DataFrame '{nome_secundario}' ---")
    df_secundario_exclusivos = df_keys_secundario.join(
        df_keys_principal,
        on=coluna_chave,
        how="left_anti"
    )

    total_secundario_exclusivos = df_secundario_exclusivos.count()
    print(f"Resultado: {total_secundario_exclusivos} IDs de Contrato existem APENAS no DataFrame secundário.")
    if total_secundario_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_secundario}':")
        display(df_secundario_exclusivos.limit(10))

    # --- SUMÁRIO DA RECONCILIAÇÃO ---
    print("\n--- ✅ SUMÁRIO FINAL DA RECONCILIAÇÃO ---")
    
    total_principal_calculado = total_ids_comuns + total_principal_exclusivos
    total_secundario_calculado = total_ids_comuns + total_secundario_exclusivos
    
    print(f"Contagem de chaves distintas em '{nome_principal}': {total_principal_calculado}")
    print(f"Contagem de chaves distintas em '{nome_secundario}': {total_secundario_calculado}")
    print(f"Contagem de chaves em comum: {total_ids_comuns}")
    print(f"Contagem de chaves divergentes (total): {total_principal_exclusivos + total_secundario_exclusivos}")

finally:
    # --- ETAPA DE LIMPEZA ---
    # Libera os DataFrames da memória cache
    df_keys_principal.unpersist()
    df_keys_secundario.unpersist()
    print("\nCache limpo.")
    
    
    
# Consolidação final
@registrar_execucao_com_log(
    etapa="CARGA_CONSOLIDACAO_FINAL",
    sucesso="Carga de consolidacao final realizada com sucesso.",
    erro="Falha ao carregar consolidacao final."
)
def carregar_consolidacao_final():
    """
    Realiza a junção do DataFrame principal com dados cadastrais,
    garantindo que não haja duplicação de valores.
    """
    
    # Desduplicar a tabela secundária
    # Agrupamos pelo ID_CONTRATO e pegamos o primeiro registro encontrado para cada
    # campo cadastral. Isso garante que teremos apenas uma linha por contrato.
    print("Iniciando a desduplicação do DataFrame 'df_evctadep'...")
    df_evctadep_deduplicado = (
        df_evctadep
        .groupBy("ID_CONTRATO")
        .agg(
            F.first("TP_PESSOA", ignorenulls=True).alias("TP_PESSOA"),
            F.first("CPF_CNPJ_CORPO", ignorenulls=True).alias("CPF_CNPJ_CORPO"),
            F.first("CPF_CNPJ_FILIAL", ignorenulls=True).alias("CPF_CNPJ_FILIAL"),
            F.first("CPF_CNPJ_CTRL", ignorenulls=True).alias("CPF_CNPJ_CTRL")
        )
    )

    print("Iniciando o join com a tabela desduplicada...")
    df_consolidado_final = (
        df_consolidado_evsdoprod_agg.alias("principal")
        .join(
            df_evctadep_deduplicado.alias("secundario"), on='ID_CONTRATO', how='left'
        )
        .select(
            col("principal.*"),
            col("secundario.TP_PESSOA"),
            col("secundario.CPF_CNPJ_CORPO"),
            col("secundario.CPF_CNPJ_FILIAL"),
            col("secundario.CPF_CNPJ_CTRL")
        )
        .distinct()
    )
    
    return df_consolidado_final

# Chamada da função para executar a consolidação
df_consolidado_final = carregar_consolidacao_final()

#print("Consolidação final concluída com sucesso.")
#display(df_consolidado_final)



#DeltaTable.forName(spark, "pr_explo.d4215s753_aage.tab_flags").update(condition="nome_flag = 'DAV_HISTORICO'", set={"valor_flag": "1"})



"""
    Valida se tabela historica existe e se está com FLAG para carregar dados históricos
    pela primeira e única vez
"""
# Valida se a tabela histórica existe
if spark.catalog.tableExists(TAB_HISTORICA):
    print(f"A tabela histórica '{TAB_HISTORICA}' existe.")
    dav_saldos_historica =  spark.table(f"{TAB_HISTORICA}")
    # Add ANO_MES_COMPETENCIA
    dav_saldos_historica=dav_saldos_historica.withColumn(
        "ANO_MES_COMPETENCIA",
        substring(regexp_replace(col("DT_REF").cast("string"), "-", ""), 1, 6)
    )
    # --- 1. VERIFICAR se a tabela de flag de insgestão historica existe ---
    # Esta tabela possui um flag para permitir que a historica disponibilizada seja utilizada somente na primeira execução
    if not spark.catalog.tableExists(TAB_FLAGS):
        print(f"A tabela '{TAB_FLAGS}' não existe. Iniciando processo de criação...")

        # --- 2. Definição dos Dados e Schema
        schema_flags = StructType([
            StructField("nome_flag", StringType(), False),
            StructField("valor_flag", IntegerType(), False)
        ])

        # Dados que a tabela conterá
        dados = [("DAV_HISTORICO", 1)]

        # --- 3. Criação do DataFrame e Salvamento da Tabela ---
        try:
            df_flag = spark.createDataFrame(data=dados, schema=schema_flags)
            
            print("DataFrame criado com sucesso:")
            df_flag.show()

            df_flag.write.format("delta").saveAsTable(TAB_FLAGS)
            
            print(f"\nTabela '{TAB_FLAGS}' criada com sucesso no formato Delta!")

        except Exception as e:
            raise ValueError(f"Ocorreu um erro ao criar a tabela: {e}")
    else:
        # Valida se a flag dav_historico existe, existindo significa que o dado histórico ja foi carregado
        if (spark.table(f"{TAB_FLAGS}")
                .filter(f"nome_flag = 'DAV_HISTORICO'").count() > 0):
            print("Existe")
        else:
            exec_sql=f"""
                        INSERT INTO {CATALOGO_SCHEMA_ESCRITA}.tab_flags
                        VALUES ('DAV_HISTORICO', 1);
                    """
            spark.sql(exec_sql)




from pyspark.sql.types import *

"""
    ESTTRUTURA CORRETAMENTE BASE HISTORICA PARA PODER CONSOLIDAR
"""
if spark.catalog.tableExists(TAB_HISTORICA):
    dav_saldos_base_historica = dav_saldos_historica.select(
        # Renomeações e Padronizações/Cast para colunas existentes em dav_saldos_historica
        f.col("cd_agencia").alias("CD_AGENCIA"),
        f.col("cd_conta").alias("CD_CONTA"),
        f.col("cd_grp_contabil").alias("CD_GRP_CONTABIL"),
        f.col("cd_sgrp_contabil").alias("CD_SGRP_CONTABIL"),

        # Castings para DecimalType COM REGEXP_REPLACE (vírgula para ponto)
        f.regexp_replace(f.col("VLR_SALDO_VINCULADO_CONTA"), ",", ".").cast(DecimalType(23, 2)).alias("VLR_SALDO_VINCULADO_CONTA"),
        f.regexp_replace(f.col("VLR_SALDO_CONTABIL"), ",", ".").cast(DecimalType(23, 2)).alias("VLR_SALDO_CONTABIL"),
        f.regexp_replace(f.col("VLR_SALDO_DISPON_CONTA"), ",", ".").cast(DecimalType(23, 2)).alias("VLR_SALDO_DISPON_CONTA"),
        f.regexp_replace(f.col("VLR_SALDO_ATUAL_ATIVO"), ",", ".").cast(DecimalType(23, 2)).alias("VLR_SALDO_ATUAL_ATIVO"),
        f.regexp_replace(f.col("VLR_SALDO_ATUAL_PASSIVO"), ",", ".").cast(DecimalType(23, 2)).alias("VLR_SALDO_ATUAL_PASSIVO"),
        f.regexp_replace(f.col("VLR_SALDO_ATUAL"), ",", ".").cast(DecimalType(23, 2)).alias("VLR_SALDO_ATUAL"),
        f.regexp_replace(f.col("VLR_SALDO_TOTAL_CONTA"), ",", ".").cast(DecimalType(23, 2)).alias("VLR_SALDO_TOTAL_CONTA"),
        f.regexp_replace(f.col("VLR_DESP_APROPRIAR_DIA"), ",", ".").cast(DecimalType(27, 6)).alias("VLR_DESP_APROPRIAR_DIA"),
        f.regexp_replace(f.col("VLR_DESP_APROPRIAR"), ",", ".").cast(DecimalType(27, 12)).alias("VLR_DESP_APROPRIAR"),
        f.regexp_replace(f.col("VLR_VARIACAO_SALDO"), ",", ".").cast(DecimalType(23, 2)).alias("VLR_VARIACAO_SALDO"),
        f.regexp_replace(f.col("VLR_TARIFA"), ",", ".").cast(DecimalType(25, 2)).alias("VLR_TARIFA"),

        # Castings para StringType (não precisam de replace se já são strings e não há caracteres estranhos)
        f.col("TP_PESSOA").cast(StringType()).alias("TP_PESSOA"),
        f.col("CPF_CNPJ_CORPO").cast(StringType()).alias("CPF_CNPJ_CORPO"),
        f.col("CPF_CNPJ_FILIAL").cast(StringType()).alias("CPF_CNPJ_FILIAL"),
        f.col("CPF_CNPJ_CTRL").cast(StringType()).alias("CPF_CNPJ_CTRL"),

        #* Castings para integer
        f.regexp_replace(f.col("DT_REF"), "-", "").cast("integer").alias("DT_REF"),

    # Add ANO_MES_COMPETENCIA
    ).withColumn(
        "ANO_MES_COMPETENCIA",
        substring(regexp_replace(col("DT_REF").cast("string"), "-", ""), 1, 6).cast("integer")
    )
    

    dav_saldos_base_historica = dav_saldos_base_historica.withColumn(
        "ID_CONTRATO",
        f.concat_ws(
            "", # Sem separador
            f.col("CD_AGENCIA"),
            f.col("CD_CONTA")
        )
    )

    #dav_saldos_base_historica_r_n = aplicar_row_number_ultima_atualizacao(
    #    df=dav_saldos_base_historica,
    #    partition_cols=[
    #        "ID_CONTRATO",
    #        "DT_REF"
    #    ],
    #    order_by_col="DT_REF",
    #    order_desc=True # Mais recente primeiro
    #)
    dav_saldos_base_historica_r_n = aplicar_row_number_ultima_atualizacao(
        df=dav_saldos_base_historica,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["DT_REF", "VLR_SALDO_CONTABIL"],
        order_desc=True
    )
    
    
    
from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_consolidado_final
nome_principal = "df_consolidado_final"

# Atributo 2: DataFrame Secundário
df_secundario = dav_saldos_base_historica_r_n
nome_secundario = "dav_saldos_base_historica_r_n"

# Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================

print("--- INICIANDO SCRIPT DE RECONCILIAÇÃO DE CHAVES ---")
print(f"Principal: {nome_principal}")
print(f"Secundário: {nome_secundario}")
print(f"Chave: {coluna_chave}\n")

try:
    # --- ETAPA DE PREPARAÇÃO ---
    # Para otimizar, vamos trabalhar apenas com as chaves distintas de cada DataFrame
    df_keys_principal = df_principal.select(coluna_chave).distinct()
    df_keys_secundario = df_secundario.select(coluna_chave).distinct()

    # Colocar em cache para acelerar as múltiplas consultas
    df_keys_principal.cache()
    df_keys_secundario.cache()

    # --- ANÁLISE 1: IDs de Contrato em COMUM (Intersecção) ---
    print(f"\n--- 1. Análise de IDs em COMUM ---")

    df_ids_comuns = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="inner"
    )

    total_ids_comuns = df_ids_comuns.count()
    print(f"Resultado: {total_ids_comuns} IDs de Contrato são comuns a ambos os DataFrames.")
    if total_ids_comuns > 0:
        print("Exemplos de IDs em comum:")
        display(df_ids_comuns.limit(10))

    # --- ANÁLISE 2: IDs de Contrato NÃO COMUNS (Diferenças) ---

    # --- 2.1: IDs exclusivos do DataFrame Principal ---
    print(f"\n--- 2. Análise de IDs EXCLUSIVOS do DataFrame '{nome_principal}' ---")
    df_principal_exclusivos = df_keys_principal.join(
        df_keys_secundario,
        on=coluna_chave,
        how="left_anti"
    )

    total_principal_exclusivos = df_principal_exclusivos.count()
    print(f"Resultado: {total_principal_exclusivos} IDs de Contrato existem APENAS no DataFrame principal.")
    if total_principal_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_principal}':")
        display(df_principal_exclusivos.limit(10))

    # --- 2.2: IDs exclusivos do DataFrame Secundário ---
    print(f"\n--- 3. Análise de IDs EXCLUSIVOS do DataFrame '{nome_secundario}' ---")
    df_secundario_exclusivos = df_keys_secundario.join(
        df_keys_principal,
        on=coluna_chave,
        how="left_anti"
    )

    total_secundario_exclusivos = df_secundario_exclusivos.count()
    print(f"Resultado: {total_secundario_exclusivos} IDs de Contrato existem APENAS no DataFrame secundário.")
    if total_secundario_exclusivos > 0:
        print(f"Exemplos de IDs exclusivos de '{nome_secundario}':")
        display(df_secundario_exclusivos.limit(10))

    # --- SUMÁRIO DA RECONCILIAÇÃO ---
    print("\n--- ✅ SUMÁRIO FINAL DA RECONCILIAÇÃO ---")
    
    total_principal_calculado = total_ids_comuns + total_principal_exclusivos
    total_secundario_calculado = total_ids_comuns + total_secundario_exclusivos
    
    print(f"Contagem de chaves distintas em '{nome_principal}': {total_principal_calculado}")
    print(f"Contagem de chaves distintas em '{nome_secundario}': {total_secundario_calculado}")
    print(f"Contagem de chaves em comum: {total_ids_comuns}")
    print(f"Contagem de chaves divergentes (total): {total_principal_exclusivos + total_secundario_exclusivos}")

finally:
    # --- ETAPA DE LIMPEZA ---
    # Libera os DataFrames da memória cache
    df_keys_principal.unpersist()
    df_keys_secundario.unpersist()
    print("\nCache limpo.")
    
    
    
"""
    CONSOLIDAÇÃO DIÁRIA
    Neste caso busca sempre a ultima data de partição da tabela de arrastro 'empg_contr_consl' 
    para preencher os dados cadastrais que vieram como nulos
    
    campos_para_enriquecer = ['TP_PESSOA', 'CPF_CNPJ_CORPO', 'CPF_CNPJ_FILIAL', 'CPF_CNPJ_CTRL']

    Também aplica a regra de arrasto:
        condicao_filtro_novos = F.when(
            F.col("ANO_MES_COMPETENCIA") != anomes_atual,
            F.col("VLR_SALDO_CONTABIL") > 0  # Mês mudou: saldo > 0
        ).otherwise(
            F.col("VLR_SALDO_CONTABIL") >= 0 # Mês é o mesmo: saldo >= 0
        )
"""
from pyspark.sql.types import *

if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'DAV_HISTORICO' AND valor_flag = 0").count() > 0):
    
    # --- ETAPA 1: Carregamento do Histórico ---
    if not spark.catalog.tableExists(TAB_FINAL):
        raise ValueError(f"Pipeline interrompido. A tabela de pré-requisito não foi encontrada: '{TAB_FINAL}'")
    if spark.table(TAB_FINAL).isEmpty():
        raise ValueError(f"Pipeline interrompido. A tabela de pré-requisito está vazia: '{TAB_FINAL}'")
    
    print(f"Buscando a última partição da tabela '{TAB_FINAL}' pela coluna 'DT_REF'...")
    try:
        ultima_particao = spark.read.table(TAB_FINAL).select(max('DT_REF')).first()[0]
    except Exception as e:
        raise Exception(f"Não foi possível ler a tabela '{TAB_FINAL}'. Erro: {e}")
    
    if ultima_particao is not None:
        print(f"Última partição encontrada: {ultima_particao}")
        dav_historica = spark.read.table(TAB_FINAL).filter(col('DT_REF') == ultima_particao)
        
        # --- OTIMIZAÇÃO DE PERFORMANCE ADICIONADA ---
        # Coloca o DataFrame histórico em cache, pois ele será usado duas vezes
        dav_historica.cache()
        print("DataFrame histórico carregado e colocado em cache.")
        
    else:
        raise ValueError(f"Nenhuma partição foi encontrada na tabela '{TAB_FINAL}'.")
    
    # --- ETAPA 2: Enriquecimento/Atualização dos Contratos Existentes ---
    print("\n--- ETAPA 2: Iniciando o enriquecimento dos campos para contratos existentes ---")
    campos_para_enriquecer = ['TP_PESSOA', 'CPF_CNPJ_CORPO', 'CPF_CNPJ_FILIAL', 'CPF_CNPJ_CTRL']
    df_historico_deduplicado = (
        dav_historica
        .groupBy("ID_CONTRATO")
        .agg(
            F.first("TP_PESSOA", ignorenulls=True).alias("TP_PESSOA"),
            F.first("CPF_CNPJ_CORPO", ignorenulls=True).alias("CPF_CNPJ_CORPO"),
            F.first("CPF_CNPJ_FILIAL", ignorenulls=True).alias("CPF_CNPJ_FILIAL"),
            F.first("CPF_CNPJ_CTRL", ignorenulls=True).alias("CPF_CNPJ_CTRL")
        )
    )
    df_anterior_renomeado = df_historico_deduplicado.select(
        "ID_CONTRATO", *[F.col(c).alias(c + "_anterior") for c in campos_para_enriquecer]
    )
    df_join = df_consolidado_final.join(df_anterior_renomeado, on="ID_CONTRATO", how="left")
    df_enriquecido = df_join
    for campo in campos_para_enriquecer:
        df_enriquecido = df_enriquecido.withColumn(campo, F.coalesce(F.col(campo), F.col(campo + "_anterior")))
    colunas_para_remover = [c + "_anterior" for c in campos_para_enriquecer]
    df_apos_enriquecimento = df_enriquecido.drop(*colunas_para_remover)
    print("Enriquecimento dos campos concluído.")

    # --- ETAPA 3: Inclusão Condicional de Novos Contratos do Histórico ---
    print("\n--- ETAPA 3: Iniciando a inclusão condicional de novos contratos do histórico ---")
    
    # 1. Identificar os contratos que existem no histórico mas não na base principal
    df_novos_historicos = dav_historica.join(df_consolidado_final, on="ID_CONTRATO", how="left_anti")
    
    # 2. Obter o mês de competência da base principal para a comparação
    anomes_atual_row = df_consolidado_final.select(F.max("ANO_MES_COMPETENCIA")).first()
    anomes_atual = anomes_atual_row[0] if anomes_atual_row else None
    print(f"Ano/Mês de competência da base principal identificado: {anomes_atual}")

    # 3. Construir a condição de filtro com base na sua regra de negócio
    condicao_filtro_novos = F.when(
        F.col("ANO_MES_COMPETENCIA") != anomes_atual,
        F.col("VLR_SALDO_CONTABIL") > 0
    ).otherwise(
        F.col("VLR_SALDO_CONTABIL") >= 0
    )
    
    # 4. Aplicar o filtro nos novos contratos históricos
    df_novos_para_incluir = df_novos_historicos.filter(condicao_filtro_novos)
    
    print(f"Total de contratos novos no histórico: {df_novos_historicos.count()}")
    print(f"Total de contratos novos a serem incluídos após filtro de saldo: {df_novos_para_incluir.count()}")

    # --- ETAPA 4: Unir os resultados (COM A ADAPTAÇÃO FINAL) ---
    print("\n--- ETAPA 4: Unindo DataFrames e aplicando o DT_REF do dia aos novos registros ---")
    colunas_principais = df_apos_enriquecimento.columns
    
    df_novos_alinhados = (
        df_novos_para_incluir
        # --- CORREÇÃO ESSENCIAL APLICADA AQUI ---
        # Sobrescreve o DT_REF antigo com a data do evento atual (assumindo que 'dt_evt' é a variável correta)
        .withColumn("DT_REF", lit(dt_evt).cast("integer")) 
        .select(colunas_principais)
    )
    
    df_final_com_novos = df_apos_enriquecimento.unionByName(df_novos_alinhados)
    
    #df_consolidado_final = df_final_com_novos

    df_consolidado_final = aplicar_row_number_ultima_atualizacao(
        df=df_final_com_novos,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["DT_REF", "VLR_SALDO_CONTABIL"],
        order_desc=True
    )
    
    # --- LIMPEZA DO CACHE ---
    dav_historica.unpersist()
    print("Cache do DataFrame histórico foi limpo.")
    
    print("\n--- RESULTADO FINAL - Tabela Diária com Campos Enriquecidos e Novos Contratos ---")
    print(f"Contagem final de registros: {df_consolidado_final.count()}")
    display(df_consolidado_final)
    
    
    
"""
    Consolidação Mensal ( Quando a carga historica subir pela primeira vez )
    Substituição Condicional de Nulos e Campos Definidos por alguns valores além da Inclusão de Novos Itens ---

    Se mes do movimento anterior for igual ao mes do movimento atual
    - Trazer todos os registros com SALDO_CONTABIL >= 0
    Se mes do movimento anterior for diferente do mes do movimento atual
    - Trazer somente o que tinha saldo ou seja SALDO_CONTABIL > 0 do ultimo dia do mes
"""

if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'DAV_HISTORICO' AND valor_flag = 1").count() > 0):
    print("\n--- Iniciando consolidação com pré-filtragem da base histórica ---")
    
    # --- ETAPA DE PRÉ-FILTRAGEM DO DATAFRAME HISTÓRICO ---
    ano_mes_atual_row = df_consolidado_final.select(f.max("ANO_MES_COMPETENCIA")).first()
    ano_mes_atual = ano_mes_atual_row[0] if ano_mes_atual_row else None
    
    print(f"Mês de competência atual identificado para a regra: {ano_mes_atual}")

    condicao_filtro_historico = f.when(
        f.col("ANO_MES_COMPETENCIA") == ano_mes_atual,
        f.col("VLR_SALDO_CONTABIL") >= 0
    ).otherwise(
        f.col("VLR_SALDO_CONTABIL") > 0
    )
    
    # ==================================================================================
    # === BLOCO DE AUDITORIA: Capturando registros REMOVIDOS DO HISTÓRICO ===
    # ==================================================================================
    print("\n--- AUDITORIA: Capturando registros que serão removidos da base histórica ANTES do join ---")

    # Usamos a condição de filtro INVERTIDA (~) para pegar os registros que serão descartados
    df_historico_removidos = dav_saldos_base_historica_r_n.filter(~condicao_filtro_historico)

    total_removidos = df_historico_removidos.count()
    print(f"Total de registros históricos removidos pelo filtro de saldo: {total_removidos}")

    if total_removidos > 0:
        print("Amostra dos registros históricos removidos e o motivo (compare o VLR_SALDO_CONTABIL com a regra do ANO_MES):")
        # Seleciona as colunas relevantes para a evidência
        df_relatorio_removidos = df_historico_removidos.select(
            "ID_CONTRATO",
            "VLR_SALDO_CONTABIL",
            "ANO_MES_COMPETENCIA"
        )
        display(df_relatorio_removidos.limit(100)) # Limitando a 100 para segurança
    
    # ==================================================================================
    
    # O fluxo principal continua, aplicando o filtro original para manter os dados válidos
    df_historico_filtrado = dav_saldos_base_historica_r_n.filter(condicao_filtro_historico)
    
    print(f"\nRegistros na base histórica antes do filtro de saldo: {dav_saldos_base_historica_r_n.count()}")
    print(f"Registros na base histórica APÓS o filtro de saldo: {df_historico_filtrado.count()}")
    
    # ETAPA 1: FULL OUTER JOIN para unir base atual e a histórica JÁ FILTRADA
    df_temp_unido = df_consolidado_final.alias("current_df").join(
        df_historico_filtrado.alias("historic_df"),
        on="ID_CONTRATO",
        how="full_outer"
    )

    # ETAPA 2: Lógica de MERGE com o Loop FOR (Sem Alterações)
    all_columns = list(set(df_consolidado_final.columns + dav_saldos_base_historica_r_n.columns))
    all_columns.remove("ID_CONTRATO")
    select_expressions = []
    select_expressions.append(f.coalesce(f.col("current_df.ID_CONTRATO"), f.col("historic_df.ID_CONTRATO")).alias("ID_CONTRATO"))
    
    campos_com_logica_especial = {
        "CPF_CNPJ_CORPO": "000000000",
        "CPF_CNPJ_FILIAL": "0000",
        "CPF_CNPJ_CTRL": "00"
    }
    for col_name in all_columns:
        col_from_current = f.col(f"current_df.{col_name}") if col_name in df_consolidado_final.columns else f.lit(None)
        col_from_historic = f.col(f"historic_df.{col_name}") if col_name in df_historico_filtrado.columns else f.lit(None)
        if col_name in campos_com_logica_especial:
            valor_zerado = campos_com_logica_especial[col_name]
            expressao_final = f.when((col_from_current.isNull()) | (col_from_current == valor_zerado), col_from_historic).otherwise(col_from_current).alias(col_name)
        else:
            expressao_final = f.coalesce(col_from_current, col_from_historic).alias(col_name)
        select_expressions.append(expressao_final)
        
    df_consolidado_final_preenchido = df_temp_unido.select(select_expressions)

    df_consolidado_final_preenchido_2 = aplicar_row_number_ultima_atualizacao(
        df=df_consolidado_final_preenchido,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["DT_REF", "VLR_SALDO_CONTABIL"],
        order_desc=True
    )
    
    df_consolidado_final = df_consolidado_final_preenchido_2

    # ETAPA FINAL: Atualização da Flag e Exibição
    DeltaTable.forName(spark, f"{CATALOGO_SCHEMA_ESCRITA}.tab_flags").update(condition="nome_flag = 'DAV_HISTORICO'", set={"valor_flag": "0"})

    print("\n--- DataFrame Consolidado Final (com histórico pré-filtrado) ---")
    print(f"Total de registros no DataFrame final: {df_consolidado_final_preenchido_2.count()}")
    display(df_consolidado_final_preenchido_2.limit(20))




"""
    Tratamentos de campos/padronizacao solicitados posteriormente
"""
# Tratamento de nulos para VLR_TARIFA
df_consolidado_final = df_consolidado_final.withColumn(
    "VLR_TARIFA",
    F.coalesce(F.col("VLR_TARIFA"), F.lit(0.00)).cast(DecimalType(25, 2))
)
    
# Padroniza tamanhos para CPF_CNPJ_CORPO, CPF_CNPJ_FILIAL e CPF_CNPJ_CTRL
# Definição das colunas e seus tamanhos para padronização
colunas_para_padronizar = {
    "CPF_CNPJ_CORPO": 9,
    "CPF_CNPJ_FILIAL": 4,
    "CPF_CNPJ_CTRL": 2
}
# Loop para aplicar a transformação em cada coluna
for nome_coluna, tamanho_max in colunas_para_padronizar.items():
    df_consolidado_final = df_consolidado_final.withColumn(
        nome_coluna,
        F.lpad(
            F.coalesce(F.col(nome_coluna), F.lit("0")).cast("string"),
            tamanho_max,
            "0"
        )
    )

print("\n--- DataFrame Consolidado Final tratado ---")
display(df_consolidado_final)




"""
    Alimenta a consolidada final com dados da 
    tabela_complemento = "pr_transc.aaab_cta_tgt.tcta_ttlar_bdsco"
    Para:
    - CPF_CNPJ_CTRL
    - CPF_CNPJ_CORPO
    - CPF_CNPJ_FILIAL
"""
# Define o nome da tabela
tabela_complemento = "pr_transc.aaab_cta_tgt.tcta_ttlar_bdsco"

# Carrega a tabela em um DataFrame
df_complemento = spark.table(tabela_complemento)


# ==============================================================================
# ETAPA 1: Preparar o DataFrame Principal
# ==============================================================================
print("--- ETAPA 1: Preparando o DataFrame Principal ('df_consolidado_final') ---")
# Cria as colunas cag_bcria e ccta_bcria a partir do ID_CONTRATO
df_principal_preparado = df_consolidado_final.withColumn(
    "cag_bcria",
    substring(col("ID_CONTRATO"), 1, 5).cast("integer")
).withColumn(
    "ccta_bcria",
    substring(col("ID_CONTRATO"), -8, 8).cast("integer")
)
print("Colunas 'cag_bcria' e 'ccta_bcria' criadas no DataFrame principal.")


# ==============================================================================
# ETAPA 2: Preparar o DataFrame Complementar
# ==============================================================================
print("\n--- ETAPA 2: Preparando o DataFrame Complementar ('df_complemento') ---")

# Primeiro filtramos para o universo de dados correto, DEPOIS selecionamos e transformamos.
df_complemento_filtrado = df_complemento.filter((col("ctpo_ttlar") == 1) & (col("cgrp_ctbil") != 10))

df_complemento_preparado = df_complemento_filtrado.select(
    col("cag_bcria"),
    col("ccta_bcria"),
    
    # Lógica condicional para quebrar a coluna ccpf_cnpj_pssoa_coplt
    when(length(col("ccpf_cnpj_pssoa_coplt")) == 11, substring(col("ccpf_cnpj_pssoa_coplt"), 1, 9))
    .when(length(col("ccpf_cnpj_pssoa_coplt")) == 14, substring(col("ccpf_cnpj_pssoa_coplt"), 1, 8))
    .otherwise(None).alias("CPF_CNPJ_CORPO"),

    when(length(col("ccpf_cnpj_pssoa_coplt")) == 11, lit("0000"))
    .when(length(col("ccpf_cnpj_pssoa_coplt")) == 14, substring(col("ccpf_cnpj_pssoa_coplt"), 13, 2))
    .otherwise(None).alias("CPF_CNPJ_FILIAL"),

    when(length(col("ccpf_cnpj_pssoa_coplt")) == 11, substring(col("ccpf_cnpj_pssoa_coplt"), 10, 2))
    .when(length(col("ccpf_cnpj_pssoa_coplt")) == 14, substring(col("ccpf_cnpj_pssoa_coplt"), 9, 4))
    .otherwise(None).alias("CPF_CNPJ_CTRL")
)
print("Colunas de CPF/CNPJ derivadas no DataFrame complementar.")

# --- Prevenção de Duplicatas (Garantia de Integridade) ---
df_complemento_deduplicado = (
    df_complemento_preparado
    .groupBy("cag_bcria", "ccta_bcria")
    .agg(
        first("CPF_CNPJ_CORPO", ignorenulls=True).alias("CPF_CNPJ_CORPO"),
        first("CPF_CNPJ_FILIAL", ignorenulls=True).alias("CPF_CNPJ_FILIAL"),
        first("CPF_CNPJ_CTRL", ignorenulls=True).alias("CPF_CNPJ_CTRL")
    )
)

# ==============================================================================
# ETAPA 3: Lógica de Enriquecimento (Merge)
# ==============================================================================
print("\n--- ETAPA 3: Iniciando o enriquecimento dos dados ---")

# 3.1: Separar os registros que precisam de atualização
filtro_nulos_ou_zeros = (
    (col("CPF_CNPJ_CTRL").isNull() | col("CPF_CNPJ_CTRL").rlike("^0+$")) |
    (col("CPF_CNPJ_CORPO").isNull() | col("CPF_CNPJ_CORPO").rlike("^0+$")) |
    (col("CPF_CNPJ_FILIAL").isNull() | col("CPF_CNPJ_FILIAL").rlike("^0+$"))
)
df_para_enriquecer = df_principal_preparado.filter(filtro_nulos_ou_zeros)
df_sem_nulos = df_principal_preparado.filter(~filtro_nulos_ou_zeros)

print(f"{df_para_enriquecer.count()} registros foram separados para enriquecimento.")

# 3.2: Executar o JOIN
df_complemento_renomeado = df_complemento_deduplicado.select(
    col("cag_bcria"), col("ccta_bcria"),
    col("CPF_CNPJ_CORPO").alias("CPF_CNPJ_CORPO_fonte"),
    col("CPF_CNPJ_FILIAL").alias("CPF_CNPJ_FILIAL_fonte"),
    col("CPF_CNPJ_CTRL").alias("CPF_CNPJ_CTRL_fonte")
)
df_join = df_para_enriquecer.join(df_complemento_renomeado, on=["cag_bcria", "ccta_bcria"], how="left")

# 3.3: Preencher os valores usando WHEN para tratar tanto nulos quanto zeros
df_enriquecido = df_join.withColumn(
    "CPF_CNPJ_CORPO",
    when(
        (col("CPF_CNPJ_CORPO").isNull()) | (col("CPF_CNPJ_CORPO").rlike("^0+$")),
        col("CPF_CNPJ_CORPO_fonte")
    ).otherwise(col("CPF_CNPJ_CORPO"))
).withColumn(
    "CPF_CNPJ_FILIAL",
    when(
        (col("CPF_CNPJ_FILIAL").isNull()) | (col("CPF_CNPJ_FILIAL").rlike("^0+$")),
        col("CPF_CNPJ_FILIAL_fonte")
    ).otherwise(col("CPF_CNPJ_FILIAL"))
).withColumn(
    "CPF_CNPJ_CTRL",
    when(
        (col("CPF_CNPJ_CTRL").isNull()) | (col("CPF_CNPJ_CTRL").rlike("^0+$")),
        col("CPF_CNPJ_CTRL_fonte")
    ).otherwise(col("CPF_CNPJ_CTRL"))
)

# ==============================================================================
# === BLOCO DE AUDITORIA FINAL: Identificando registros que NÃO foram substituídos ===
# ==============================================================================
print("\n--- AUDITORIA: Identificando registros que NÃO foram substituídos ---")
df_falhas_de_enriquecimento = df_enriquecido.filter(filtro_nulos_ou_zeros)
df_relatorio_falhas = df_falhas_de_enriquecimento.withColumn(
    "Motivo_da_Falha",
    when(
        col("CPF_CNPJ_CORPO_fonte").isNotNull(),
        "Chave encontrada, mas o dado na fonte também é inválido (nulo/zerado)"
    ).otherwise(
        "Chave (conta/agência) não encontrada na tabela de complemento (Órfão)"
    )
)
total_falhas = df_relatorio_falhas.count()
print(f"Total de registros que não puderam ser corrigidos: {total_falhas}")
if total_falhas > 0:
    print("\n[SUMÁRIO DAS FALHAS POR MOTIVO]")
    display(df_relatorio_falhas.groupBy("Motivo_da_Falha").count())
    print("\n[AMOSTRA DE REGISTROS NÃO SUBSTITUÍDOS]")
    display(df_relatorio_falhas.select(
        "ID_CONTRATO", "cag_bcria", "ccta_bcria", "CPF_CNPJ_CORPO",
        "CPF_CNPJ_FILIAL", "CPF_CNPJ_CTRL", "Motivo_da_Falha"
    ))
# ==============================================================================

# 3.4: Unir e Finalizar
colunas_originais = df_sem_nulos.columns
df_enriquecido_limpo = df_enriquecido.select(colunas_originais)
df_resultado_final = df_sem_nulos.unionByName(df_enriquecido_limpo)
df_resultado_final = df_resultado_final.drop("cag_bcria", "ccta_bcria")
df_consolidado_final = df_resultado_final

print("\n--- ✅ PROCESSO CONCLUÍDO ---")
#print(f"Total de registros no DataFrame final: {df_resultado_final.count()}")
#display(df_resultado_final)



# Escrita da tabela consolidada final no Delta Lake
try:
    # 1. Obtenha o total de registros ANTES da escrita
    total_registros_escritos = df_consolidado_final.count()

    # Define a ordem desejada das colunas
    colunas_na_ordem_final = [
        "ID_CONTRATO",
        "CD_AGENCIA",
        "CD_CONTA",
        "CD_GRP_CONTABIL",
        "CD_SGRP_CONTABIL",
        "CD_IND_PRODUTO",
        "DT_REF",
        "ANO_MES_COMPETENCIA",
        "VLR_SALDO_VINCULADO_CONTA",
        "VLR_SALDO_CONTABIL",
        "VLR_SALDO_DISPON_CONTA",
        "VLR_SALDO_ATUAL_ATIVO",
        "VLR_SALDO_ATUAL_PASSIVO",
        "VLR_SALDO_ATUAL",
        "VLR_SALDO_TOTAL_CONTA",
        "VLR_DESP_APROPRIAR_DIA",
        "VLR_DESP_APROPRIAR",
        "VLR_VARIACAO_SALDO",
        "VLR_TARIFA",
        "TP_PESSOA",
        "CPF_CNPJ_CORPO",
        "CPF_CNPJ_FILIAL",
        "CPF_CNPJ_CTRL" 
    ]

    # Reordena o DataFrame selecionando as colunas na ordem definida
    df_consolidado_final = df_consolidado_final.select(colunas_na_ordem_final)

    """
        Escrita das tabelas
    """
    if not spark.catalog.tableExists(TAB_FINAL):
        df_consolidado_final.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .partitionBy("DT_REF") \
            .saveAsTable(TAB_FINAL)
    else:
        df_consolidado_final.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(TAB_FINAL)

    # Log de sucesso
    gerar_log_execucao_e_gerenciar_tabela(
        nome_notebook=NOME_NOTEBOOK,
        nome_projeto=NOME_PROJETO,
        status="OK",
        log_execucao={
            "etapa": "ESCRITA_TABELA_DAV_CONTR_CONSL",
            "mensagem": f"Tabela dav_saldos salva com sucesso. Total de registros escritos: {total_registros_escritos}.",
            "registros_escritos": total_registros_escritos
        },
        log_table_full_path=LOGS_EXECUCOES
    )    
except Exception as e:
    # Log de erro
    gerar_log_execucao_e_gerenciar_tabela(
        nome_notebook=NOME_NOTEBOOK,
        nome_projeto=NOME_PROJETO,
        status="ERRO",
        log_execucao={
            "etapa": "ESCRITA_TABELA_DAV_CONTR_CONSL",
            "mensagem": "Falha ao escrever tabela consolidado final.",
            "erro": str(e)
        },
        log_table_full_path=LOGS_EXECUCOES
    )
    raise Exception(f"ERRO: {str(e)}")