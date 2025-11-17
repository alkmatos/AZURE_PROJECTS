from decimal import Decimal
from pyspark.sql import functions as F

%run /Workspace/Users/andre.d.matos@bradesco.com.br/FUNCOES/FUNC_PRE_VALIDACAO_LOG


# Definicao de variaveis

AMBIENTE = define_ambiente() # retorna o prefixo do ambiente (ex.: prd, dev)
print("Ambiente de exec:", AMBIENTE)

# Variáveis de caminho das tabelas e de projeto (dinâmico pelo ambiente)
STR_CATALOGO = f"{AMBIENTE}_adqemp"
STR_CATALOGO_ESCRITA = f"{AMBIENTE}_explo"

STR_SCHEMA_CHES = "ches_ing"
STR_SCHEMA_CHEI="chei_ing"
STR_SCHEMA_CHES_ESCRITA = "d4215s753_aage"

CATALOGO_SCHEMA_CHEI = f"{STR_CATALOGO}.{STR_SCHEMA_CHEI}"
CATALOGO_SCHEMA_CHES = f"{STR_CATALOGO}.{STR_SCHEMA_CHES}"
CATALOGO_SCHEMA_CHES_ESCRITA = f"{STR_CATALOGO_ESCRITA}.{STR_SCHEMA_CHES_ESCRITA}"
print(f"CATALOGO_SCHEMA_CHES: {CATALOGO_SCHEMA_CHES}")
print(f"CATALOGO_SCHEMA_CHES_EXCRITA: {CATALOGO_SCHEMA_CHES_ESCRITA}")

# Max de variaveis
MAX_2=2
MAX_3=3
MAX_4=4
MAX_5=5
MAX_9=9
MAX_13=13

# Lista de tabelas envolvidas no processo para uma validacao iniciar chess
LISTA_TABELAS_CHES=["evnto_contr_anal", "evnto_pgto_baixa_pcela_anal", "evnto_utilz_limite_consl", "evnto_cober_utilz_lim_consl","evnto_baixa_compt_encar_anal","evnto_contr_cons"]
LISTA_TABELAS_CHEI=["sintbdco_sdcsor_tst","sintbdco_redsor_tst", "sconbdco_sdctsort","sconbdco_redpsort"]

NOME_NOTEBOOK = "CHES_FUNCOES_ENCAPSULADAS"
NOME_PROJETO = "CHES"

# Tabela final
TAB_FINAL = f"{CATALOGO_SCHEMA_CHES_ESCRITA}.ches_contr"
TAB_FINAL_ARRASTRO = f"{CATALOGO_SCHEMA_CHES_ESCRITA}.ches_contr_consl"
TAB_FLAGS=f"{CATALOGO_SCHEMA_CHES_ESCRITA}.tab_flags" # Tabela que faz o controle da primeira carga historica
TAB_HISTORICA = f"{CATALOGO_SCHEMA_CHES_ESCRITA}.ches_contratos_30052025"
TAB_HISTORICA_DONE = f"{CATALOGO_SCHEMA_CHES_ESCRITA}.ches_contratos_30052025_done"
print(f"CHES TABELA FINAL: {TAB_FINAL}")
print(f"TABELA HISTORICA: {TAB_HISTORICA}")

LOGS_EXECUCOES = f"{CATALOGO_SCHEMA_CHES_ESCRITA}.logs_exec"

# Preenche colunas de valores onde estão null para 0.00
colunas_para_preencher = list(set([
    "VLR_AMRT_PROV_MULTA_CA","SALDO_UTLZ_DSCOB","VLR_UTLZ_LMTE_DIA_ENTR","VLR_PROV_DESP_CA",
    "VLR_PROV_JUR_MO_CA_VNCD","VLR_UTLZ_EXCESSO_LMTE_DIA_ENTR","VLR_UTLZ_LMTE","VLR_COBER_LMTE_DIA_BX","VLR_CONTRATO",
    "VLR_TOT_ENCARGO_JUR_ACUM","VLR_SALDO_CONTABIL_NORMAL","SALDO_DVDOR_LMTE_UTLZ","VLR_CRR_MONE_MO_COBRANCA","VLR_SALDO_CONTABIL_MORA",
    "VLR_JUR_FUT","SALDO_UTLZ_LMTE","VLR_AMR_PROV_CRR_MONE_CA_VNCD","VLR_COBER_DIA_BX","VLR_AMRT_PROV_JUR_MO_CA",
    "VLR_TOT_RESGTR_VNCD","PERC_TX_JUR_REF_MES_VCR_ORGNL","VLR_SALDO_CONTABIL","VLR_PROV_MULTA_CA_VNCD","VLR_AMRT_PROV_CMS_PER_CA_VNCD",
    "VLR_SALDO_CONTABIL_CA","VLR_RCT_EFETV_DIA_MORA","VLR_RCT_EFETV_DIA_NORMAL","VLR_DEVIDO_CRR_MONE_UTLZ","VLR_JUR_INT_VNCD",
    "VLR_CUSTO_ENCARGO","VLR_DSP_JUR_MO_PERIODO","VLR_PROV_CRR_MONE_CA_VNCD","VLR_DSP_JUR_SOBR_UTLZ_DIA","PERC_TX_SPREAD_MES",
    "VLR_JUR_MO_COBRANCA","VLR_PROV_CMS_PER_CA_VNCD","PERC_TX_JUR_REF_DIA_VCR","VLR_CRR_MONE_MO_LGL","VLR_CMS_PER_MO_COBRANCA",
    "VLR_P_DESP_APROP_CA_VNCD","VLR_RCT_EFETV_DIA_CA","PERC_TX_INT_RET_COPE","VLR_DSP_JUR_NORM_VCR_DIA","VLR_PRINC",
    "VLR_JUR_EXCESSO_DEVIDO","VLR_RCT_EFETV_DIA","VLR_MULTA_COBRANCA","VLR_CMS_PER_LGL","VLR_MULTA_LGL","VLR_JUR_MO_LGL"
]))


# Definição de variaveis de data a serem utilizadas no processo

max_partition = spark.sql(f"select max(digtao_ptcao) from {CATALOGO_SCHEMA_CHEI}.sintbdco_sdcsor_tst").first()[0]
max_partition = datetime.strptime(max_partition, "%Y-%m-%d").date()

df_filtro = (
    spark.table(f"{STR_CATALOGO}.{STR_SCHEMA_CHEI}.sintbdco_sdcsor_tst")
    .filter(
        (col("digtao_ptcao") == max_partition) 
    ).select(
        col("dctbil"),
        col("digtao_ptcao"),
        to_date(
            col("dctbil").cast("string"), "yyyyMMdd"
        ).alias("dt_filtro")
    )
    .distinct()
)
# Mascara da variavel de data para ser transformada em int para alimentar DT_REF
formato_entrada = "%d.%m.%Y"
data_ing=df_filtro.select("digtao_ptcao").first()[0]
print("data_ing: ",data_ing)
dt_mov_str=df_filtro.select("dctbil").first()[0]
print("dt_mov_str: ",dt_mov_str)
data_objeto = datetime.strptime(dt_mov_str, formato_entrada)
string_saida = data_objeto.strftime("%Y%m%d")
dt_mov_int = int(string_saida)
print(f"dt_mov_int: {dt_mov_int}")


# 1. Executar a validação das tabelas CHES
resultado_validacao = validar_tabelas_para_consolidacao(
    STR_CATALOGO=f"{STR_CATALOGO}",
    STR_SCHEMA=f"{STR_SCHEMA_CHES}",
    table_names_list=LISTA_TABELAS_CHES,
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
    
    
# 1. Executar a validação das tabelas CHEI
resultado_validacao = validar_tabelas_para_consolidacao(
    STR_CATALOGO=f"{STR_CATALOGO}",
    STR_SCHEMA=f"{STR_SCHEMA_CHEI}",
    table_names_list=LISTA_TABELAS_CHEI,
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
  FORÇANDO UMA DATA DE PROCESSAMENTO PARA VALIDAÇÃO 
  RETIRAR QUANDO ESTIVER EM PRODUCAO
"""
#data_ing="2025-06-04"
#dt_mov_int=20250530
#dt_mov_str="30.05.2025"

data_ing="2025-06-05"
dt_mov_int=20250602
dt_mov_str="02.06.2025"

#data_ing="2025-06-06"
#dt_mov_int=20250603
#dt_mov_str="03.06.2025"

#data_ing="2025-06-07"
#dt_mov_int=20250604
#dt_mov_str="04.06.2025"



tabela = f"{CATALOGO_SCHEMA_CHEI}.sconbdco_sdctsort"

@registrar_execucao_com_log(
    etapa="sconbdco_sdctsort",
    sucesso="Carga de sconbdco_sdctsort realizada com sucesso.",
    erro="Falha ao carregar o sconbdco_sdctsort."
)

def carregar_sconbdco_sdctsort():
    """
        Filtra os dados com base na data de movimento ou na data de ingestão mais recente.
        Em seguida, seleciona e renomeia as colunas de forma concisa e aplica a agregação.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)
    
    df_filtrado_por_data = df_inicial.filter(
        (F.col("dmovto") == dt_mov_int)
    )

    if not df_filtrado_por_data.isEmpty():
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado = df_filtrado_por_data
    else:
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
        
    df_agregado_sconbdco_sdctsort = (
        df_filtrado
        .groupBy(
            F.lpad(F.col("ccontr").cast("string"), MAX_9, "0").alias("ID_CONTRATO"),
            F.col("dcompet").alias("COMPT"),
            F.col("digtao_ptcao")
        )
        .agg(
            F.first(lit(dt_mov_str)).alias("DT_REFER"),
            F.first(lit(dt_mov_int)).alias("DT_REF"),
            
            sum(
                coalesce(F.col("vsdo_dvdor_vncer"), lit(Decimal("0.00"))) +
                coalesce(F.col("vsdo_dvdor_vencd"), lit(Decimal("0.00")))
            ).cast(DecimalType(17, 2)).alias("VLR_SALDO_CONTABIL"),
            
            #sum(
            #    coalesce(F.col("vencar_juro"), lit(Decimal("0.00"))) +
            #    coalesce(F.col("vencar_exces"), lit(Decimal("0.00"))) +
            #    coalesce(F.col("vencar_cm"), lit(Decimal("0.00")))
            #).cast(DecimalType(19, 2)).alias("VLR_RCT_EFETV_DIA"),
            
            sum(
                F.when((F.col("vsdo_dvdor_vencd") != 0), F.col("vsdo_dvdor_vencd"))
                .otherwise(F.lit(Decimal("0.00")))
            ).alias("VLR_SALDO_CONTABIL_MORA"),
            
            sum(F.col("vsdo_dvdor_vncer")).alias("VLR_SALDO_CONTABIL_NORMAL"),
            
            #sum(
            #    coalesce(col("vencar_juro"), lit(0)) +
            #    coalesce(col("vencar_cm"), lit(0)) +
            #    coalesce(col("vencar_exces"), lit(0))
            #).alias("VLR_RCT_EFETV_DIA_NORMAL"),
            
            sum("vsdo_utlzd").alias("SALDO_UTLZ_LMTE"),
            sum("vsdo_utlzd").alias("SALDO_UTLZ_DSCOB"),
            sum("vacum_desp_vncer").alias("VLR_DSP_JUR_NORM_VCR_DIA"),
            sum("vsdo_dvdor_vncer").alias("SALDO_DVDOR_LMTE_UTLZ"),
            sum("vencar_juro").alias("VLR_TOT_ENCARGO_JUR_ACUM"),
            sum("vacum_desp_vncer").alias("VLR_DSP_JUR_SOBR_UTLZ_DIA"),
            sum("vencar_custo").alias("VLR_CUSTO_ENCARGO"),
            sum("vsdo_dvdor_vncer").alias("VLR_PRINC"),
            sum("vprevt_sdo_utilz").alias("VLR_JUR_FUT")
        )
    )


    if df_agregado_sconbdco_sdctsort.isEmpty():
        raise ValueError("df_agregado_sconbdco_sdctsort sem registros. Execução interrompida.")

    print(f"TOTAL DE COLUNAS: {len(df_agregado_sconbdco_sdctsort.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_sconbdco_sdctsort.count()}")
    display(df_agregado_sconbdco_sdctsort)

    return df_agregado_sconbdco_sdctsort

df_agregado_sconbdco_sdctsort = carregar_sconbdco_sdctsort()


tabela = f"{CATALOGO_SCHEMA_CHEI}.sintbdco_sdcsor_tst"

@registrar_execucao_com_log(
    etapa="sintbdco_sdcsor_tst",
    sucesso="Carga de sintbdco_sdcsor_tst realizada com sucesso.",
    erro="Falha ao carregar o sintbdco_sdcsor_tst."
)
def carregar_sintbdco_sdcsor_tst():
    """
        Filtra os dados com base na data de movimento ou na data de ingestão mais recente.
        Em seguida, seleciona e renomeia as colunas de forma concisa e aplica a agregação.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)
    
    df_filtrado_por_data = df_inicial.filter(
        (F.col("dctbil") == dt_mov_str)
    )

    if not df_filtrado_por_data.isEmpty():
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado = df_filtrado_por_data
    else:
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    
    df_com_campos_calculados = (
        df_filtrado
        .withColumn(
            "ID_CONTRATO", 
            F.lpad(F.col("ccontr").cast("string"), MAX_9, "0")
        )
        .withColumn(
            "VLR_SALDO_CONTABIL_CA",
            F.when(
                F.col("csit_ctbil_contr") == 3,
                (
                    coalesce(F.col("vsdo_dvdor_vencd"), lit(Decimal("0.00"))) +
                    coalesce(F.col("vprovs_acum_permc"), lit(Decimal("0.00"))) -
                    coalesce(F.col("vprovs_acum_mora"), lit(Decimal("0.00"))) -
                    coalesce(F.col("vprovs_acum_multa"), lit(Decimal("0.00"))) -
                    coalesce(F.col("vprovs_corrc_princ"), lit(Decimal("0.00")))
                )
            ).otherwise(F.lit(Decimal("0.00")))
        )
        # Recebe data de movimento como inteiro
        .withColumn("DT_REF", lit(dt_mov_int))
    )

    # --- BLOCO DE AGRUPAMENTO (SUMARIZAÇÃO) ---
    df_agregado_sintbdco_sdcsor_tst = (
        df_com_campos_calculados
        .groupBy(
            F.col("ID_CONTRATO"),
            F.col("DT_REF"),
            F.col("dctbil").alias("DT_REFER"),
            F.col("dcompet").alias("COMPT"),
            F.col("digtao_ptcao")
        )
        .agg(
            F.sum("VLR_SALDO_CONTABIL_CA").alias("VLR_SALDO_CONTABIL_CA"),
            F.sum(F.col("vencar_exces")).alias("VLR_JUR_EXCESSO_DEVIDO"),
            F.sum(F.col("pspread_oper")).alias("PERC_TX_SPREAD_MES"),
            F.sum(F.col("ptir_calc")).alias("PERC_TX_INT_RET_COPE"),
            F.sum(F.col("vcorrc_princ_legal")).alias("VLR_Crr_Mone_Mo_Lgl".upper()),
            F.sum(F.col("vacum_permc_legal")).alias("VLR_Cms_Per_Lgl".upper()),
            F.sum(F.col("vacum_mora_legal")).alias("VLR_Jur_Mo_Lgl".upper()),
            F.sum(F.col("vacum_multa_legal")).alias("VLR_Multa_Lgl".upper()),
            F.sum(F.col("vacum_desp_vencd")).alias("VLR_Jur_Int_Vncd".upper()),
            F.sum(F.col("vsdo_dvdor_vencd")).alias("VLR_Tot_Resgtr_Vncd".upper()),
            F.sum(F.col("vcorrc_princ_cobr")).alias("VLR_Crr_Mone_Mo_Cobranca".upper()),
            F.sum(F.col("vacum_permc_cobr")).alias("VLR_Cms_Per_Mo_Cobranca".upper()),
            F.sum(F.col("vacum_mora_cobr")).alias("VLR_Jur_Mo_Cobranca".upper()),
            F.sum(F.col("vacum_multa_cobr")).alias("VLR_Multa_Cobranca".upper()),
            F.sum(F.col("vprovs_corrc_princ")).alias("VLR_Prov_Crr_Mone_CA_Vncd".upper()),
            F.sum(F.col("vprovs_acum_permc")).alias("VLR_Prov_Cms_Per_CA_Vncd".upper()),
            F.sum(F.col("vprovs_acum_mora")).alias("VLR_Prov_Jur_Mo_CA_Vncd".upper()),
            F.sum(F.col("vprovs_acum_multa")).alias("VLR_Prov_Multa_CA_Vncd".upper()),
            F.sum(F.col("vprovs_corrc_amotz")).alias("VLR_Amr_Prov_Crr_Mone_CA_Vncd".upper()),
            F.sum(F.col("vprovs_permc_amotz")).alias("VLR_Amrt_Prov_Cms_Per_CA_Vncd".upper()),
            F.sum(F.col("vprovs_mora_amotz")).alias("VLR_Amrt_Prov_Jur_Mo_CA".upper()),
            F.sum(F.col("vprovs_multa_amotz")).alias("VLR_Amrt_Prov_Multa_CA".upper()),
            F.sum(F.col("vacum_desp_vencd")).alias("VLR_Dsp_Jur_Mo_Periodo".upper()),
            F.sum("ptx_juro_negoc").alias("PERC_TX_JUR_MES_CONTRATO"),
            F.sum("ptir_desp_mes").alias("PERC_TX_JUR_REF_MES_VCR_ORGNL")
        )
    )

    if df_agregado_sintbdco_sdcsor_tst.isEmpty():
        raise ValueError("df_sintbdco_sdcsor_tst sem registros. Execução interrompida.")

    print(f"TOTAL DE COLUNAS: {len(df_agregado_sintbdco_sdcsor_tst.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_sintbdco_sdcsor_tst.count()}")
    display(df_agregado_sintbdco_sdcsor_tst)

    return df_agregado_sintbdco_sdcsor_tst

df_agregado_sintbdco_sdcsor_tst = carregar_sintbdco_sdcsor_tst()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_agregado_sconbdco_sdctsort
nome_principal = "df_agregado_sconbdco_sdctsort"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_sintbdco_sdcsor_tst
nome_secundario = "df_agregado_sintbdco_sdcsor_tst"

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
    PRIMEIRO JOIN E O PRINCIPAL ENTRE AS TABELAS/DATAFRAMES DO CHEI:
    - df_agregado_sconbdco_sdctsort
    - df_agregado_sintbdco_sdcsor_tst
"""
@registrar_execucao_com_log(
    etapa="PRIMEIRO JOIN",
    sucesso="Carga do primeiro join realizada com sucesso.",
    erro="Falha ao carregar o primeiro join."
)

def carregar_primeiro_join():
    df_resultado_join = df_agregado_sconbdco_sdctsort.alias("principal").join(
        df_agregado_sintbdco_sdcsor_tst.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_primeiro_join = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_SALDO_CONTABIL_CA"),
        col("secundario.VLR_JUR_EXCESSO_DEVIDO"),
        col("secundario.PERC_TX_SPREAD_MES"),
        col("secundario.PERC_TX_INT_RET_COPE"),
        col("secundario.VLR_CRR_MONE_MO_LGL"),
        col("secundario.VLR_CMS_PER_LGL"),
        col("secundario.VLR_JUR_MO_LGL"),
        col("secundario.VLR_MULTA_LGL"),
        col("secundario.VLR_JUR_INT_VNCD"),
        col("secundario.VLR_TOT_RESGTR_VNCD"),
        col("secundario.VLR_CRR_MONE_MO_COBRANCA"),
        col("secundario.VLR_CMS_PER_MO_COBRANCA"),
        col("secundario.VLR_JUR_MO_COBRANCA"),
        col("secundario.VLR_MULTA_COBRANCA"),
        col("secundario.VLR_PROV_CRR_MONE_CA_VNCD"),
        col("secundario.VLR_PROV_CMS_PER_CA_VNCD"),
        col("secundario.VLR_PROV_JUR_MO_CA_VNCD"),
        col("secundario.VLR_PROV_MULTA_CA_VNCD"),
        col("secundario.VLR_AMR_PROV_CRR_MONE_CA_VNCD"),
        col("secundario.VLR_AMRT_PROV_CMS_PER_CA_VNCD"),
        col("secundario.VLR_AMRT_PROV_JUR_MO_CA"),
        col("secundario.VLR_AMRT_PROV_MULTA_CA"),
        col("secundario.VLR_DSP_JUR_MO_PERIODO"),
        col("secundario.PERC_TX_JUR_MES_CONTRATO"),
        col("secundario.PERC_TX_JUR_REF_MES_VCR_ORGNL")
    )

    print(f"TOTAL DE COLUNAS: {len(df_primeiro_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_primeiro_join.count()}")
    display(df_primeiro_join)

    return df_primeiro_join

df_primeiro_join=carregar_primeiro_join()


tabela = f"{CATALOGO_SCHEMA_CHEI}.sintbdco_redsor_tst"

@registrar_execucao_com_log(
    etapa="sintbdco_redsor_tst",
    sucesso="Carga de sintbdco_redsor_tst realizada com sucesso.",
    erro="Falha ao carregar o sintbdco_redsor_tst."
)

def carregar_sintbdco_redsor_tst():
    """
        Filtra os dados com base na data de movimento ou na data de ingestão mais recente.
        Em seguida, seleciona, renomeia e agrega as colunas.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)
    
    # Tentativa de filtrar por dmovto (data de movimento)
    df_filtrado_por_data = df_inicial.filter(F.col("dctbil") == dt_mov_str)

    # Se o filtro por data de movimento não retornar dados, use a data de ingestão mais recente
    if df_filtrado_por_data.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de movimento.")
        df_filtrado = df_filtrado_por_data
        
    # --- BLOCO DE TRANSFORMAÇÃO E AGRUPAMENTO ---
    df_agregado_sintbdco_redsor_tst = (
        df_filtrado
        .withColumn(
            "ID_CONTRATO", 
            F.lpad(F.col("ccontr").cast("string"), MAX_9, "0")
        )
        # Recebe data de movimento como inteiro
        .withColumn(
            "DT_REF", lit(dt_mov_int)
        )
        .withColumn(
            "VLR_RCT_EFETV_DIA_MORA",
            F.when(
                F.col("vprovs_per_permc") == 0,
                (
                    coalesce(F.col("vmora_per_legal"), lit(Decimal("0.00"))) + 
                    coalesce(F.col("vcorrc_per_legal"), lit(Decimal("0.00"))) + 
                    coalesce(F.col("vpermc_per_legal"), lit(Decimal("0.00"))) + 
                    coalesce(F.col("vmulta_per_legal"), lit(Decimal("0.00")))
                )
            ).otherwise(F.lit(Decimal("0.00")))
        )
        .groupBy(
            F.col("ID_CONTRATO"),
            F.col("DT_REF"),
            F.col("digtao_ptcao")
        )
        .agg(
            F.sum("VLR_RCT_EFETV_DIA_MORA").alias("VLR_RCT_EFETV_DIA_MORA"),
            F.sum(F.col("pjuro_recta_vencd")).alias("PERC_TX_JUR_REF_DIA_VCR"),
            F.sum(F.col("vprovs_desp_crats")).alias("VLR_P_DESP_APROP_CA_VNCD")
        )
    )

    if df_agregado_sintbdco_redsor_tst.isEmpty():
        raise ValueError("df_sintbdco_redsor_tst sem registros após agregação. Execução interrompida.")
            

    print(f"TOTAL DE COLUNAS: {len(df_agregado_sintbdco_redsor_tst.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_sintbdco_redsor_tst.count()}")
    display(df_agregado_sintbdco_redsor_tst)

    return df_agregado_sintbdco_redsor_tst

df_agregado_sintbdco_redsor_tst=carregar_sintbdco_redsor_tst()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_primeiro_join
nome_principal = "df_primeiro_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_sintbdco_redsor_tst
nome_secundario = "df_agregado_sintbdco_redsor_tst"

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
    SEGUNDO JOIN E O PRINCIPAL ENTRE AS TABELAS/DATAFRAMES DO CHEI:
    - df_primeiro_join
    - df_agregado_sintbdco_redsor_tst
"""

@registrar_execucao_com_log(
    etapa="SEGUNDO JOIN",
    sucesso="Carga do segundo join realizada com sucesso.",
    erro="Falha ao carregar o segundo join."
)

def carregar_segundo_join():
    df_resultado_join = df_primeiro_join.alias("principal").join(
        df_agregado_sintbdco_redsor_tst.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_segundo_join = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_RCT_EFETV_DIA_MORA"),
        col("secundario.PERC_TX_JUR_REF_DIA_VCR"),
        col("secundario.VLR_P_DESP_APROP_CA_VNCD")
    )

    print(f"TOTAL DE COLUNAS: {len(df_segundo_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_segundo_join.count()}")
    display(df_segundo_join)

    return df_segundo_join

df_segundo_join=carregar_segundo_join()


"""
    TABELAS CHES
"""
tabela = f"{CATALOGO_SCHEMA_CHES}.evnto_contr_anal"

@registrar_execucao_com_log(
    etapa="evnto_contr_anal",
    sucesso="Carga de evnto_contr_anal realizada com sucesso.",
    erro="Falha ao carregar evnto_contr_anal."
)
def carregar_evnto_contr_anal():
    """
        Filtra os dados e agrega valores por chaves de negócio.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)

    df_filtrado_por_data = df_inicial.filter(F.col("dwika_dmovto") == dt_mov_int)

    if df_filtrado_por_data.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de movimento.")
        df_filtrado = df_filtrado_por_data

    # --- BLOCO DE TRANSFORMAÇÃO E AGRUPAMENTO ---
    df_agregado_evnto_contr_anal = (
        df_filtrado
        .groupBy(
            # Chaves de agrupamento (colunas que não serão agregadas)
            F.lpad(F.col("dwika_ccontr").cast("string"), MAX_9, "0").alias("ID_CONTRATO"),
            F.lpad(F.col("dwika_cprodt").cast("string"), MAX_3, "0").alias("COD_PRODUTO_EMPREST"),
            F.lpad(F.col("dwika_csprod").cast("string"), MAX_3, "0").alias("COD_SUB_PRODUTO_EMPREST"),
            F.col("dwika_dceleb_contr").cast("string").alias("DT_INIC_CONTRATO"),
            F.col("dwika_dincl_contr").cast("string").alias("DT_EMISSAO"),
            F.col("dwika_dvcto_contr").cast("string").alias("DT_VCTO_CONTRATO"),
            F.col("dwika_ctpo_aprop_juro").cast("string").alias("TPO_APROP_JUR"),
            F.lpad(F.col("dwika_cbco").cast("string"), MAX_3, "0").alias("COD_EMPRESA"),
            F.lpad(F.col("dwika_cag_bcria").cast("string"), MAX_5, "0").alias("COD_AGENCIA"),
            F.lpad(F.col("dwika_ccta_bcria_cli").cast("string"), MAX_13, "0").alias("COD_CTA_CORRENTE"),
            F.lpad(F.col("dwika_ccgc_cpf").cast("string"), MAX_9, "0").alias("COD_CPF_CNPJ_CLIENTE_TOMADOR"),
            F.lpad(F.col("dwika_cflial_cgc").cast("string"), MAX_4, "0").alias("FILIAL_CPF_CNPJ_CLIENTE_TOMADOR"),
            F.lpad(F.col("dwika_cctrl_cgc_cpf").cast("string"), MAX_2, "0").alias("CTRL_CPF_CNPJ_CLIENTE_TOMADOR"),
            F.col("dwika_cfaml").cast("string").alias("FAMILIA_PRODUTO"),
            F.when(
                F.col('dwika_dmovto') == dt_mov_int, 
                F.lit(dt_mov_int)                             
            ).otherwise(
                F.lit(dt_mov_int)                                   
            ).alias('DT_REF'),
            F.col("digtao_ptcao")
        )
        .agg(
            # Adicionamos a DT_REF constante aqui
            F.first(lit(dt_mov_int)).alias("DT_REF")
        )
    )

    if df_agregado_evnto_contr_anal.count() == 0:
        raise ValueError("df_evnto_contr_anal sem registros após sumarização. Execução interrompida.")
    
    print(f"TOTAL DE COLUNAS: {len(df_agregado_evnto_contr_anal.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_evnto_contr_anal.count()}")
    display(df_agregado_evnto_contr_anal.limit(10))

    return df_agregado_evnto_contr_anal

df_agregado_evnto_contr_anal = carregar_evnto_contr_anal()


"""
    TERCEIRO JOIN ENTRE AS TABELAS/DATAFRAMES CHEI E CHES:
    - df_segundo_join ( tabelas chei )
    - df_agregado_evnto_contr_anal ( tabela ches )
    
    OBS: Como as tabelas CHEI possuem bem mais contratos, teremos muitos campos nulos ao juntar com as tabelas CHES
"""
@registrar_execucao_com_log(
    etapa="TERCEIRO JOIN",
    sucesso="Carga do terceiro join realizada com sucesso.",
    erro="Falha ao carregar o terceiro join."
)

def carregar_terceiro_join():
    df_resultado_join = df_segundo_join.alias("principal").join(
        df_agregado_evnto_contr_anal.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_terceiro_join = df_resultado_join.select(
        col("principal.*"),
        col("secundario.COD_PRODUTO_EMPREST"),
        col("secundario.COD_SUB_PRODUTO_EMPREST"),
        col("secundario.DT_INIC_CONTRATO"),
        col("secundario.DT_EMISSAO"),
        col("secundario.DT_VCTO_CONTRATO"),
        col("secundario.TPO_APROP_JUR"),
        col("secundario.COD_EMPRESA"),
        col("secundario.COD_AGENCIA"),
        col("secundario.COD_CTA_CORRENTE"),
        col("secundario.COD_CPF_CNPJ_CLIENTE_TOMADOR"),
        col("secundario.FILIAL_CPF_CNPJ_CLIENTE_TOMADOR"),
        col("secundario.CTRL_CPF_CNPJ_CLIENTE_TOMADOR"),
        col("secundario.FAMILIA_PRODUTO")
    )

    print(f"TOTAL DE COLUNAS: {len(df_terceiro_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_terceiro_join.count()}")
    display(df_terceiro_join)

    return df_terceiro_join

df_terceiro_join=carregar_terceiro_join()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_segundo_join
nome_principal = "df_segundo_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_evnto_contr_anal
nome_secundario = "df_agregado_evnto_contr_anal"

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
    
    
# Tabela origem
tabela=f"{CATALOGO_SCHEMA_CHES}.evnto_pgto_baixa_pcela_anal"

@registrar_execucao_com_log(
    etapa="evnto_pgto_baixa_pcela_anal",
    sucesso="Carga de evnto_pgto_baixa_pcela_anal realizada com sucesso.",
    erro="Falha ao carregar evnto_pgto_baixa_pcela_anal."
)

def carregar_evnto_pgto_baixa_pcela_anal():
    """
        Filtra, transforma e agrega os dados para totalizar campos de valor.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)
    
    df_filtrado_por_data = df_inicial.filter(F.col("dwiko_dpgto_chesp") == dt_mov_str)

    if df_filtrado_por_data.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de movimento.")
        df_filtrado = df_filtrado_por_data
        
    # --- BLOCO DE TRANSFORMAÇÃO E AGRUPAMENTO ---
    df_agregado_evnto_pgto_baixa_pcela_anal = (
        df_filtrado
        .withColumn(
            "ID_CONTRATO", 
            F.lpad(F.col("dwiko_ccontr").cast("string"), MAX_9, "0")
        )
        .withColumn(
            "VLR_RCT_EFETV_DIA_CA",
            F.when(
                F.col("dwiko_csit_ctbil_contr") == 3,
                (
                    coalesce(F.col("dwiko_vresul_lim_trnst"), lit(Decimal("0.00"))) +
                    coalesce(F.col("dwiko_vresul_oper"), lit(Decimal("0.00"))) +
                    coalesce(F.col("dwiko_vdifca_cobr_legal"), lit(Decimal("0.00"))) +
                    coalesce(F.col("dwiko_vmora_provs_pg"), lit(Decimal("0.00"))) +
                    coalesce(F.col("dwiko_vcm_provs_pg"), lit(Decimal("0.00"))) +
                    coalesce(F.col("dwiko_vpermc_provs_pg"), lit(Decimal("0.00"))) +
                    coalesce(F.col("dwiko_vmulta_provs_pg"), lit(Decimal("0.00")))
                )
            ).otherwise(lit(Decimal("0.00")))
        )
        .withColumn(
            "VLR_PROV_DESP_CA", 
            coalesce(F.col("dwiko_vdesp_provs_pg"), lit(Decimal("0.00")))
        )
        .groupBy(
            "ID_CONTRATO",
            "digtao_ptcao"
        )
        .agg(
            F.first(lit(dt_mov_int)).alias("DT_REF"),
            
            sum("VLR_RCT_EFETV_DIA_CA").alias("VLR_RCT_EFETV_DIA_CA"),
            sum("VLR_PROV_DESP_CA").alias("VLR_PROV_DESP_CA")
        )
    )

    if df_agregado_evnto_pgto_baixa_pcela_anal.isEmpty():
        raise ValueError("df_evnto_pgto_baixa_pcela_anal sem registros. Execução interrompida.")
                
    print(f"TOTAL DE COLUNAS: {len(df_agregado_evnto_pgto_baixa_pcela_anal.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_evnto_pgto_baixa_pcela_anal.count()}")
    display(df_agregado_evnto_pgto_baixa_pcela_anal)

    return df_agregado_evnto_pgto_baixa_pcela_anal
    
df_agregado_evnto_pgto_baixa_pcela_anal=carregar_evnto_pgto_baixa_pcela_anal()


"""
    QUARTO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_terceiro_join ( tabelas chei )
    - df_agregado_evnto_pgto_baixa_pcela_anal ( tabela ches )
"""
@registrar_execucao_com_log(
    etapa="QUARTO JOIN",
    sucesso="Carga do quarto join realizada com sucesso.",
    erro="Falha ao carregar o quarto join."
)

def carregar_quarto_join():
    df_resultado_join = df_terceiro_join.alias("principal").join(
        df_agregado_evnto_pgto_baixa_pcela_anal.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_quarto_join = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_RCT_EFETV_DIA_CA"),
        col("secundario.VLR_PROV_DESP_CA")
    )

    print(f"TOTAL DE COLUNAS: {len(df_quarto_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_quarto_join.count()}")
    display(df_quarto_join)

    return df_quarto_join

df_quarto_join=carregar_quarto_join()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_terceiro_join
nome_principal = "df_terceiro_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_evnto_pgto_baixa_pcela_anal
nome_secundario = "df_agregado_evnto_pgto_baixa_pcela_anal"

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
    
    
# Tabela origem
tabela = f"{CATALOGO_SCHEMA_CHES}.evnto_utilz_limite_consl"

@registrar_execucao_com_log(
    etapa="evnto_utilz_limite_consl",
    sucesso="Carga de evnto_utilz_limite_consl realizada com sucesso.",
    erro="Falha ao carregar evnto_utilz_limite_consl."
)
def carregar_evnto_utilz_limite_consl():
    """
        Filtra, transforma e agrega os dados para totalizar campos de valor.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)

    df_filtrado_por_data = df_inicial.filter(F.col("dwipe_dmovto") == dt_mov_int)

    if df_filtrado_por_data.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de movimento.")
        df_filtrado = df_filtrado_por_data
        
    # --- BLOCO DE TRANSFORMAÇÃO E AGRUPAMENTO ---
    df_agregado_evnto_utilz_limite_consl = (
        df_filtrado
        .withColumn("ID_CONTRATO", F.lpad(F.col("dwipe_ccontr").cast("string"), MAX_9, "0"))
        
        .groupBy(
            "ID_CONTRATO",
            "digtao_ptcao"
        )
    
        .agg(
            F.first(lit(dt_mov_int)).alias("DT_REF"),
            
            F.sum("dwipe_vsdo_utlzd").alias("VLR_UTLZ_LMTE"),
            F.sum("dwipe_vsdo_utlzd").alias("VLR_UTLZ_EXCESSO_LMTE_DIA_ENTR"), 
            F.sum("dwipe_vsdo_utlzd").alias("VLR_UTLZ_LMTE_DIA_ENTR") 
        )
    )

    if df_agregado_evnto_utilz_limite_consl.isEmpty():
        raise ValueError("df_agregado_evnto_utilz_limite_consl sem registros após sumarização. Execução interrompida.")
            

    print(f"TOTAL DE COLUNAS: {len(df_agregado_evnto_utilz_limite_consl.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_evnto_utilz_limite_consl.count()}")
    display(df_agregado_evnto_utilz_limite_consl)

    return df_agregado_evnto_utilz_limite_consl

df_agregado_evnto_utilz_limite_consl=carregar_evnto_utilz_limite_consl()


"""
    QUINTO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_quarto_join ( tabelas chei )
    - df_agregado_evnto_utilz_limite_consl ( tabela ches )
    
    OBS: Como as tabelas CHEI possuem bem mais contratos, teremos muitos campos nulos ao juntar com as tabelas CHES
"""
@registrar_execucao_com_log(
    etapa="QUINTO JOIN",
    sucesso="Carga do quinto join realizada com sucesso.",
    erro="Falha ao carregar o quinto join."
)

def carregar_quinto_join():
    df_resultado_join = df_quarto_join.alias("principal").join(
        df_agregado_evnto_utilz_limite_consl.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_quinto_join = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_UTLZ_LMTE"),
        col("secundario.VLR_UTLZ_EXCESSO_LMTE_DIA_ENTR"),
        col("secundario.VLR_UTLZ_LMTE_DIA_ENTR")
    )

    print(f"TOTAL DE COLUNAS: {len(df_quinto_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_quinto_join.count()}")
    display(df_quinto_join)

    return df_quinto_join

df_quinto_join=carregar_quinto_join()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_quarto_join
nome_principal = "df_quarto_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_evnto_utilz_limite_consl
nome_secundario = "df_agregado_evnto_utilz_limite_consl"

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
    
    
tabela=f"{CATALOGO_SCHEMA_CHES}.evnto_cober_utilz_lim_consl"

@registrar_execucao_com_log(
    etapa="evnto_cober_utilz_lim_consl",
    sucesso="Carga de evnto_cober_utilz_lim_consl realizada com sucesso.",
    erro="Falha ao carregar o evnto_cober_utilz_lim_consl."
)

def carregar_evnto_cober_utilz_lim_consl():
    """
        Filtra, transforma e agrega os dados para totalizar campos de valor.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)
    
    df_filtrado_por_data = df_inicial.filter(F.col("dwipf_dmovto") == dt_mov_int)

    if df_filtrado_por_data.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de movimento.")
        df_filtrado = df_filtrado_por_data
        
    # --- BLOCO DE TRANSFORMAÇÃO E AGRUPAMENTO ---
    df_agregado_evnto_cober_utilz_lim_consl = (
        df_filtrado
        .groupBy(
            F.lpad(F.col("dwipf_ccontr").cast("string"), MAX_9, "0").alias("ID_CONTRATO"),
            F.when(F.col('dwipf_dmovto') == dt_mov_int, F.col('dwipf_dmovto')).otherwise(F.lit(dt_mov_int)).alias('DT_REF'),
            F.col("digtao_ptcao")
        )
        .agg(
            F.sum("dwipf_vsdo_utlzd").alias("VLR_COBER_LMTE_DIA_BX"),
            F.sum("dwipf_vsdo_utlzd").alias("VLR_COBER_DIA_BX")
        )
    )

    if df_agregado_evnto_cober_utilz_lim_consl.isEmpty():
        raise ValueError("df_agregado_evnto_cober_utilz_lim_consl sem registros após sumarização. Execução interrompida.")
            

    print(f"TOTAL DE COLUNAS: {len(df_agregado_evnto_cober_utilz_lim_consl.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_evnto_cober_utilz_lim_consl.count()}")
    display(df_agregado_evnto_cober_utilz_lim_consl)

    return df_agregado_evnto_cober_utilz_lim_consl

df_agregado_evnto_cober_utilz_lim_consl=carregar_evnto_cober_utilz_lim_consl()


"""
    SEXTO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_quinto_join ( tabelas chei )
    - df_agregado_evnto_cober_utilz_lim_consl ( tabela ches )
"""
@registrar_execucao_com_log(
    etapa="SEXTO JOIN",
    sucesso="Carga do quinto join realizada com sucesso.",
    erro="Falha ao quinto o quarto join."
)

def carregar_sexto_join():
    df_resultado_join = df_quinto_join.alias("principal").join(
        df_agregado_evnto_cober_utilz_lim_consl.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_sexto_join = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_COBER_LMTE_DIA_BX"),
        col("secundario.VLR_COBER_DIA_BX")
    )

    print(f"TOTAL DE COLUNAS: {len(df_sexto_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sexto_join.count()}")
    display(df_sexto_join)

    return df_sexto_join

df_sexto_join=carregar_sexto_join()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_quinto_join
nome_principal = "df_quinto_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_evnto_cober_utilz_lim_consl
nome_secundario = "df_agregado_evnto_cober_utilz_lim_consl"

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
    
    
# Tabela origem
tabela = f"{CATALOGO_SCHEMA_CHES}.evnto_baixa_compt_encar_anal"

@registrar_execucao_com_log(
    etapa="evnto_baixa_compt_encar_anal",
    sucesso="Carga de evnto_baixa_compt_encar_anal realizada com sucesso.",
    erro="Falha ao carregar evnto_baixa_compt_encar_anal."
)
def carregar_evnto_baixa_compt_encar_anal():
    """
        Filtra, transforma e agrega os dados para totalizar campos de valor.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)
    
    df_filtrado_por_data = df_inicial.filter(F.col("dwikl_dvcto_pcela") == dt_mov_str)

    if df_filtrado_por_data.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de movimento.")
        df_filtrado = df_filtrado_por_data
        
    # --- BLOCO DE TRANSFORMAÇÃO E AGRUPAMENTO ---
    df_agregado_evnto_baixa_compt_encar_anal = (
        df_filtrado
        .groupBy(
            F.lpad(F.col("dwikl_ccontr").cast("string"), MAX_9, "0").alias("ID_CONTRATO"),
            F.when(F.col('dwikl_dvcto_pcela') == dt_mov_str, F.lit(dt_mov_int))
                .otherwise(F.lit(dt_mov_int)).alias('DT_REF'),
            F.col("digtao_ptcao")
        )
        .agg(
            F.sum(F.col("dwikl_vencar_cm")).alias("VLR_DEVIDO_CRR_MONE_UTLZ")
        )
    )

    if df_agregado_evnto_baixa_compt_encar_anal.isEmpty():
        raise ValueError("df_evnto_baixa_compt_encar_anal sem registros após sumarização. Execução interrompida.")
            
    print(f"TOTAL DE COLUNAS: {len(df_agregado_evnto_baixa_compt_encar_anal.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_evnto_baixa_compt_encar_anal.count()}")
    display(df_agregado_evnto_baixa_compt_encar_anal)

    return df_agregado_evnto_baixa_compt_encar_anal

df_agregado_evnto_baixa_compt_encar_anal=carregar_evnto_baixa_compt_encar_anal()


"""
    SETIMO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_sexto_join (tabelas chei)
    - df_agregado_evnto_baixa_compt_encar_anal (tabela ches)
"""
@registrar_execucao_com_log(
    etapa="SETIMO JOIN",
    sucesso="Carga do setimo join realizada com sucesso.",
    erro="Falha ao setimo o quarto join."
)
def carregar_setimo_join():
    df_resultado_join = df_sexto_join.alias("principal").join(
        df_agregado_evnto_baixa_compt_encar_anal.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_setimo_join = (
        df_resultado_join
        .select(
            F.col("principal.*"),
            F.col("secundario.VLR_DEVIDO_CRR_MONE_UTLZ")
        )
        #.withColumn(
        #    "VLR_SALDO_CONTABIL",
        #    (
        #        F.col("VLR_SALDO_CONTABIL_NORMAL") +
        #        F.col("VLR_SALDO_CONTABIL_MORA") +
        #        F.col("VLR_SALDO_CONTABIL_CA")
        #    ).cast(DecimalType(17, 2)) 
        #)
        #.withColumn(
        #    "VLR_RCT_EFETV_DIA",
        #    (
        #        F.col("VLR_RCT_EFETV_DIA_NORMAL") +
        #        F.col("VLR_RCT_EFETV_DIA_MORA") +
        #        F.col("VLR_RCT_EFETV_DIA_CA")
        #    ).cast(DecimalType(19, 2))
        #)
    )

    print(f"TOTAL DE COLUNAS: {len(df_setimo_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_setimo_join.count()}")
    display(df_setimo_join)

    return df_setimo_join

df_setimo_join = carregar_setimo_join()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_sexto_join
nome_principal = "df_sexto_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_evnto_baixa_compt_encar_anal
nome_secundario = "df_agregado_evnto_baixa_compt_encar_anal"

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
    
    
# Tabela origem
tabela = f"{CATALOGO_SCHEMA_CHES}.evnto_contr_cons"

@registrar_execucao_com_log(
    etapa="evnto_contr_cons",
    sucesso="Carga de evnto_contr_cons realizada com sucesso.",
    erro="Falha ao carregar evnto_contr_cons."
)
def carregar_evnto_contr_cons():
    """
        Filtra, transforma e agrega os dados para totalizar campos de valor.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)
    
    df_filtrado_por_data = df_inicial.filter(F.col("dwipa_dmovto") == dt_mov_int)

    if df_filtrado_por_data.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de movimento.")
        df_filtrado = df_filtrado_por_data
        
    # --- BLOCO DE TRANSFORMAÇÃO E AGRUPAMENTO ---
    df_agregado_evnto_contr_cons = (
        df_filtrado
        .groupBy(
            F.lpad(F.col("dwipa_ccontr").cast("string"), MAX_9, "0").alias("ID_CONTRATO"),
            F.when(F.col('dwipa_dmovto') == dt_mov_int, F.lit(dt_mov_int))
                .otherwise(F.lit(dt_mov_int)).alias('DT_REF'),
            F.col("digtao_ptcao")
        )
        .agg(
            F.sum(F.col("dwipa_vlim_chesp")).alias("VLR_CONTRATO")
        )
    )

    if df_agregado_evnto_contr_cons.isEmpty():
        raise ValueError("df_evnto_baixa_compt_encar_anal sem registros após sumarização. Execução interrompida.")
            
    print(f"TOTAL DE COLUNAS: {len(df_agregado_evnto_contr_cons.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_evnto_contr_cons.count()}")
    display(df_agregado_evnto_contr_cons)

    return df_agregado_evnto_contr_cons

df_agregado_evnto_contr_cons=carregar_evnto_contr_cons()


"""
    OITAVO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_setimo_join
    - df_agregado_evnto_contr_cons ( tabela ches )
"""
@registrar_execucao_com_log(
    etapa="OITAVO JOIN",
    sucesso="Carga do oitavo join realizada com sucesso.",
    erro="Falha ao oitavo o quarto join."
)

def carregar_oitavo_join():
    df_resultado_join = df_setimo_join.alias("principal").join(
        df_agregado_evnto_contr_cons.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_oitavo_join = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_CONTRATO")
    )

    df_oitavo_join = aplicar_row_number_ultima_atualizacao(
        df=df_oitavo_join,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["DT_REF", "VLR_SALDO_CONTABIL"],
        order_desc=True
    )

    print(f"TOTAL DE COLUNAS: {len(df_oitavo_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_oitavo_join.count()}")
    display(df_oitavo_join)

    return df_oitavo_join

df_oitavo_join=carregar_oitavo_join()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_setimo_join
nome_principal = "df_setimo_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_evnto_contr_cons
nome_secundario = "df_agregado_evnto_contr_cons"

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
    
    
# Tabela origem
tabela = f"{CATALOGO_SCHEMA_CHEI}.sconbdco_redpsort"

@registrar_execucao_com_log(
    etapa="sconbdco_redpsort",
    sucesso="Carga de sconbdco_redpsort realizada com sucesso.",
    erro="Falha ao carregar sconbdco_redpsort."
)
def carregar_sconbdco_redpsort():
    """
        Filtra, transforma e agrega os dados para totalizar campos de valor.
    """
    # Lógica de filtragem otimizada para evitar múltiplas leituras
    df_inicial = spark.table(tabela)
    
    df_filtrado_por_data = df_inicial.filter(F.col("dmovto") == dt_mov_int)

    if df_filtrado_por_data.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        max_data_ingestao = df_inicial.filter(F.col("digtao_ptcao") <= data_ing).agg(F.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(F.col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de movimento.")
        df_filtrado = df_filtrado_por_data
        
    # --- BLOCO DE TRANSFORMAÇÃO E AGRUPAMENTO ---
    df_agregado_sconbdco_redpsort = (
        df_filtrado
        .groupBy(
            F.lpad(F.col("ccontr").cast("string"), MAX_9, "0").alias("ID_CONTRATO"),
            F.when(F.col('dmovto') == dt_mov_int, F.lit(dt_mov_int))
                .otherwise(F.lit(dt_mov_int)).alias('DT_REF'),
            F.col("digtao_ptcao")
        )
        .agg(
            F.sum("vencar_juro_tot").alias("VLR_RCT_EFETV_DIA"),
            F.sum(
                coalesce(col("vencar_juro_recta"), lit(Decimal("0.00"))) +
                coalesce(col("vencar_exces"), lit(Decimal("0.00"))) +
                coalesce(col("vencar_cm"), lit(Decimal("0.00")))
            ).alias("Vlr_Rct_Efetv_Dia_Normal".upper())
        )
    )

    if df_agregado_sconbdco_redpsort.isEmpty():
        raise ValueError("df_agregado_sconbdco_redpsort sem registros após sumarização. Execução interrompida.")
            
    print(f"TOTAL DE COLUNAS: {len(df_agregado_sconbdco_redpsort.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_agregado_sconbdco_redpsort.count()}")
    display(df_agregado_sconbdco_redpsort)

    return df_agregado_sconbdco_redpsort

df_agregado_sconbdco_redpsort=carregar_sconbdco_redpsort()


"""
    NONO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_oitavo_join
    - df_agregado_sconbdco_redpsort ( tabela chei )
"""
@registrar_execucao_com_log(
    etapa="NONO JOIN",
    sucesso="Carga do nono join realizada com sucesso.",
    erro="Falha ao carregar nono join."
)

def carregar_nono_join():
    df_resultado_join = df_oitavo_join.alias("principal").join(
        df_agregado_sconbdco_redpsort.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_final = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_RCT_EFETV_DIA"),
        col("secundario.VLR_RCT_EFETV_DIA_NORMAL")
    )

    df_final = aplicar_row_number_ultima_atualizacao(
        df=df_final,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["DT_REF", "VLR_SALDO_CONTABIL","VLR_RCT_EFETV_DIA","VLR_RCT_EFETV_DIA_NORMAL"],
        order_desc=True
    )

    print(f"TOTAL DE COLUNAS: {len(df_final.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_final.count()}")
    display(df_final)

    return df_final

df_final=carregar_nono_join()


from pyspark.sql import functions as F

# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_oitavo_join
nome_principal = "df_oitavo_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_agregado_sconbdco_redpsort
nome_secundario = "df_agregado_sconbdco_redpsort"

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
    Valida se tabela historica existe e se está com FLAG para carregar dados históricos
    pela primeira e única vez
"""
# Valida se a tabela histórica existe
if spark.catalog.tableExists(TAB_HISTORICA):
    print(f"A tabela histórica '{TAB_HISTORICA}' existe.")
    ches_base_historica_tmp =  spark.table(f"{TAB_HISTORICA}")
    """
        Trata um problema do historico para a coluna COMPT com "data type" e "mascara de data" diferente da origem, dando 
        problema no casting.De dd/YYYY para YYYYdd
    """
    ches_base_historica = ches_base_historica_tmp.withColumn(
        "COMPT",
        F.concat(
            F.split(col("COMPT"), "/").getItem(1),
            F.split(col("COMPT"), "/").getItem(0)
        ).cast("integer")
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
        dados = [("CHES_HISTORICO", 1)]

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
        # Valida se a flag ches_historico existe, existindo significa que o dado histórico ja foi carregado
        if (spark.table(f"{TAB_FLAGS}")
                .filter(f"nome_flag = 'CHES_HISTORICO'").count() > 0):
            print("Existe")
        else:
            exec_sql=f"""
                        INSERT INTO {CATALOGO_SCHEMA_ESCRITA}.tab_flags
                        VALUES ('CHES_HISTORICO', 1);
                    """
            spark.sql(exec_sql)
            
            
"""
    FORCEI A VARIAVEL DE VALIDACAO DE BASE HISTORICA 
    PARA APPEND COM DATA 20250602

    TIRAR ESTA LINHA QUANDO FOR PRODUTIZAR POIS É UTILIZADA APENAS PARA TESTE
"""
#DeltaTable.forName(spark, f"{TAB_FLAGS}").update(condition="nome_flag = 'CHES_HISTORICO'", set={"valor_flag": "1"})


"""
    CONSOLIDAÇÃO DIÁRIA
    Neste caso busca sempre a ultima data de partição da tabela de arrastro 'ches_contr_consl' 
    para fazer o append com a diária
"""
if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'CHES_HISTORICO' AND valor_flag = 0").count() > 0):
    # Valida se temos tabela de arrastro para fazer o append com a diária
    if not spark.catalog.tableExists(TAB_FINAL_ARRASTRO):
        raise ValueError(f"Pipeline interrompido. A tabela de pré-requisito não foi encontrada: '{TAB_FINAL_ARRASTRO}'")

    if spark.table(TAB_FINAL_ARRASTRO).isEmpty():
        raise ValueError(f"Pipeline interrompido. A tabela de pré-requisito está vazia: '{TAB_FINAL_ARRASTRO}'")

    print(f"Buscando a última partição da tabela '{TAB_FINAL_ARRASTRO}' pela coluna 'DT_REF'...")

    # --- 2. Busca Otimizada pelo Valor da Última Partição (EVITA FULL SCAN) ---
    try:
        ultima_particao = spark.read.table(TAB_FINAL_ARRASTRO).select(max('DT_REF')).first()[0]
    except Exception as e:
        raise Exception(f"Não foi possível ler a tabela '{TAB_FINAL_ARRASTRO}'. Verifique se o nome está correto e se você tem permissão. Erro: {e}")

    if ultima_particao is not None:
        print(f"Última partição encontrada: {ultima_particao}")

        # --- 3. Leitura com Filtro na Partição (Partition Pruning) ---
        ches_base_historica = spark.read.table(TAB_FINAL_ARRASTRO).filter(
            col('DT_REF') == ultima_particao
        )

        print(f"\nLeitura concluída. Apenas os dados da partição '{ultima_particao}' foram carregados.")
        
        # Agora você pode usar o DataFrame 'ches_base_historica'
        print(f"Total de registros na última partição: {ches_base_historica.count()}")
        display(ches_base_historica.limit(100))

    else:
        raise ValueError(f"Nenhuma partição foi encontrada na tabela '{TAB_FINAL_ARRASTRO}'. A tabela pode estar vazia.")
    
    
    
"""
    1- Filtra a tabela ** ches_contr_consl ** com regras de vencimento para consolidar com a diária
"""
from pyspark.sql.functions import col, to_date, trunc, lit

if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'CHES_HISTORICO' AND valor_flag = 0").count() > 0):
    """
        Pré-filtragem do DataFrame Histórico
    """
    print("--- Aplicando filtro de data de vencimento  no dataframe histórico ---")

    # Converte as colunas para o tipo 'Date' para uma comparação segura
    df_secundario_com_datas = ches_base_historica.withColumn(
        "dt_vcto_conv", 
        to_date(col("DT_VCTO_CONTRATO"), "dd/MM/yyyy")
    ).withColumn(
        "dt_ref_conv", 
        to_date(col("DT_REF").cast("string"), "yyyyMMdd")
    )

    """
    # Mantém contratos futuros OU que vencem no mesmo mês da referência
    """
    condicao_inclusao = (
        (col("dt_vcto_conv") > col("dt_ref_conv")) |
        (trunc(col("dt_vcto_conv"), "MM") == trunc(col("dt_ref_conv"), "MM"))
    )

    ## Isolar e exibir os registros que serão EXCLUÍDOS
    # A condição de exclusão é a negação (~) da condição de inclusão
    df_excluidos = df_secundario_com_datas.filter(~condicao_inclusao)

    # Verifica se há registros a serem excluídos antes de tentar exibi-los
    if not df_excluidos.isEmpty():
        print("\nAVISO: Os seguintes ID_CONTRATO do histórico NÃO SERÃO incluídos (vencimento anterior ao mês de referência):")
        # O .cache() evitar recalcular df_excluidos
        df_excluidos.cache() 
        
        df_excluidos.select(
            col("ID_CONTRATO"),
            col("DT_VCTO_CONTRATO").alias("Data_Vencimento"),
            col("DT_REF").alias("Data_Referencia")
        ).show(truncate=False)
        
        # Libera o cache após o uso
        df_excluidos.unpersist()
    else:
        print("\nINFO: Nenhum contrato do histórico foi removido pelo filtro de data.")


    # Aplica a regra de filtro para obter os registros que SERÃO INCLUÍDOS
    df_secundario_filtrado = df_secundario_com_datas.filter(
        condicao_inclusao
    ).drop(
		"dt_vcto_conv", "dt_ref_conv"
	).withColumn(
		"DT_REF", lit(dt_mov_int) 
	)

    print(f"\nRegistros no histórico antes do filtro: {ches_base_historica.count()}")
    print(f"Registros no histórico após o filtro (que serão processados): {df_secundario_filtrado.count()}")
    
    
"""
    2- Consolida a tabela filtrada na diaria
"""
if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'CHES_HISTORICO' AND valor_flag = 0").count() > 0):
    print("\n--- Iniciando consolidação: Adicionando apenas contratos que não existem na base principal ---")
    df_registros_novos = df_secundario_filtrado.join(
        df_final,
        on="ID_CONTRATO",
        how="left_anti"
    )
    
    # Garantir que os schemas sejam idênticos antes da união.
    if not df_registros_novos.isEmpty():
        # Pega o schema da tabela principal como referência
        colunas_principais = df_final.columns
        # Garante que as colunas do df_registros_novos estejam na mesma ordem e com os mesmos nomes
        df_registros_novos_ajustado = df_registros_novos.select(colunas_principais)

        df_final_2 = df_final.unionByName(df_registros_novos_ajustado)
    else:
        # Se não há registros novos, o resultado final é o próprio DataFrame principal
        print("Nenhum registro novo para adicionar.")
        df_final_2 = df_final

    df_consolidado_final_preenchido = aplicar_row_number_ultima_atualizacao(
        df=df_final_2,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["DT_REF","VLR_SALDO_CONTABIL","VLR_SALDO_CONTABIL_MORA"], 
        order_desc=True
    )
    
    # A atualização da flag permanece a mesma
    DeltaTable.forName(spark, f"{TAB_FLAGS}").update(condition="nome_flag = 'CHES_HISTORICO'", set={"valor_flag": "0"})

    print("\n--- DataFrame Consolidado Final (com inclusão de novos itens) ---")
    print(f"Total de registros no DataFrame final: {df_consolidado_final_preenchido.count()}")
    display(df_consolidado_final_preenchido.limit(20))
    
    
"""
    ESTRUTURA CORRETAMENTE BASE HISTORICA PARA PODER CONSOLIDAR
"""
def estruturar_dataframe_complementar(
    df_complementar: DataFrame, 
    schema_principal: StructType,
    dt_mov_int: int # Passando a data de movimento como parâmetro
) -> DataFrame:
    """
    Estrutura um DataFrame complementar para que seu schema corresponda
    exatamente ao de um DataFrame principal de forma performática.
    """
    print("Iniciando a estruturação do DataFrame complementar...")
    mapa_colunas_complementar = {c.upper(): c for c in df_complementar.columns}
    select_expressions = []
    
    for field in schema_principal.fields:
        coluna_principal = field.name
        tipo_principal = field.dataType
        coluna_principal_upper = coluna_principal.upper()

        # Regra especial para DT_REF: sempre usa a data do movimento
        if coluna_principal_upper == 'DT_REF':
            expression = lit(dt_mov_int).cast(IntegerType()).alias(coluna_principal)
            select_expressions.append(expression)
            continue

        if coluna_principal_upper in mapa_colunas_complementar:
            coluna_complementar_original = mapa_colunas_complementar[coluna_principal_upper]
            expression = col(coluna_complementar_original)

            # Lógica de transformação de tipos
            if isinstance(tipo_principal, (DecimalType, DoubleType, FloatType)) and isinstance(df_complementar.schema[coluna_complementar_original].dataType, StringType):
                expression = regexp_replace(expression, ",", ".").cast(tipo_principal)
            else:
                expression = expression.cast(tipo_principal)
            
            select_expressions.append(expression.alias(coluna_principal))
        else:
            # Se a coluna não existe na fonte, cria com nulo
            select_expressions.append(lit(None).cast(tipo_principal).alias(coluna_principal))

    # Aplica todas as transformações de uma só vez
    df_estruturado = df_complementar.select(select_expressions)
    print("Estruturação do DataFrame complementar concluída.")
    return df_estruturado

# FLUXO PRINCIPAL DO SEU SCRIPT
if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'CHES_HISTORICO' AND valor_flag = 1").count() > 0):

    # Obter o schema de referência do DataFrame principal
    schema_principal = df_final.schema

    # Estrutura a base histórica usando a função otimizada
    df_historico_estruturado = estruturar_dataframe_complementar(
        df_complementar=ches_base_historica,
        schema_principal=schema_principal,
        dt_mov_int=dt_mov_int
    )
    
    # Desduplicar a base já estruturada para garantir unicidade por contrato
    df_secundario_final = aplicar_row_number_ultima_atualizacao(
        df=df_historico_estruturado,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["DT_REF", "VLR_SALDO_CONTABIL_NORMAL","VLR_SALDO_CONTABIL_MORA"], # Exemplo de desempate robusto
        order_desc=True
    )

    # Impressão do Schema e Amostra dos Dados para validação final
    print("\n--- Schema Final do DataFrame Histórico Estruturado e Desduplicado ---")
    df_secundario_final.printSchema()

    print("\n--- Amostra dos Dados Estruturados ---")
    display(df_secundario_final)

    empg_base_historica_r_n = df_secundario_final
    
    
    
# Substituição Condicional de Nulos e Inclusão de Novos Itens
if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'CHES_HISTORICO' AND valor_flag = 1").count() > 0):
    print("\n--- Iniciando consolidação com preenchimento condicional de nulos e inclusão de novos itens ---")
    # Realiza um FULL OUTER JOIN para incluir TODAS as linhas de ambos os DataFrames
    df_temp_unido = df_final.alias("current_df").join(
        df_secundario_final.alias("historic_df"),
        on="ID_CONTRATO",
        how="full_outer"
    )

    # Coletar todos os nomes de colunas únicos de ambos os DataFrames.
    all_columns = list(set(df_final.columns + df_secundario_final.columns))
    all_columns.remove("ID_CONTRATO") # ID_CONTRATO será tratado separadamente para coalesce nas chaves

    select_expressions = []

    select_expressions.append(
        f.coalesce(
            f.col("current_df.ID_CONTRATO"),
            f.col("historic_df.ID_CONTRATO")
        ).alias("ID_CONTRATO")
    )

    # Preenchimento condicional de valores nulos e inclusão de novos registros 
    for col_name in all_columns:
        col_from_current = f.col(f"current_df.{col_name}") if col_name in df_final.columns else f.lit(None)
        col_from_historic = f.col(f"historic_df.{col_name}") if col_name in df_secundario_final.columns else f.lit(None)

        # Preenchimento dos valores nulos com os valores do histórico
        select_expressions.append(
            f.coalesce(
                col_from_current,
                col_from_historic
            ).alias(col_name) # Mantém o nome original da coluna
        )

    # Aplica as expressões de seleção para criar o DataFrame final consolidado
    df_consolidado_final_preenchido2 = df_temp_unido.select(select_expressions)

    df_consolidado_final_preenchido = aplicar_row_number_ultima_atualizacao(
        df=df_consolidado_final_preenchido2,
        partition_cols=["ID_CONTRATO"],
        order_by_cols=["DT_REF", "VLR_CONTRATO", "VLR_SALDO_CONTABIL"],
        order_desc=True
    )

    # Atualiza o flag de histórico para 0 (zero) para indicar que o histórico foi atualizado
    DeltaTable.forName(spark, f"{CATALOGO_SCHEMA_CHES_ESCRITA}.tab_flags").update(condition="nome_flag = 'CHES_HISTORICO'", set={"valor_flag": "0"})

    print("\n--- DataFrame Consolidado Final (com preenchimento de nulos e novos itens) ---")
    print(f"Total de registros no DataFrame final: {df_consolidado_final_preenchido.count()}")
    display(df_consolidado_final_preenchido.limit(20))
    
    
"""
    GERA TABELA CHES_CONTR
    OBS: TABELA SOMENTE COM A DIÁRIA SEM A HISTORICA
"""
# Escrita da tabela de contrato final no Delta Lake
try:
    total_registros_escritos = df_final.count()
    print(f"Total de registros para a tabela {total_registros_escritos} - total [{TAB_FINAL}]")

    # Preenche colunas de valores onde estão null para 0.00
    df_final = df_final.na.fill(0.00, subset=colunas_para_preencher)
 
    if not spark.catalog.tableExists(TAB_FINAL):
        df_final.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .partitionBy("DT_REF") \
            .saveAsTable(TAB_FINAL)
    else:
        df_final.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(TAB_FINAL)

    # Log de sucesso
    gerar_log_execucao_e_gerenciar_tabela(
        nome_notebook=NOME_NOTEBOOK,
        nome_projeto=NOME_PROJETO,
        status="OK",
        log_execucao={
            "etapa": "ESCRITA_TABELA_CHES_CONTR",
            "mensagem": f"Tabela ches salva com sucesso. Total de registros escritos: {total_registros_escritos}.",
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
            "etapa": "ESCRITA_TABELA_FINAL_CHES_CONTR",
            "mensagem": "Falha ao escrever tabela consolidado final.",
            "erro": str(e)
        },
        log_table_full_path=LOGS_EXECUCOES
    )
    raise Exception(f"ERRO: {str(e)}")
    
    
    
"""
    GERA TABELA CHES_CONTR_CONSL
    OBS: TABELA COM ARRASTRO/DADOS HISTORICOS
"""
# Escrita da tabela consolidada final no Delta Lake
try:
    total_registros_escritos = df_consolidado_final_preenchido.count()
    print(f"Total de registros para a tabela {total_registros_escritos} - total [{TAB_FINAL_ARRASTRO}]")

    # Preenche colunas de valores onde estão null para 0.00
    df_consolidado_final_preenchido = df_consolidado_final_preenchido.na.fill(0.00, subset=colunas_para_preencher)
 
    if not spark.catalog.tableExists(TAB_FINAL_ARRASTRO):
        df_consolidado_final_preenchido.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .partitionBy("DT_REF") \
            .saveAsTable(TAB_FINAL_ARRASTRO)
    else:
        df_consolidado_final_preenchido.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(TAB_FINAL_ARRASTRO)

    # Log de sucesso
    gerar_log_execucao_e_gerenciar_tabela(
        nome_notebook=NOME_NOTEBOOK,
        nome_projeto=NOME_PROJETO,
        status="OK",
        log_execucao={
            "etapa": "ESCRITA_TABELA_CHES_CONTR_CONSL",
            "mensagem": f"Tabela ches salva com sucesso. Total de registros escritos: {total_registros_escritos}.",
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
            "etapa": "ESCRITA_TABELA_CHES_CONTR_CONSL",
            "mensagem": "Falha ao escrever tabela consolidado final.",
            "erro": str(e)
        },
        log_table_full_path=LOGS_EXECUCOES
    )
    raise Exception(f"ERRO: {str(e)}")