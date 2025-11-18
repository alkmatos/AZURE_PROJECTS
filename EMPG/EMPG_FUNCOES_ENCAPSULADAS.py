from decimal import Decimal
from pyspark.sql.types import DecimalType
from pyspark.sql.window import Window
from pyspark.sql.functions import col, coalesce, lit, regexp_replace
from pyspark.sql import functions as F, types as T



%run /Workspace/Users/andre.d.matos@bradesco.com.br/FUNCOES/FUNC_PRE_VALIDACAO_LOG



# Definicao de variaveis

AMBIENTE = define_ambiente() # retorna o prefixo do ambiente (ex.: prd, dev)
print("Ambiente de exec:", AMBIENTE)

# Variáveis de caminho das tabelas e de projeto (dinâmico pelo ambiente)
STR_CATALOGO = f"{AMBIENTE}_adqemp"
STR_CATALOGO_ESCRITA = f"{AMBIENTE}_explo"

STR_SCHEMA_CGBC = "cgbc_ing"
STR_SCHEMA_CGBC_ESCRITA = "d4852s904_nbf"

CATALOGO_SCHEMA_CGBC = f"{STR_CATALOGO}.{STR_SCHEMA_CGBC}"
CATALOGO_SCHEMA_ESCRITA = f"{STR_CATALOGO_ESCRITA}.{STR_SCHEMA_CGBC_ESCRITA}"
CATALOGO_SCHEMA_FLAG=f"{AMBIENTE}_explo.d4215s753_aage"
print(f"CATALOGO_SCHEMA_CGBC: {CATALOGO_SCHEMA_CGBC}")

# Max de variaveis
MAX_1=1
MAX_3=3
MAX_9=9

# Lista de tabelas envolvidas no processo para uma validacao iniciar chess
LISTA_TABELAS_CGBC=["sarqsdct","sarqcont","sarqsdpp","sarqredp","sarqpgpa","sarqutlz","sarqcobr","sarqcobt"]

NOME_NOTEBOOK = "EMPG_FUNCOES_ENCAPSULADAS"
NOME_PROJETO = "EMPG"

# TABELAS
TAB_HISTORICA = f"{CATALOGO_SCHEMA_ESCRITA}.empg_contratos_2025"
# FINAIS
TAB_FINAL_CONTR = f"{AMBIENTE}_explo.d4215s753_aage.empg_contr"
TAB_FINAL_ARRASTRO = f"{AMBIENTE}_explo.d4215s753_aage.empg_contr_consl"
# FLAG HISTORICO
TAB_FLAGS=f"{CATALOGO_SCHEMA_FLAG}.tab_flags"


LOGS_EXECUCOES = f"{CATALOGO_SCHEMA_FLAG}.logs_exec"
print(LOGS_EXECUCOES)



# Definição de variaveis de data a serem utilizadas no processo

max_partition = spark.sql(f"select max(digtao_ptcao) from {CATALOGO_SCHEMA_CGBC}.sarqsdct").first()[0]
max_partition = datetime.strptime(max_partition, "%Y-%m-%d").date()

df_filtro = (
    spark.table(f"{CATALOGO_SCHEMA_CGBC}.sarqsdct")
    .filter(
        (col("digtao_ptcao") == max_partition) 
    ).select(
        col("cg01_r7_dsaldo_movto"),
        col("digtao_ptcao"),
        to_date(
            col("cg01_r7_dsaldo_movto").cast("string"), "yyyyMMdd"
        ).alias("dt_filtro")
    )
    .distinct()
)

data_ing=df_filtro.select("digtao_ptcao").first()[0]
print("data_ing: ",data_ing)
dt_mov=str(df_filtro.select("cg01_r7_dsaldo_movto").first()[0])
data_ref =dt_mov

# Convertendo DT_MOV para inteiro para servir como DT_REF particao
data_obj = datetime.strptime(data_ref, '%d.%m.%Y')
data_formatada = data_obj.strftime('%Y%m%d')

data_ref = int(data_formatada)
dt_mov_int = int(data_formatada)

data_ref = datetime.strptime(str(data_ref), "%Y%m%d").date()
print(f"dt_mov: {dt_mov}")
print(f"dt_mov_int: {dt_mov_int}")



"""
    Forçando uma data para teste
"""
#dt_mov="30.05.2025"
#dt_mov="02.06.2025"
#dt_mov="03.06.2025"
#dt_mov="04.06.2025"
#dt_mov="05.06.2025"
dt_mov="06.06.2025"

# Convertendo DT_MOV para inteiro para servir como DT_REF particao
data_obj = datetime.strptime(dt_mov, '%d.%m.%Y')
data_formatada = data_obj.strftime('%Y%m%d')

dt_mov_int = int(data_formatada)

print(f"A string original é: {dt_mov}")
print(f"A data como inteiro no formato YYYYMMDD é: {dt_mov_int}")



 # 1. Executar a validação das tabelas CGBC
resultado_validacao = validar_tabelas_para_consolidacao(
    STR_CATALOGO=f"{STR_CATALOGO}",
    STR_SCHEMA=f"{STR_SCHEMA_CGBC}",
    table_names_list=LISTA_TABELAS_CGBC,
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
    
    
    
# Tabela origem 1
tab_sarqsdct=f"{CATALOGO_SCHEMA_CGBC}.sarqsdct"

@registrar_execucao_com_log(
    etapa="sarqsdct",
    sucesso="Carga e sumarização de sarqsdct realizada com sucesso.",
    erro="Falha ao carregar e sumarizar sarqsdct."
)
def carregar_sarqsdct():
    """
    Valida se tem uma data de movimento em específico, caso contrário filtra pelo MAX digtao_ptcao,
    e depois sumariza os valores por ID_CONTRATO.
    """
    # Bloco de filtragem inicial
    df_filtrado_inicial = spark.table(tab_sarqsdct).filter(
        (col("cg01_r7_dsaldo_movto") == dt_mov)
    )

    if df_filtrado_inicial.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        df_inicial = spark.table(tab_sarqsdct)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado = spark.table(tab_sarqsdct).filter(
            (col("cg01_r7_dsaldo_movto") == dt_mov) 
        )

    # 1. Pré-Agregação
    df_sarqsdct_pre_agg = (
        df_filtrado
        .select(
            f.concat(
                f.lpad(regexp_replace(col("cg01_r7_cprodt_bdsco"), "\\s+", ""), MAX_3, "0"),
                f.lpad(regexp_replace(col("cg01_r7_cfaml_contr"), "\\s+", ""), MAX_1, "0"),
                f.lpad(regexp_replace(col("cg01_r7_ccontr"), "\\s+", ""), MAX_9, "0")
            ).alias("ID_CONTRATO"),
            col("cg01_r7_dsaldo_movto").alias("DT_REFER"),
            col("cg01_r7_compt").alias("COMPT"),
            # Colunas Calculadas e de Valor
            (coalesce(col("cg01_r7_vsld_dev_lim_utlz"), f.lit(0)) + 
             coalesce(col("cg01_r7_vsld_dev_exc_utlz"), f.lit(0))).alias("VLR_SALDO_CONTABIL_NORMAL"),
            col("cg01_r7_vsdo_utlzd_rotvo").alias("SALDO_UTLZ_LMTE"),
            col("cg01_r7_vsdo_utlzd_exces").alias("SALDO_UTLZ_EXCESSO"),
            (coalesce(col("cg01_r7_vsld_dev_lim_utlz"), f.lit(0)) + 
             coalesce(col("cg01_r7_vsld_dev_exc_utlz"), f.lit(0))).alias("SALDO_UTLZ_DSCOB"),  
            col("cg01_r7_vsld_dev_lim_utlz").alias("SALDO_DVDOR_LMTE_UTLZ"),
            col("cg01_r7_vsld_dev_exc_utlz").alias("SALDO_DVDOR_EXCESSO_UTLZ"),
            col("cg01_r7_vcorr_devido").alias("VLR_DEVIDO_CRR_MONE_UTLZ"),
            col("cg01_r7_vacum_corrc_amtz").alias("VLR_TOT_AMRT_CRR_MONE"),      
            col("cg01_r7_vcorrc_pend_acum").alias("VLR_CRR_MONE_PDTE_ACUM_UTLZ"),
            col("cg01_r7_vjuro_pend_acu").alias("VLR_JUR_PDTE_ACUM"),  
            col("cg01_r7_vjuros_devido").alias("VLR_TOT_ENCARGO_JUR_ACUM"),
            col("cg01_r7_vacum_juro_amtz").alias("VLR_TOT_AMRT_JUR_CONTABIL"), 
            col("cg01_r7_vcorrc_exc_devido").alias("VLR_CRR_MONE_EXCESSO_DEVIDO"),
            col("cg01_r7_vacum_corrc_exces").alias("VLR_ACUM_CRR_EXCESSO"),      
            col("cg01_r7_vcorrc_exces_pend").alias("VLR_CRR_MONE_EXCESSO_VNCD"),
            col("cg01_r7_vjuros_exc_devido").alias("VLR_JUR_EXCESSO_DEVIDO"),        
            col("cg01_r7_vacum_juro_exces").alias("VLR_AMRT_JUR_EXCESSO"),
            col("cg01_r7_vjuro_exces_pend").alias("VLR_JUR_EXCESSO_DVDOR"),      
            col("cg01_r7_tx_juro_mes").alias("PERC_TX_JUR_MES_CONTRATO"),
            col("cg01_r7_tx_desp_mes").alias("PERC_TX_JUR_REF_MES_VCR"),  
            col("cg01_r7_spread_contr").alias("PERC_TX_SPREAD_MES"),
            col("cg01_r7_tir_cope").alias("PERC_TX_INT_RET_COPE"),
            col("cg01_r7_vprovs_pend_amtz").alias("VLR_AMRT_PROV_CMS_PER_CA_VNCD"),
            col("cg01_r7_vprov_jmora_amtz").alias("VLR_AMRT_PROV_JUR_MO_CA"),      
            col("cg01_r7_encargo_fut").alias("VLR_JUR_FUTURO"),
            col("cg01_r7_encargo_fut_exces").alias("VLR_ENCARGO_FUTURO_EXCESSO"),
            f.when(
                col('cg01_r7_dsaldo_movto') == dt_mov,
                f.lit(dt_mov_int)
            ) \
            .otherwise(f.lit(dt_mov_int)) \
            .alias('DT_REF'),
            col("digtao_ptcao")
        ) 
    )

    # 2. Agrupamento e Sumarização
    df_sarqsdct_agg = df_sarqsdct_pre_agg.groupBy("ID_CONTRATO").agg(
        f.sum("VLR_SALDO_CONTABIL_NORMAL").alias("VLR_SALDO_CONTABIL_NORMAL"),
        f.sum("SALDO_UTLZ_LMTE").alias("SALDO_UTLZ_LMTE"),
        f.sum("SALDO_UTLZ_EXCESSO").alias("SALDO_UTLZ_EXCESSO"),
        f.sum("SALDO_UTLZ_DSCOB").alias("SALDO_UTLZ_DSCOB"),
        f.sum("SALDO_DVDOR_LMTE_UTLZ").alias("SALDO_DVDOR_LMTE_UTLZ"),
        f.sum("SALDO_DVDOR_EXCESSO_UTLZ").alias("SALDO_DVDOR_EXCESSO_UTLZ"),
        f.sum("VLR_DEVIDO_CRR_MONE_UTLZ").alias("VLR_DEVIDO_CRR_MONE_UTLZ"),
        f.sum("VLR_TOT_AMRT_CRR_MONE").alias("VLR_TOT_AMRT_CRR_MONE"),
        f.sum("VLR_CRR_MONE_PDTE_ACUM_UTLZ").alias("VLR_CRR_MONE_PDTE_ACUM_UTLZ"),
        f.sum("VLR_JUR_PDTE_ACUM").alias("VLR_JUR_PDTE_ACUM"),
        f.sum("VLR_TOT_ENCARGO_JUR_ACUM").alias("VLR_TOT_ENCARGO_JUR_ACUM"),
        f.sum("VLR_TOT_AMRT_JUR_CONTABIL").alias("VLR_TOT_AMRT_JUR_CONTABIL"),
        f.sum("VLR_CRR_MONE_EXCESSO_DEVIDO").alias("VLR_CRR_MONE_EXCESSO_DEVIDO"),
        f.sum("VLR_ACUM_CRR_EXCESSO").alias("VLR_ACUM_CRR_EXCESSO"),
        f.sum("VLR_CRR_MONE_EXCESSO_VNCD").alias("VLR_CRR_MONE_EXCESSO_VNCD"),
        f.sum("VLR_JUR_EXCESSO_DEVIDO").alias("VLR_JUR_EXCESSO_DEVIDO"),
        f.sum("VLR_AMRT_JUR_EXCESSO").alias("VLR_AMRT_JUR_EXCESSO"),
        f.sum("VLR_JUR_EXCESSO_DVDOR").alias("VLR_JUR_EXCESSO_DVDOR"),
        f.sum("PERC_TX_JUR_MES_CONTRATO").alias("PERC_TX_JUR_MES_CONTRATO"),
        f.sum("PERC_TX_JUR_REF_MES_VCR").alias("PERC_TX_JUR_REF_MES_VCR"),
        f.sum("PERC_TX_SPREAD_MES").alias("PERC_TX_SPREAD_MES"),
        f.sum("PERC_TX_INT_RET_COPE").alias("PERC_TX_INT_RET_COPE"),
        f.sum("VLR_AMRT_PROV_CMS_PER_CA_VNCD").alias("VLR_AMRT_PROV_CMS_PER_CA_VNCD"),
        f.sum("VLR_AMRT_PROV_JUR_MO_CA").alias("VLR_AMRT_PROV_JUR_MO_CA"),
        f.sum("VLR_JUR_FUTURO").alias("VLR_JUR_FUTURO"),
        f.sum("VLR_ENCARGO_FUTURO_EXCESSO").alias("VLR_ENCARGO_FUTURO_EXCESSO"),
        
        # Mantém a data de referência e ingestão mais recentes para o contrato
        f.max("DT_REFER").alias("DT_REFER"),
        f.max("DT_REF").alias("DT_REF"),
        f.max("COMPT").alias("COMPT"),
        f.max("digtao_ptcao").alias("digtao_ptcao")
    )
    
    df_sarqsdct = df_sarqsdct_agg

    if df_sarqsdct.isEmpty():
        raise ValueError("df_sarqsdct sem registros após sumarização. Execução interrompida.")
            
    # O passo de 'aplicar_row_number' agora é desnecessário.
    # Mantido nome do DF para não precisar alterar nos JOINS
    df_sarqsdct_com_row_number = df_sarqsdct

    print(f"TOTAL DE COLUNAS: {len(df_sarqsdct_com_row_number.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sarqsdct_com_row_number.count()}")
    display(df_sarqsdct_com_row_number)

    return df_sarqsdct_com_row_number
    
df_sarqsdct_com_row_number=carregar_sarqsdct()



# Tabela origem 2
tab_sarqcont=f"{CATALOGO_SCHEMA_CGBC}.sarqcont"

@registrar_execucao_com_log(
    etapa="sarqcont",
    sucesso="Carga e sumarização de sarqcont realizada com sucesso.",
    erro="Falha ao carregar e sumarizar sarqcont."
)
def carregar_sarqcont():
    """
    Valida se tem uma data de movimento em específico, caso contrário filtra pelo MAX digtao_ptcao,
    e depois sumariza os valores por ID_CONTRATO.
    """
    # Bloco de filtragem inicial
    df_filtrado_inicial = spark.table(tab_sarqcont).filter(
            (col("cg01_r1_dmovto_dcfi") == dt_mov)
        )

    if df_filtrado_inicial.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        df_inicial = spark.table(tab_sarqcont)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado =  spark.table(tab_sarqcont).filter(
            (col("cg01_r1_dmovto_dcfi") == dt_mov) 
        )


    # 1. Pré-Agregação
    df_sarqcont_pre_agg = (
        df_filtrado
        .select(
            f.concat(
                f.lpad(regexp_replace(col("cg01_r1_cprodt_bdsco"), "\\s+", ""), MAX_3, "0"),
                f.lpad(regexp_replace(col("cg01_r1_cfaml_contr"), "\\s+", ""), MAX_1, "0"),
                f.lpad(regexp_replace(col("cg01_r1_ccontr"), "\\s+", ""), MAX_9, "0")
            ).alias("ID_CONTRATO"),
            #TIPO PESSOA
            when(
                col("cg01_r1_cflial_cgc") == 0,
                lit("PF")
            ).otherwise(
                lit("PJ")
            ).alias("TIPO_PESSOA"),
            col("cg01_r1_csit_ctbil_contr").alias("SIT_CONTRATO"),
            col("cg01_r1_cprodt_bdsco").alias("COD_PRODUTO_EMPREST"),
            col("cg01_r1_csprod").alias("COD_SUB_PRODUTO_EMPREST"),     
            col("cg01_r1_cfaml_contr").alias("COD_FAMILIA_EMPREST"),
            col("cg01_r1_ccontr").alias("NUM_CONTRATO"),    
            col("cg01_r1_dceleb_contr").alias("DT_INIC_CONTRATO"),      
            col("cg01_r1_dincl_contr").alias("DT_EMISSAO"),      
            col("cg01_r1_dvcto_contr").alias("DT_VCTO_CONTRATO"),
            col("cg01_r1_ctpo_aprop_juro").alias("TPO_APROP_JUR"),
            col("cg01_r1_ptx_juro").alias("PERC_TX_JUR_CONTRATO"),
            col("cg01_r1_cperdc_apres_tx").alias("TIPO_PERIODICIDADE_TX_JUR"), 
            col("cg01_r1_cjunc_depdc").alias("COD_AGENCIA_CLIENTE_CONTRATO"),        
            col("cg01_r1_cpssoa_dcfi").alias("COD_CTA_CORRENTE_CLIENT_CONTRATO"), 
            col("cg01_r1_ccgc_cpf").alias("COD_CPF_CNPJ_CLIENTE_CONTRATO"),
            col("cg01_r1_cflial_cgc").alias("FILIAL_CPF_CNPJ_CLIENTE_CONTRATO"),
            col("cg01_r1_cctrl_cpf_cgc").alias("CTRL_CPF_CNPJ_CLIENTE_CONTRATO"),
            col("cg01_r1_vcontr").alias("VLR_CONTRATO"),        
            col("cg01_r1_tx_desp_mes").alias("PERC_TX_JUR_REF_MES_VCR_ORGNL"),
            f.when(
                col('cg01_r1_dmovto_dcfi') == dt_mov,
                f.lit(dt_mov_int)
            ) \
            .otherwise(f.lit(dt_mov_int)) \
            .alias('DT_REF'),
            col("digtao_ptcao")
        ) 
    )
    
    # 2. Agrupamento e Sumarização
    df_sarqcont_agg = df_sarqcont_pre_agg.groupBy("ID_CONTRATO","TIPO_PESSOA").agg(
        # Agrega os campos de valor que você identificou
        f.sum("VLR_CONTRATO").alias("VLR_CONTRATO"),
        f.sum("PERC_TX_JUR_REF_MES_VCR_ORGNL").alias("PERC_TX_JUR_REF_MES_VCR_ORGNL"),
        f.max("SIT_CONTRATO").alias("SIT_CONTRATO"),
        f.max("COD_PRODUTO_EMPREST").alias("COD_PRODUTO_EMPREST"),
        f.max("COD_SUB_PRODUTO_EMPREST").alias("COD_SUB_PRODUTO_EMPREST"),
        f.max("COD_FAMILIA_EMPREST").alias("COD_FAMILIA_EMPREST"),
        f.max("NUM_CONTRATO").alias("NUM_CONTRATO"),
        f.max("DT_INIC_CONTRATO").alias("DT_INIC_CONTRATO"),
        f.max("DT_EMISSAO").alias("DT_EMISSAO"),
        f.max("DT_VCTO_CONTRATO").alias("DT_VCTO_CONTRATO"),
        f.max("TPO_APROP_JUR").alias("TPO_APROP_JUR"),
        f.max("PERC_TX_JUR_CONTRATO").alias("PERC_TX_JUR_CONTRATO"),
        f.max("TIPO_PERIODICIDADE_TX_JUR").alias("TIPO_PERIODICIDADE_TX_JUR"),
        f.max("COD_AGENCIA_CLIENTE_CONTRATO").alias("COD_AGENCIA_CLIENTE_CONTRATO"),
        f.max("COD_CTA_CORRENTE_CLIENT_CONTRATO").alias("COD_CTA_CORRENTE_CLIENT_CONTRATO"),
        f.max("COD_CPF_CNPJ_CLIENTE_CONTRATO").alias("COD_CPF_CNPJ_CLIENTE_CONTRATO"),
        f.max("FILIAL_CPF_CNPJ_CLIENTE_CONTRATO").alias("FILIAL_CPF_CNPJ_CLIENTE_CONTRATO"),
        f.max("CTRL_CPF_CNPJ_CLIENTE_CONTRATO").alias("CTRL_CPF_CNPJ_CLIENTE_CONTRATO"),
        f.max("DT_REF").alias("DT_REF"),
        f.max("digtao_ptcao").alias("digtao_ptcao")
    )

    df_sarqcont = df_sarqcont_agg
    

    if df_sarqcont.isEmpty():
        raise ValueError("df_sarqcont sem registros após sumarização. Execução interrompida.")
            
    # O passo de 'aplicar_row_number' agora é desnecessário.
    df_sarqcont_com_row_number = df_sarqcont

    print(f"TOTAL DE COLUNAS: {len(df_sarqcont_com_row_number.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sarqcont_com_row_number.count()}")
    display(df_sarqcont_com_row_number)

    return df_sarqcont_com_row_number
    
df_sarqcont_com_row_number=carregar_sarqcont()



# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_sarqsdct_com_row_number
nome_principal = "df_sarqsdct_com_row_number"

# Atributo 2: DataFrame Secundário
df_secundario = df_sarqcont_com_row_number
nome_secundario = "df_sarqcont_com_row_number"

# (Opcional) Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================


"""
    Validando se contratos se conversam antes do join
"""

# --- PARTE 1: IDs de Contrato em Comum ---

print(f"--- IDs de Contrato em COMUM entre {nome_principal} e {nome_secundario} ---")

df_ids_comuns = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="inner"
).select(f"principal_df.{coluna_chave}").distinct()

total_ids_comuns = df_ids_comuns.count()

if total_ids_comuns > 0:
    print(f"\nEncontrados {total_ids_comuns} IDs em comum em ambos os DataFrames.")
    print("Exemplos de IDs em comum:")
    display(df_ids_comuns.limit(10))
else:
    print("\nNão foram encontrados IDs em comum em ambos os DataFrames.")


# --- PARTE 2: IDs de Contrato NÃO COMUNS (Exclusivos de um ou de outro) ---

print(f"\n--- IDs de Contrato NÃO COMUNS (faltantes) entre {nome_principal} e {nome_secundario} ---")

# --- 2.1: IDs exclusivos do DataFrame Principal ---
df_principal_exclusivos = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"principal_df.{coluna_chave}").distinct()

total_principal_exclusivos = df_principal_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame principal: {total_principal_exclusivos}")
if total_principal_exclusivos > 0:
    print("Exemplos de IDs APENAS no principal:")
    display(df_principal_exclusivos.limit(10))

# --- 2.2: IDs exclusivos do DataFrame Secundário ---
df_secundario_exclusivos = df_secundario.alias("secundary_df").join(
    df_principal.alias("principal_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"secundary_df.{coluna_chave}").distinct()

total_secundario_exclusivos = df_secundario_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame secundário: {total_secundario_exclusivos}")
if total_secundario_exclusivos > 0:
    print("Exemplos de IDs APENAS no secundário:")
    display(df_secundario_exclusivos.limit(10))

# --- 2.3: Unir todos os IDs não comuns ---
df_ids_nao_comuns_total = df_principal_exclusivos.unionByName(df_secundario_exclusivos).distinct()

total_ids_nao_comuns_total = df_ids_nao_comuns_total.count()

print(f"\n--- RESULTADO FINAL DE IDs NÃO COMUNS ---")
if total_ids_nao_comuns_total > 0:
    print(f"Encontrados {total_ids_nao_comuns_total} IDs NÃO COMUNS (faltantes) no total.")
    print("Exemplos de IDs NÃO COMUNS:")
    display(df_ids_nao_comuns_total.limit(10))
else:
    print("Não foram encontrados IDs NÃO COMUNS. Todos os IDs são comuns entre os DataFrames.")
    
    
    
"""
    PRIMEIRO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_sarqsdct_com_row_number
    - df_sarqcont_com_row_number
"""
@registrar_execucao_com_log(
    etapa="PRIMEIRO JOIN",
    sucesso="Carga do primeiro join realizada com sucesso.",
    erro="Falha ao carregar o primeiro join."
)

def carregar_primeiro_join():
    df_resultado_join = df_sarqsdct_com_row_number.alias("principal").join(
        df_sarqcont_com_row_number.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_final_join_1 = df_resultado_join.select(
        col("principal.*"),
        col("secundario.TIPO_PESSOA"),
        col("secundario.DT_INIC_CONTRATO"),
        col("secundario.DT_EMISSAO"),
        col("secundario.DT_VCTO_CONTRATO"),
        col("secundario.TPO_APROP_JUR"),
        col("secundario.PERC_TX_JUR_CONTRATO"),
        col("secundario.TIPO_PERIODICIDADE_TX_JUR"),
        col("secundario.COD_AGENCIA_CLIENTE_CONTRATO"),
        col("secundario.COD_CTA_CORRENTE_CLIENT_CONTRATO"),
        col("secundario.COD_CPF_CNPJ_CLIENTE_CONTRATO"),
        col("secundario.FILIAL_CPF_CNPJ_CLIENTE_CONTRATO"),
        col("secundario.CTRL_CPF_CNPJ_CLIENTE_CONTRATO"),
        col("secundario.VLR_CONTRATO"),
        col("secundario.PERC_TX_JUR_REF_MES_VCR_ORGNL")
    )

    print(f"TOTAL DE COLUNAS: {len(df_final_join_1.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_final_join_1.count()}")
    display(df_final_join_1)

    return df_final_join_1

df_final_join_1=carregar_primeiro_join()



# Tabela origem 3
tab_sarqredp=f"{CATALOGO_SCHEMA_CGBC}.sarqredp"

@registrar_execucao_com_log(
    etapa="sarqredp",
    sucesso="Carga e sumarização de sarqredp realizada com sucesso.",
    erro="Falha ao carregar e sumarizar sarqredp."
)
def carregar_sarqredp():
    """
    Valida se tem uma data de movimento em específico, caso contrário filtra pelo MAX digtao_ptcao,
    e depois sumariza os valores por ID_CONTRATO.
    """
    # Bloco de filtragem inicial
    df_filtrado_inicial = spark.table(tab_sarqredp).filter(
            (col("cg01_r16_dmovto_dcfi") == dt_mov)
        )

    if df_filtrado_inicial.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        df_inicial = spark.table(tab_sarqredp)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado =  spark.table(tab_sarqredp).filter(
            (col("cg01_r16_dmovto_dcfi") == dt_mov) 
        )


    # 1. Pré-Agregação
    df_sarqredp_pre_agg = (
        df_filtrado
        .select(
            f.concat(
                f.lpad(regexp_replace(col("cg01_r16_cprodt_bdsco"), "\\s+", ""), MAX_3, "0"),
                f.lpad(regexp_replace(col("cg01_r16_cfaml_contr"), "\\s+", ""), MAX_1, "0"),
                f.lpad(regexp_replace(col("cg01_r16_ccontr"), "\\s+", ""), MAX_9, "0")
            ).alias("ID_CONTRATO"),
            col("cg01_r16_tir_despesa").alias("Perc_Tx_Ref_Contrato_Ap".upper()),
            # Coluna calculada 'Vlr_Rct_Efetv_Dia_Normal'
            (
                coalesce(col("cg01_r16_vrec_juro_utlz_dd"), lit(0)) +
                coalesce(col("cg01_r16_vrec_corr_utlz_dd"), lit(0)) +
                coalesce(col("cg01_r16_vrec_juro_exce_dd"), lit(0)) +
                coalesce(col("cg01_r16_vrec_corr_exce_dd"), lit(0))
            ).alias("VLR_RCT_EFETV_DIA_NORMAL"),
            # Coluna calculada 'Vlr_Rct_Efetv_Dia_Mora'
            when(
                col("cg01_r16_csit_ctbil_contr") != 3,
                (
                    coalesce(col("cg01_r16_vrec_jmor_venc_dd"), lit(0)) +
                    coalesce(col("cg01_r16_vrec_corr_venc_dd"), lit(0)) +
                    coalesce(col("cg01_r16_vrec_cper_venc_dd"), lit(0)) +
                    coalesce(col("cg01_r16_vrec_mult_venc_dd"), lit(0)) +
                    coalesce(col("cg01_r16_vrec_jur_retca_dd"), lit(0))
                )
            ).otherwise(lit(0)).alias("VLR_RCT_EFETV_DIA_MORA"),
            col("cg01_r16_vrec_jur_retca_dd").alias("VLR_RCT_JUR_MO_RET_CA_VNCD_D_AP"),
            col("cg01_r16_vprovs_desp_ca_ven").alias("VLR_PROV_DESP_CA"),
            # Coluna calculada 'Vlr_Prov_Rct_Compt_Vncd_CA'
            when(
                col("cg01_r16_csit_ctbil_contr") == 3,
                (
                    coalesce(col("cg01_r16_vprovs_juro_ca_dd"), lit(0)) +
                    coalesce(col("cg01_r16_vprovs_corr_ca_dd"), lit(0))
                )
            ).otherwise(lit(0)).alias("VLR_PROV_RCT_COMPT_VNCD_CA"),
            # Colunas de contexto
            f.when(
                col('cg01_r16_dmovto_dcfi') == dt_mov,
                f.lit(dt_mov_int)
            ) \
            .otherwise(f.lit(dt_mov_int)) \
            .alias('DT_REF'),
            col("digtao_ptcao")
        ) 
    )
    
    # 2. Agrupamento e Sumarização
    df_sarqredp_agg = df_sarqredp_pre_agg.groupBy("ID_CONTRATO","PERC_TX_REF_CONTRATO_AP").agg(
        f.sum("VLR_RCT_EFETV_DIA_NORMAL").alias("VLR_RCT_EFETV_DIA_NORMAL"),
        f.sum("VLR_RCT_EFETV_DIA_MORA").alias("VLR_RCT_EFETV_DIA_MORA"),
        f.sum("VLR_RCT_JUR_MO_RET_CA_VNCD_D_AP").alias("VLR_RCT_JUR_MO_RET_CA_VNCD_D_AP"),
        f.sum("VLR_PROV_DESP_CA").alias("VLR_PROV_DESP_CA"),
        f.sum("VLR_PROV_RCT_COMPT_VNCD_CA").alias("VLR_PROV_RCT_COMPT_VNCD_CA"),
        # Mantém a data de referência e ingestão mais recentes para o contrato
        f.max("DT_REF").alias("DT_REF"),
        f.max("digtao_ptcao").alias("digtao_ptcao")
    )

    df_sarqredp = df_sarqredp_agg
    

    if df_sarqredp.isEmpty():
        raise ValueError("df_sarqredp sem registros após sumarização. Execução interrompida.")
            
    # O passo de 'aplicar_row_number' agora é desnecessário, pois o groupBy já garante um ID_CONTRATO único.
    # Mantem o nome do DF para não precisar alterar nos JOINS
    df_sarqredp_com_row_number = df_sarqredp

    print(f"TOTAL DE COLUNAS: {len(df_sarqredp_com_row_number.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sarqredp_com_row_number.count()}")
    display(df_sarqredp_com_row_number)

    return df_sarqredp_com_row_number
    
df_sarqredp_com_row_number=carregar_sarqredp()



"""
    SEGUNDO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_final_join_1
    - df_sarqredp_com_row_number
"""
@registrar_execucao_com_log(
    etapa="SEGUNDO JOIN",
    sucesso="Carga do segundo join realizada com sucesso.",
    erro="Falha ao carregar o segundo join."
)

def carregar_segundo_join():
    df_resultado_join = df_final_join_1.alias("principal").join(
        df_sarqredp_com_row_number.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_final_join_2 = df_resultado_join.select(
        col("principal.*"),
        col("secundario.PERC_TX_REF_CONTRATO_AP"),
        col("secundario.VLR_RCT_EFETV_DIA_NORMAL"),
        col("secundario.VLR_RCT_EFETV_DIA_MORA"),
        col("secundario.VLR_RCT_JUR_MO_RET_CA_VNCD_D_AP"),
        col("secundario.VLR_PROV_DESP_CA"),
        col("secundario.VLR_PROV_RCT_COMPT_VNCD_CA")
        
    )

    print(f"TOTAL DE COLUNAS: {len(df_final_join_2.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_final_join_2.count()}")
    display(df_final_join_2)

    return df_final_join_2

df_final_join_2=carregar_segundo_join()




# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_final_join_1
nome_principal = "df_final_join_1"

# Atributo 2: DataFrame Secundário
df_secundario = df_sarqredp_com_row_number
nome_secundario = "df_sarqredp_com_row_number"

# (Opcional) Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================


"""
    Validando se contratos se conversam antes do join
"""

# --- PARTE 1: IDs de Contrato em Comum ---

print(f"--- IDs de Contrato em COMUM entre {nome_principal} e {nome_secundario} ---")

df_ids_comuns = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="inner"
).select(f"principal_df.{coluna_chave}").distinct()

total_ids_comuns = df_ids_comuns.count()

if total_ids_comuns > 0:
    print(f"\nEncontrados {total_ids_comuns} IDs em comum em ambos os DataFrames.")
    print("Exemplos de IDs em comum:")
    display(df_ids_comuns.limit(10))
else:
    print("\nNão foram encontrados IDs em comum em ambos os DataFrames.")


# --- PARTE 2: IDs de Contrato NÃO COMUNS (Exclusivos de um ou de outro) ---

print(f"\n--- IDs de Contrato NÃO COMUNS (faltantes) entre {nome_principal} e {nome_secundario} ---")

# --- 2.1: IDs exclusivos do DataFrame Principal ---
df_principal_exclusivos = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"principal_df.{coluna_chave}").distinct()

total_principal_exclusivos = df_principal_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame principal: {total_principal_exclusivos}")
if total_principal_exclusivos > 0:
    print("Exemplos de IDs APENAS no principal:")
    display(df_principal_exclusivos.limit(10))

# --- 2.2: IDs exclusivos do DataFrame Secundário ---
df_secundario_exclusivos = df_secundario.alias("secundary_df").join(
    df_principal.alias("principal_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"secundary_df.{coluna_chave}").distinct()

total_secundario_exclusivos = df_secundario_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame secundário: {total_secundario_exclusivos}")
if total_secundario_exclusivos > 0:
    print("Exemplos de IDs APENAS no secundário:")
    display(df_secundario_exclusivos.limit(10))

# --- 2.3: Unir todos os IDs não comuns ---
df_ids_nao_comuns_total = df_principal_exclusivos.unionByName(df_secundario_exclusivos).distinct()

total_ids_nao_comuns_total = df_ids_nao_comuns_total.count()

print(f"\n--- RESULTADO FINAL DE IDs NÃO COMUNS ---")
if total_ids_nao_comuns_total > 0:
    print(f"Encontrados {total_ids_nao_comuns_total} IDs NÃO COMUNS (faltantes) no total.")
    print("Exemplos de IDs NÃO COMUNS:")
    display(df_ids_nao_comuns_total.limit(10))
else:
    print("Não foram encontrados IDs NÃO COMUNS. Todos os IDs são comuns entre os DataFrames.")
    
    
    
# Tabela origem 4
tab_sarqutlz=f"{CATALOGO_SCHEMA_CGBC}.sarqutlz"

@registrar_execucao_com_log(
    etapa="sarqutlz",
    sucesso="Carga e sumarização de sarqutlz realizada com sucesso.",
    erro="Falha ao carregar e sumarizar sarqutlz."
)
def carregar_sarqutlz():
    """
    Valida se tem uma data de movimento em específico, caso contrário filtra pelo MAX digtao_ptcao,
    e depois sumariza os valores por ID_CONTRATO.
    """
    # Bloco de filtragem inicial
    df_filtrado_inicial = spark.table(tab_sarqutlz).filter(
            (col("cg01_r4_dmovto_dcfi") == dt_mov)
        )

    if df_filtrado_inicial.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        df_inicial = spark.table(tab_sarqutlz)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado =  spark.table(tab_sarqutlz).filter(
            (col("cg01_r4_dmovto_dcfi") == dt_mov) 
        )

    # 1. Pré-Agregação
    df_sarqutlz_pre_agg = (
        df_filtrado
        .select(
            f.concat(
                f.lpad(regexp_replace(col("cg01_r4_cprodt_bdsco"), "\\s+", ""), MAX_3, "0"),
                f.lpad(regexp_replace(col("cg01_r4_cfaml_contr"), "\\s+", ""), MAX_1, "0"),
                f.lpad(regexp_replace(col("cg01_r4_ccontr"), "\\s+", ""), MAX_9, "0")
            ).alias("ID_CONTRATO"),        
            # Coluna calculada 'Vlr_Utlz_Lmte'
            (
                coalesce(col("cg01_r4_vsdo_utlzd_rotvo"), lit(0)) +
                coalesce(col("cg01_r4_vsdo_utlzd_exces"), lit(0))
            ).alias("VLR_UTLZ_LMTE"),
            col("cg01_r4_vsdo_utlzd_rotvo").alias("VLR_UTLZ_LMTE_DIA_ENTR"),
            col("cg01_r4_vsdo_utlzd_exces").alias("VLR_UTLZ_EXCESSO_LMTE_DIA_ENTR"),
            # Colunas de contexto
            f.when(
                col('cg01_r4_dmovto_dcfi') == dt_mov,
                f.lit(dt_mov_int)
            ) \
            .otherwise(f.lit(dt_mov_int)) \
            .alias('DT_REF'),
            col("digtao_ptcao")
        ) 
    )

    # 2. Agrupamento e Sumarização
    df_sarqutlz_agg = df_sarqutlz_pre_agg.groupBy("ID_CONTRATO").agg(
        f.sum("VLR_UTLZ_LMTE").alias("VLR_UTLZ_LMTE"),
        f.sum("VLR_UTLZ_LMTE_DIA_ENTR").alias("VLR_UTLZ_LMTE_DIA_ENTR"),
        f.sum("VLR_UTLZ_EXCESSO_LMTE_DIA_ENTR").alias("VLR_UTLZ_EXCESSO_LMTE_DIA_ENTR"),
        # Mantém a data de referência e ingestão mais recentes para o contrato
        f.max("DT_REF").alias("DT_REF"),
        f.max("digtao_ptcao").alias("digtao_ptcao")
    )
    
    df_sarqutlz = df_sarqutlz_agg
    
    
    if df_sarqutlz.isEmpty():
        raise ValueError("df_sarqutlz sem registros após sumarização. Execução interrompida.")
            
    # O passo de 'aplicar_row_number' agora é desnecessário, pois o groupBy já garante um ID_CONTRATO único.
    # Mantem o nome do DF para não precisar alterar nos JOINS
    df_sarqutlz_com_row_number = df_sarqutlz

    print(f"TOTAL DE COLUNAS: {len(df_sarqutlz_com_row_number.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sarqutlz_com_row_number.count()}")
    display(df_sarqutlz_com_row_number)

    return df_sarqutlz_com_row_number
    
df_sarqutlz_com_row_number=carregar_sarqutlz()



"""
    TERCEIRO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_final_join_2
    - df_sarqutlz_com_row_number
"""
@registrar_execucao_com_log(
    etapa="TERCEIRO JOIN",
    sucesso="Carga do terceiro join realizada com sucesso.",
    erro="Falha ao carregar o terceiro join."
)

def carregar_terceiro_join():
    df_resultado_join = df_final_join_2.alias("principal").join(
        df_sarqutlz_com_row_number.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_final_join_3 = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_UTLZ_LMTE"),
        col("secundario.VLR_UTLZ_LMTE_DIA_ENTR"),
        col("secundario.VLR_UTLZ_EXCESSO_LMTE_DIA_ENTR")
    )

    print(f"TOTAL DE COLUNAS: {len(df_final_join_3.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_final_join_3.count()}")
    display(df_final_join_3)

    return df_final_join_3

df_final_join_3=carregar_terceiro_join()



# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_final_join_2
nome_principal = "df_final_join_2"

# Atributo 2: DataFrame Secundário
df_secundario = df_sarqutlz_com_row_number
nome_secundario = "df_sarqutlz_com_row_number"

# (Opcional) Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================


"""
    Validando se contratos se conversam antes do join
"""

# --- PARTE 1: IDs de Contrato em Comum ---

print(f"--- IDs de Contrato em COMUM entre {nome_principal} e {nome_secundario} ---")

df_ids_comuns = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="inner"
).select(f"principal_df.{coluna_chave}").distinct()

total_ids_comuns = df_ids_comuns.count()

if total_ids_comuns > 0:
    print(f"\nEncontrados {total_ids_comuns} IDs em comum em ambos os DataFrames.")
    print("Exemplos de IDs em comum:")
    display(df_ids_comuns.limit(10))
else:
    print("\nNão foram encontrados IDs em comum em ambos os DataFrames.")


# --- PARTE 2: IDs de Contrato NÃO COMUNS (Exclusivos de um ou de outro) ---

print(f"\n--- IDs de Contrato NÃO COMUNS (faltantes) entre {nome_principal} e {nome_secundario} ---")

# --- 2.1: IDs exclusivos do DataFrame Principal ---
df_principal_exclusivos = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"principal_df.{coluna_chave}").distinct()

total_principal_exclusivos = df_principal_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame principal: {total_principal_exclusivos}")
if total_principal_exclusivos > 0:
    print("Exemplos de IDs APENAS no principal:")
    display(df_principal_exclusivos.limit(10))

# --- 2.2: IDs exclusivos do DataFrame Secundário ---
df_secundario_exclusivos = df_secundario.alias("secundary_df").join(
    df_principal.alias("principal_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"secundary_df.{coluna_chave}").distinct()

total_secundario_exclusivos = df_secundario_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame secundário: {total_secundario_exclusivos}")
if total_secundario_exclusivos > 0:
    print("Exemplos de IDs APENAS no secundário:")
    display(df_secundario_exclusivos.limit(10))

# --- 2.3: Unir todos os IDs não comuns ---
df_ids_nao_comuns_total = df_principal_exclusivos.unionByName(df_secundario_exclusivos).distinct()

total_ids_nao_comuns_total = df_ids_nao_comuns_total.count()

print(f"\n--- RESULTADO FINAL DE IDs NÃO COMUNS ---")
if total_ids_nao_comuns_total > 0:
    print(f"Encontrados {total_ids_nao_comuns_total} IDs NÃO COMUNS (faltantes) no total.")
    print("Exemplos de IDs NÃO COMUNS:")
    display(df_ids_nao_comuns_total.limit(10))
else:
    print("Não foram encontrados IDs NÃO COMUNS. Todos os IDs são comuns entre os DataFrames.")
    
    
    
# Tabela origem 5
tab_sarqcobt=f"{CATALOGO_SCHEMA_CGBC}.sarqcobt"

@registrar_execucao_com_log(
    etapa="sarqcobt",
    sucesso="Carga e sumarização de sarqcobt realizada com sucesso.",
    erro="Falha ao carregar e sumarizar sarqcobt."
)
def carregar_sarqcobt():
    """
    Valida se tem uma data de movimento em específico, caso contrário filtra pelo MAX digtao_ptcao,
    e depois sumariza os valores por ID_CONTRATO.
    """
    # Bloco de filtragem inicial
    df_filtrado_inicial = spark.table(tab_sarqcobt).filter(
            (col("cg01_r5_dmovto_dcfi") == dt_mov)
        )

    if df_filtrado_inicial.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        df_inicial = spark.table(tab_sarqcobt)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado =  spark.table(tab_sarqcobt).filter(
            (col("cg01_r5_dmovto_dcfi") == dt_mov) 
        )

    # 1. Pré-Agregação: Cria todas as colunas necessárias antes de sumarizar.
    df_sarqcobt_pre_agg = (
        df_filtrado
        .select(
            f.concat(
                f.lpad(regexp_replace(col("cg01_r5_cprodt_bdsco"), "\\s+", ""), MAX_3, "0"),
                f.lpad(regexp_replace(col("cg01_r5_cfaml_contr"), "\\s+", ""), MAX_1, "0"),
                f.lpad(regexp_replace(col("cg01_r5_ccontr"), "\\s+", ""), MAX_9, "0")
            ).alias("ID_CONTRATO"),  
            col("cg01_r5_vsdo_utlzd_rotvo").alias("VLR_COBER_LMTE_DIA_BX"),
            col("cg01_r5_vsdo_utlzd_exces").alias("VLR_COBER_EXCESSO_DIA_BX"),
            # Coluna calculada 'Vlr_Cober_Dia_Bx'
            (
                coalesce(col("cg01_r5_vsdo_utlzd_rotvo"), lit(0)) +
                coalesce(col("cg01_r5_vsdo_utlzd_exces"), lit(0))
            ).alias("VLR_COBER_DIA_BX"),
            # Colunas de contexto
            f.when(
                col('cg01_r5_dmovto_dcfi') == dt_mov,
                f.lit(dt_mov_int)
            ) \
            .otherwise(f.lit(dt_mov_int)) \
            .alias('DT_REF'),
            col("digtao_ptcao")
        ) 
    )

    # 2. Agrupamento e Sumarização
    df_sarqcobt_agg = df_sarqcobt_pre_agg.groupBy("ID_CONTRATO").agg(
        f.sum("VLR_COBER_LMTE_DIA_BX").alias("VLR_COBER_LMTE_DIA_BX"),
        f.sum("VLR_COBER_EXCESSO_DIA_BX").alias("VLR_COBER_EXCESSO_DIA_BX"),
        f.sum("VLR_COBER_DIA_BX").alias("VLR_COBER_DIA_BX"),
        # Mantém a data de referência e ingestão mais recentes para o contrato
        f.max("DT_REF").alias("DT_REF"),
        f.max("digtao_ptcao").alias("digtao_ptcao")
    )
    
    df_sarqcobt = df_sarqcobt_agg
    
    
    if df_sarqcobt.isEmpty():
        raise ValueError("df_sarqcobt sem registros após sumarização. Execução interrompida.")
            
    # O passo de 'aplicar_row_number' agora é desnecessário, pois o groupBy já garante um ID_CONTRATO único.
    # Mantido os nomes dos DF para não precisar fazer alterações nos JOINS
    df_sarqcobt_com_row_number = df_sarqcobt

    print(f"TOTAL DE COLUNAS: {len(df_sarqcobt_com_row_number.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sarqcobt_com_row_number.count()}")
    display(df_sarqcobt_com_row_number)

    return df_sarqcobt_com_row_number
    
df_sarqcobt_com_row_number=carregar_sarqcobt()



"""
    QUARTO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_final_join_3
    - df_sarqcobt_com_row_number
"""
@registrar_execucao_com_log(
    etapa="QUARTO JOIN",
    sucesso="Carga do quarto join realizada com sucesso.",
    erro="Falha ao carregar o quarto join."
)

def carregar_quarto_join():
    df_resultado_join = df_final_join_3.alias("principal").join(
        df_sarqcobt_com_row_number.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_final_join_4 = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_COBER_LMTE_DIA_BX"),
        col("secundario.VLR_COBER_EXCESSO_DIA_BX"),
        col("secundario.VLR_COBER_DIA_BX")
    )

    print(f"TOTAL DE COLUNAS: {len(df_final_join_4.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_final_join_4.count()}")
    display(df_final_join_4)

    return df_final_join_4

df_final_join_4=carregar_quarto_join()



# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_final_join_3
nome_principal = "df_final_join_3"

# Atributo 2: DataFrame Secundário
df_secundario = df_sarqcobt_com_row_number
nome_secundario = "df_sarqcobt_com_row_number"

# (Opcional) Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================


"""
    Validando se contratos se conversam antes do join
"""

# --- PARTE 1: IDs de Contrato em Comum ---

print(f"--- IDs de Contrato em COMUM entre {nome_principal} e {nome_secundario} ---")

df_ids_comuns = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="inner"
).select(f"principal_df.{coluna_chave}").distinct()

total_ids_comuns = df_ids_comuns.count()

if total_ids_comuns > 0:
    print(f"\nEncontrados {total_ids_comuns} IDs em comum em ambos os DataFrames.")
    print("Exemplos de IDs em comum:")
    display(df_ids_comuns.limit(10))
else:
    print("\nNão foram encontrados IDs em comum em ambos os DataFrames.")


# --- PARTE 2: IDs de Contrato NÃO COMUNS (Exclusivos de um ou de outro) ---

print(f"\n--- IDs de Contrato NÃO COMUNS (faltantes) entre {nome_principal} e {nome_secundario} ---")

# --- 2.1: IDs exclusivos do DataFrame Principal ---
df_principal_exclusivos = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"principal_df.{coluna_chave}").distinct()

total_principal_exclusivos = df_principal_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame principal: {total_principal_exclusivos}")
if total_principal_exclusivos > 0:
    print("Exemplos de IDs APENAS no principal:")
    display(df_principal_exclusivos.limit(10))

# --- 2.2: IDs exclusivos do DataFrame Secundário ---
df_secundario_exclusivos = df_secundario.alias("secundary_df").join(
    df_principal.alias("principal_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"secundary_df.{coluna_chave}").distinct()

total_secundario_exclusivos = df_secundario_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame secundário: {total_secundario_exclusivos}")
if total_secundario_exclusivos > 0:
    print("Exemplos de IDs APENAS no secundário:")
    display(df_secundario_exclusivos.limit(10))

# --- 2.3: Unir todos os IDs não comuns ---
df_ids_nao_comuns_total = df_principal_exclusivos.unionByName(df_secundario_exclusivos).distinct()

total_ids_nao_comuns_total = df_ids_nao_comuns_total.count()

print(f"\n--- RESULTADO FINAL DE IDs NÃO COMUNS ---")
if total_ids_nao_comuns_total > 0:
    print(f"Encontrados {total_ids_nao_comuns_total} IDs NÃO COMUNS (faltantes) no total.")
    print("Exemplos de IDs NÃO COMUNS:")
    display(df_ids_nao_comuns_total.limit(10))
else:
    print("Não foram encontrados IDs NÃO COMUNS. Todos os IDs são comuns entre os DataFrames.")
    
    
    
# Tabela origem 6
tab_sarqsdpp=f"{CATALOGO_SCHEMA_CGBC}.sarqsdpp"

@registrar_execucao_com_log(
    etapa="sarqsdpp",
    sucesso="Carga e sumarização de sarqsdpp realizada com sucesso.",
    erro="Falha ao carregar e sumarizar sarqsdpp."
)
def carregar_sarqsdpp():
    """
    Valida se tem uma data de movimento em específico
    Caso contrário filtra pelo MAX digtao_ptcao,
    depois sumariza os valores por ID_CONTRATO.
    """
    # Bloco de filtragem inicial
    df_filtrado_inicial = spark.table(tab_sarqsdpp).filter(
        (col("cg01_r14_dmovto_dcfi") == dt_mov)
    )

    if df_filtrado_inicial.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        df_inicial = spark.table(tab_sarqsdpp)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado = spark.table(tab_sarqsdpp).filter(
            (col("cg01_r14_dmovto_dcfi") == dt_mov) 
        )

    
    # 1. Pré-Agregação: Cria todas as colunas necessárias antes de sumarizar.
    df_sarqsdpp_pre_agg = (
       df_filtrado
        .select(
            f.concat(
                f.lpad(regexp_replace(col("cg01_r14_cprodt_bdsco"), "\\s+", ""), MAX_3, "0"),
                f.lpad(regexp_replace(col("cg01_r14_cfaml_contr"), "\\s+", ""), MAX_1, "0"),
                f.lpad(regexp_replace(col("cg01_r14_ccontr"), "\\s+", ""), MAX_9, "0")
            ).alias("ID_CONTRATO"),
            # Colunas calculadas
            when(
                col("cg01_r14_csit_ctbil_contr") == 2,
                (
                    coalesce(col("cg01_r14_vprinc_pcela_venc"), lit(0)) +
                    coalesce(col("cg01_r14_vacum_permc_legal"), lit(0)) +
                    coalesce(col("cg01_r14_vacum_multa_legal"), lit(0)) +
                    coalesce(col("cg01_r14_vacum_mora_legal"), lit(0)) +
                    coalesce(col("cg01_r14_vcorrc_princ_legal"), lit(0))
                )
            ).otherwise(lit(0)).alias("VLR_SALDO_CONTABIL_MORA"),
            when(
                col("cg01_r14_csit_ctbil_contr") == 3,
                (
                    coalesce(col("cg01_r14_vprinc_pcela_venc"), lit(0)) +
                    coalesce(col("cg01_r14_vacum_permc_legal"), lit(0)) +
                    coalesce(col("cg01_r14_vacum_multa_legal"), lit(0)) +
                    coalesce(col("cg01_r14_vacum_mora_legal"), lit(0)) +
                    coalesce(col("cg01_r14_vcorrc_princ_legal"), lit(0)) +
                    coalesce(col("cg01_r14_vprovs_comiss_ca"), lit(0)) -
                    coalesce(col("cg01_r14_vprovs_mult_ca"), lit(0)) -
                    coalesce(col("cg01_r14_vprovs_jrs_ca"), lit(0)) -
                    coalesce(col("cg01_r14_vprovs_corrc_venca"), lit(0))
                )
            ).otherwise(lit(0)).alias("VLR_SALDO_CONTABIL_CA"),
            # Demais colunas que serão sumarizadas
            col("cg01_r14_vcorrc_princ_legal").alias("VLR_CRR_MONE_MO_LGL"),
            col("cg01_r14_vacum_mora_legal").alias("VLR_JUR_MO_LGL"),     
            col("cg01_r14_vacum_permc_legal").alias("VLR_CMS_PER_LGL"),         
            col("cg01_r14_vacum_multa_legal").alias("VLR_MULTA_LGL"),
            col("cg01_r14_vprovs_comiss_ca").alias("VLR_PROV_CMS_PER_CA_VNCD"),    
            col("cg01_r14_vprovs_jrs_ca").alias("VLR_PROV_JUR_MO_CA_VNCD"),      
            col("cg01_r14_vprovs_mult_ca").alias("VLR_PROV_MULTA_CA_VNCD"),        
            col("cg01_r14_vprovs_corrc_venca").alias("VLR_PROV_CRR_MONE_CA_VNCD"),
            col("cg01_r14_vcorrc_princ_cobr").alias("VLR_CRR_MONE_MO_COBRANCA"),
            col("cg01_r14_vacum_permc_cobr").alias("VLR_CMS_PER_MO_COBRANCA"),     
            col("cg01_r14_vacum_mora_cobr").alias("VLR_JUR_MO_COBRANCA"),   
            col("cg01_r14_vacum_multa_cobr").alias("VLR_MULTA_COBRANCA"),        
            col("cg01_r14_vprovs_corrc_camtz").alias("VLR_AMRT_PROV_CRR_MON_CA_VNCD"), 
            col("cg01_r14_vprovs_mult_ca_amt").alias("VLR_AMRT_PROV_MULTA_CA"),
            col("cg01_r14_dap_amotz").alias("VLR_P_DESP_APROP_CA_VNCD"),
            # Colunas de contexto
            f.when(
                col('cg01_r14_dmovto_dcfi') == dt_mov,
                f.lit(dt_mov_int)
            ) \
            .otherwise(f.lit(dt_mov_int)) \
            .alias('DT_REF'),
            col("digtao_ptcao")
        ) 
    )

    # 2. Agrupamento e Sumarização
    df_sarqsdpp_agg = df_sarqsdpp_pre_agg.groupBy("ID_CONTRATO").agg(
        # Sumariza todas as colunas de valor
        f.sum("VLR_SALDO_CONTABIL_MORA").alias("VLR_SALDO_CONTABIL_MORA"),
        f.sum("VLR_SALDO_CONTABIL_CA").alias("VLR_SALDO_CONTABIL_CA"),
        f.sum("VLR_CRR_MONE_MO_LGL").alias("VLR_CRR_MONE_MO_LGL"),
        f.sum("VLR_JUR_MO_LGL").alias("VLR_JUR_MO_LGL"),
        f.sum("VLR_CMS_PER_LGL").alias("VLR_CMS_PER_LGL"),
        f.sum("VLR_MULTA_LGL").alias("VLR_MULTA_LGL"),
        f.sum("VLR_PROV_CMS_PER_CA_VNCD").alias("VLR_PROV_CMS_PER_CA_VNCD"),
        f.sum("VLR_PROV_JUR_MO_CA_VNCD").alias("VLR_PROV_JUR_MO_CA_VNCD"),
        f.sum("VLR_PROV_MULTA_CA_VNCD").alias("VLR_PROV_MULTA_CA_VNCD"),
        f.sum("VLR_PROV_CRR_MONE_CA_VNCD").alias("VLR_PROV_CRR_MONE_CA_VNCD"),
        f.sum("VLR_CRR_MONE_MO_COBRANCA").alias("VLR_CRR_MONE_MO_COBRANCA"),
        f.sum("VLR_CMS_PER_MO_COBRANCA").alias("VLR_CMS_PER_MO_COBRANCA"),
        f.sum("VLR_JUR_MO_COBRANCA").alias("VLR_JUR_MO_COBRANCA"),
        f.sum("VLR_MULTA_COBRANCA").alias("VLR_MULTA_COBRANCA"),
        f.sum("VLR_AMRT_PROV_CRR_MON_CA_VNCD").alias("VLR_AMRT_PROV_CRR_MON_CA_VNCD"),
        f.sum("VLR_AMRT_PROV_MULTA_CA").alias("VLR_AMRT_PROV_MULTA_CA"),
        f.sum("VLR_P_DESP_APROP_CA_VNCD").alias("VLR_P_DESP_APROP_CA_VNCD"),
        # Mantém a data de referência e ingestão mais recentes para o contrato
        f.max("DT_REF").alias("DT_REF"),
        f.max("digtao_ptcao").alias("digtao_ptcao")
    )
    
    # Renomeia o DataFrame final
    df_sarqsdpp = df_sarqsdpp_agg

    
    if df_sarqsdpp.isEmpty():
        raise ValueError("df_sarqsdpp sem registros após sumarização. Execução interrompida.")
            
    # O passo de 'aplicar_row_number' agora é desnecessário, pois o groupBy já garante um ID_CONTRATO único.
    # Mantido os nomes dos DF para não precisar fazer alterações nos JOINS
    df_sarqsdpp_com_row_number = df_sarqsdpp

    print(f"TOTAL DE COLUNAS: {len(df_sarqsdpp_com_row_number.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sarqsdpp_com_row_number.count()}")
    display(df_sarqsdpp_com_row_number)

    return df_sarqsdpp_com_row_number
    
df_sarqsdpp_com_row_number=carregar_sarqsdpp()



"""
    QUINTO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_final_join_4
    - df_sarqsdpp_com_row_number
"""
@registrar_execucao_com_log(
    etapa="QUINTO JOIN",
    sucesso="Carga do quinto join realizada com sucesso.",
    erro="Falha ao carregar o quinto join."
)

def carregar_quinto_join():
    df_resultado_join = df_final_join_4.alias("principal").join(
        df_sarqsdpp_com_row_number.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_final_join_5 = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_SALDO_CONTABIL_MORA"),
        col("secundario.VLR_SALDO_CONTABIL_CA"),
        col("secundario.VLR_CRR_MONE_MO_LGL"),
        col("secundario.VLR_JUR_MO_LGL"),
        col("secundario.VLR_CMS_PER_LGL"),
        col("secundario.VLR_MULTA_LGL"),
        col("secundario.VLR_PROV_CMS_PER_CA_VNCD"),
        col("secundario.VLR_PROV_JUR_MO_CA_VNCD"),
        col("secundario.VLR_PROV_MULTA_CA_VNCD"),
        col("secundario.VLR_PROV_CRR_MONE_CA_VNCD"),
        col("secundario.VLR_CRR_MONE_MO_COBRANCA"),
        col("secundario.VLR_CMS_PER_MO_COBRANCA"),
        col("secundario.VLR_JUR_MO_COBRANCA"),
        col("secundario.VLR_MULTA_COBRANCA"),
        col("secundario.VLR_AMRT_PROV_CRR_MON_CA_VNCD"),
        col("secundario.VLR_AMRT_PROV_MULTA_CA"),
        col("secundario.VLR_P_DESP_APROP_CA_VNCD")
    )

    print(f"TOTAL DE COLUNAS: {len(df_final_join_5.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_final_join_5.count()}")
    display(df_final_join_5)

    return df_final_join_5

df_final_join_5=carregar_quinto_join()



# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_final_join_4
nome_principal = "df_final_join_4"

# Atributo 2: DataFrame Secundário
df_secundario = df_sarqsdpp_com_row_number
nome_secundario = "df_sarqsdpp_com_row_number"

# (Opcional) Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================


"""
    Validando se contratos se conversam antes do join
"""

# --- PARTE 1: IDs de Contrato em Comum ---

print(f"--- IDs de Contrato em COMUM entre {nome_principal} e {nome_secundario} ---")

df_ids_comuns = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="inner"
).select(f"principal_df.{coluna_chave}").distinct()

total_ids_comuns = df_ids_comuns.count()

if total_ids_comuns > 0:
    print(f"\nEncontrados {total_ids_comuns} IDs em comum em ambos os DataFrames.")
    print("Exemplos de IDs em comum:")
    display(df_ids_comuns.limit(10))
else:
    print("\nNão foram encontrados IDs em comum em ambos os DataFrames.")


# --- PARTE 2: IDs de Contrato NÃO COMUNS (Exclusivos de um ou de outro) ---

print(f"\n--- IDs de Contrato NÃO COMUNS (faltantes) entre {nome_principal} e {nome_secundario} ---")

# --- 2.1: IDs exclusivos do DataFrame Principal ---
df_principal_exclusivos = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"principal_df.{coluna_chave}").distinct()

total_principal_exclusivos = df_principal_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame principal: {total_principal_exclusivos}")
if total_principal_exclusivos > 0:
    print("Exemplos de IDs APENAS no principal:")
    display(df_principal_exclusivos.limit(10))

# --- 2.2: IDs exclusivos do DataFrame Secundário ---
df_secundario_exclusivos = df_secundario.alias("secundary_df").join(
    df_principal.alias("principal_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"secundary_df.{coluna_chave}").distinct()

total_secundario_exclusivos = df_secundario_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame secundário: {total_secundario_exclusivos}")
if total_secundario_exclusivos > 0:
    print("Exemplos de IDs APENAS no secundário:")
    display(df_secundario_exclusivos.limit(10))

# --- 2.3: Unir todos os IDs não comuns ---
df_ids_nao_comuns_total = df_principal_exclusivos.unionByName(df_secundario_exclusivos).distinct()

total_ids_nao_comuns_total = df_ids_nao_comuns_total.count()

print(f"\n--- RESULTADO FINAL DE IDs NÃO COMUNS ---")
if total_ids_nao_comuns_total > 0:
    print(f"Encontrados {total_ids_nao_comuns_total} IDs NÃO COMUNS (faltantes) no total.")
    print("Exemplos de IDs NÃO COMUNS:")
    display(df_ids_nao_comuns_total.limit(10))
else:
    print("Não foram encontrados IDs NÃO COMUNS. Todos os IDs são comuns entre os DataFrames.")
    
    
    
# Tabela origem 7
tab_sarqpgpa=f"{CATALOGO_SCHEMA_CGBC}.sarqpgpa"

@registrar_execucao_com_log(
    etapa="sarqpgpa",
    sucesso="Carga e sumarização de sarqpgpa realizada com sucesso.",
    erro="Falha ao carregar e sumarizar sarqpgpa."
)
def carregar_sarqpgpa():
    """
    Valida se tem uma data de movimento em específico, caso contrário filtra pelo MAX digtao_ptcao,
    e depois sumariza os valores por ID_CONTRATO.
    """
    # Bloco de filtragem inicial
    df_filtrado_inicial = spark.table(tab_sarqpgpa).filter(
        (col("cg01_r9_dpgto") == dt_mov)
    )

    if df_filtrado_inicial.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        df_inicial = spark.table(tab_sarqpgpa)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado =  spark.table(tab_sarqpgpa).filter(
            (col("cg01_r9_dpgto") == dt_mov) 
        )

    # 1. Pré-Agregação
    df_sarqpgpa_pre_agg = (
        df_filtrado
        .select(
            f.concat(
                f.lpad(regexp_replace(col("cg01_r9_cprodt_bdsco"), "\\s+", ""), MAX_3, "0"),
                f.lpad(regexp_replace(col("cg01_r9_cfaml_contr"), "\\s+", ""), MAX_1, "0"),
                f.lpad(regexp_replace(col("cg01_r9_ccontr"), "\\s+", ""), MAX_9, "0")
            ).alias("ID_CONTRATO"),    
            # Coluna calculada 'Vlr_Rct_Efetv_Dia_CA'
            when(
                col("cg01_r9_csit_ctbil_contr") == 3,
                (
                    coalesce(col("cg01_r9_vcm_provs_ca"), lit(0)) +
                    coalesce(col("cg01_r9_vjuro_provs_ca"), lit(0)) +
                    coalesce(col("cg01_r9_vpermc_provs_ca"), lit(0)) +
                    coalesce(col("cg01_r9_vmulta_provs_ca"), lit(0)) +
                    coalesce(col("cg01_r9_vresult_oper"), lit(0))
                )
            ).otherwise(lit(0)).alias("VLR_RCT_EFETV_DIA_CA"),  
            # Coluna calculada 'Vlr_Rct_Pgto_Compt_Mora'
            when(
                col("cg01_r9_csit_ctbil_contr") != 3,
                (
                    coalesce(col("cg01_r9_vcm_provs_ca"), lit(0)) +
                    coalesce(col("cg01_r9_vjuro_provs_ca"), lit(0)) +
                    coalesce(col("cg01_r9_vpermc_provs_ca"), lit(0)) +
                    coalesce(col("cg01_r9_vmulta_provs_ca"), lit(0)) +
                    coalesce(col("cg01_r9_vresult_oper"), lit(0))
                )
            ).otherwise(lit(0)).alias("VLR_RCT_PGTO_COMPT_MORA"),
            # Colunas de contexto
            f.when(
                col('cg01_r9_dpgto') == dt_mov,
                f.lit(dt_mov_int)
            ) \
            .otherwise(f.lit(dt_mov_int)) \
            .alias('DT_REF'),
            col("digtao_ptcao")
        ) 
    )

    # 2. Agrupamento e Sumarização
    df_sarqpgpa_agg = df_sarqpgpa_pre_agg.groupBy("ID_CONTRATO").agg(
        # Sumariza os campos de valor
        f.sum("VLR_RCT_EFETV_DIA_CA").alias("VLR_RCT_EFETV_DIA_CA"),
        f.sum("VLR_RCT_PGTO_COMPT_MORA").alias("VLR_RCT_PGTO_COMPT_MORA"),
        # Mantém a data de referência e ingestão mais recentes para o contrato
        f.max("DT_REF").alias("DT_REF"),
        f.max("digtao_ptcao").alias("digtao_ptcao")
    )
    
    df_sarqpgpa = df_sarqpgpa_agg
    
    
    if df_sarqpgpa.isEmpty():
        raise ValueError("df_sarqpgpa sem registros após sumarização. Execução interrompida.")
            
    # O passo de 'aplicar_row_number' agora é desnecessário, pois o groupBy já garante um ID_CONTRATO único.
    # Mantem nome do DF para não precisar alterar nos JOINS
    df_sarqpgpa_com_row_number = df_sarqpgpa

    print(f"TOTAL DE COLUNAS: {len(df_sarqpgpa_com_row_number.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sarqpgpa_com_row_number.count()}")
    display(df_sarqpgpa_com_row_number)

    return df_sarqpgpa_com_row_number
    
df_sarqpgpa_com_row_number=carregar_sarqpgpa()



"""
    SEXTO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_final_join_5
    - df_sarqpgpa_com_row_number
"""
@registrar_execucao_com_log(
    etapa="SEXTO JOIN",
    sucesso="Carga do sexto join realizada com sucesso.",
    erro="Falha ao carregar o sexto join."
)

def carregar_sexto_join():
    df_resultado_join = df_final_join_5.alias("principal").join(
        df_sarqpgpa_com_row_number.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_final_join_6 = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_RCT_EFETV_DIA_CA"),
        col("secundario.VLR_RCT_PGTO_COMPT_MORA")
    )

    print(f"TOTAL DE COLUNAS: {len(df_final_join_6.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_final_join_6.count()}")
    display(df_final_join_6)

    return df_final_join_6

df_final_join_6=carregar_sexto_join()



# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_final_join_5
nome_principal = "df_final_join_5"

# Atributo 2: DataFrame Secundário
df_secundario = df_sarqpgpa_com_row_number
nome_secundario = "df_sarqpgpa_com_row_number"

# (Opcional) Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================


"""
    Validando se contratos se conversam antes do join
"""

# --- PARTE 1: IDs de Contrato em Comum ---

print(f"--- IDs de Contrato em COMUM entre {nome_principal} e {nome_secundario} ---")

df_ids_comuns = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="inner"
).select(f"principal_df.{coluna_chave}").distinct()

total_ids_comuns = df_ids_comuns.count()

if total_ids_comuns > 0:
    print(f"\nEncontrados {total_ids_comuns} IDs em comum em ambos os DataFrames.")
    print("Exemplos de IDs em comum:")
    display(df_ids_comuns.limit(10))
else:
    print("\nNão foram encontrados IDs em comum em ambos os DataFrames.")


# --- PARTE 2: IDs de Contrato NÃO COMUNS (Exclusivos de um ou de outro) ---

print(f"\n--- IDs de Contrato NÃO COMUNS (faltantes) entre {nome_principal} e {nome_secundario} ---")

# --- 2.1: IDs exclusivos do DataFrame Principal ---
df_principal_exclusivos = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"principal_df.{coluna_chave}").distinct()

total_principal_exclusivos = df_principal_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame principal: {total_principal_exclusivos}")
if total_principal_exclusivos > 0:
    print("Exemplos de IDs APENAS no principal:")
    display(df_principal_exclusivos.limit(10))

# --- 2.2: IDs exclusivos do DataFrame Secundário ---
df_secundario_exclusivos = df_secundario.alias("secundary_df").join(
    df_principal.alias("principal_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"secundary_df.{coluna_chave}").distinct()

total_secundario_exclusivos = df_secundario_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame secundário: {total_secundario_exclusivos}")
if total_secundario_exclusivos > 0:
    print("Exemplos de IDs APENAS no secundário:")
    display(df_secundario_exclusivos.limit(10))

# --- 2.3: Unir todos os IDs não comuns ---
df_ids_nao_comuns_total = df_principal_exclusivos.unionByName(df_secundario_exclusivos).distinct()

total_ids_nao_comuns_total = df_ids_nao_comuns_total.count()

print(f"\n--- RESULTADO FINAL DE IDs NÃO COMUNS ---")
if total_ids_nao_comuns_total > 0:
    print(f"Encontrados {total_ids_nao_comuns_total} IDs NÃO COMUNS (faltantes) no total.")
    print("Exemplos de IDs NÃO COMUNS:")
    display(df_ids_nao_comuns_total.limit(10))
else:
    print("Não foram encontrados IDs NÃO COMUNS. Todos os IDs são comuns entre os DataFrames.")
    
    
    
# Tabela origem 8
tab_sarqcobr=f"{CATALOGO_SCHEMA_CGBC}.sarqcobr"

@registrar_execucao_com_log(
    etapa="sarqcobr",
    sucesso="Carga e sumarização de sarqcobr realizada com sucesso.",
    erro="Falha ao carregar e sumarizar sarqcobr."
)
def carregar_sarqcobr():
    """
    Valida se tem uma data de movimento em específico, caso contrário filtra pelo MAX digtao_ptcao,
    e depois sumariza os valores por ID_CONTRATO.
    """
    # Bloco de filtragem inicial
    df_filtrado_inicial = spark.table(tab_sarqcobr).filter(
            (col("cg01_r2_dmovto_dcfi") == dt_mov)
        )

    if df_filtrado_inicial.isEmpty():
        print("VAZIO, buscando pela data de ingestão máxima.")
        df_inicial = spark.table(tab_sarqcobr)
        max_data_ingestao = df_inicial.filter(col("digtao_ptcao") <= data_ing).agg(f.max("digtao_ptcao")).collect()[0][0]
        df_filtrado = df_inicial.filter(col("digtao_ptcao") == max_data_ingestao)
    else:
        print("TEM REGISTRO, usando data de ingestão e movimento.")
        df_filtrado =  spark.table(tab_sarqcobr).filter(
            (col("cg01_r2_dmovto_dcfi") == dt_mov) 
        )

    # 1. Pré-Agregação
    df_sarqcobr_pre_agg = (
        df_filtrado
        .select(
            f.concat(
                f.lpad(regexp_replace(col("cg01_r2_cprodt_bdsco"), "\\s+", ""), MAX_3, "0"),
                f.lpad(regexp_replace(col("cg01_r2_cfaml_contr"), "\\s+", ""), MAX_1, "0"),
                f.lpad(regexp_replace(col("cg01_r2_ccontr"), "\\s+", ""), MAX_9, "0")
            ).alias("ID_CONTRATO"),               
            # Coluna calculada 'Vlr_Trfa_Compt'
            (
                coalesce(col("cg01_r2_vlcto_ctbil"), lit(0)) +
                coalesce(col("cg01_r2_vtx_contr_exces"), lit(0))
            ).alias("VLR_TRFA_COMPT"),        
            col("cg01_r2_cjunc_depdc_debt").alias("COD_AGENCIA_DBTO_TRFA"),
            col("cg01_r2_ccta_corr").alias("CTA_CORRENTE_DBTO_TRFA"),
            col("cg01_r2_vtx_contr").alias("VLR_TRFA_CALC_DIA"),
            col("cg01_r2_vlcto_ctbil").alias("VLR_TRFA_COBRADA_DIA"),
            col("cg01_r2_vtx_contr_exces").alias("VLR_TRFA_EXCESSO_DIA"),
            # Colunas de contexto
            f.when(
                col('cg01_r2_dmovto_dcfi') == dt_mov,
                f.lit(dt_mov_int)
            ) \
            .otherwise(f.lit(dt_mov_int)) \
            .alias('DT_REF'),
            col("digtao_ptcao")
        ) 
    )

    # 2. Agrupamento e Sumarização
    df_sarqcobr_agg = df_sarqcobr_pre_agg.groupBy("ID_CONTRATO").agg(
        # Sumariza os campos de valor
        f.sum("VLR_TRFA_COMPT").alias("VLR_TRFA_COMPT"),
        f.sum("VLR_TRFA_CALC_DIA").alias("VLR_TRFA_CALC_DIA"),
        f.sum("VLR_TRFA_COBRADA_DIA").alias("VLR_TRFA_COBRADA_DIA"),
        f.sum("VLR_TRFA_EXCESSO_DIA").alias("VLR_TRFA_EXCESSO_DIA"),
        
        # Mantém a informação mais recente para os campos descritivos (dimensões)
        f.max("COD_AGENCIA_DBTO_TRFA").alias("COD_AGENCIA_DBTO_TRFA"),
        f.max("CTA_CORRENTE_DBTO_TRFA").alias("CTA_CORRENTE_DBTO_TRFA"),
        f.max("DT_REF").alias("DT_REF"),
        f.max("digtao_ptcao").alias("digtao_ptcao")
    )
    
    df_sarqcobr = df_sarqcobr_agg
    
    
    if df_sarqcobr.isEmpty():
        raise ValueError("df_sarqcobr sem registros após sumarização. Execução interrompida.")
            
    # O passo de 'aplicar_row_number' agora é desnecessário.
    # Mantem nome do DF para não precisar alterar nos JOINS
    df_sarqcobr_com_row_number = df_sarqcobr

    print(f"TOTAL DE COLUNAS: {len(df_sarqcobr_com_row_number.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_sarqcobr_com_row_number.count()}")
    display(df_sarqcobr_com_row_number)

    return df_sarqcobr_com_row_number
    
df_sarqcobr_com_row_number=carregar_sarqcobr()



"""
    SETIMO JOIN ENTRE AS TABELAS/DATAFRAMES:
    - df_final_join_6
    - df_sarqcobr_com_row_number
"""
@registrar_execucao_com_log(
    etapa="SETIMO JOIN",
    sucesso="Carga do setimo join realizada com sucesso.",
    erro="Falha ao carregar o setimo join."
)

def carregar_setimo_join():
    df_resultado_join = df_final_join_6.alias("principal").join(
        df_sarqcobr_com_row_number.alias("secundario"),
        on="ID_CONTRATO",
        how="left"
    )

    df_setimo_join = df_resultado_join.select(
        col("principal.*"),
        col("secundario.VLR_TRFA_COMPT"),
        col("secundario.COD_AGENCIA_DBTO_TRFA"),
        col("secundario.CTA_CORRENTE_DBTO_TRFA"),
        col("secundario.VLR_TRFA_CALC_DIA"),
        col("secundario.VLR_TRFA_COBRADA_DIA"),
        col("secundario.VLR_TRFA_EXCESSO_DIA"),

        # Vlr_Saldo_Contabil
        (col("principal.Vlr_Saldo_Contabil_Normal") + 
         col("principal.Vlr_Saldo_Contabil_Mora") + 
         col("principal.Vlr_Saldo_Contabil_CA")).alias("Vlr_Saldo_Contabil".upper()),
        
        # Vlr_Rct_Efetv_Dia
        (col("principal.Vlr_Rct_Efetv_Dia_Normal") +
         col("principal.Vlr_Rct_Efetv_Dia_Mora") +
         col("principal.Vlr_Rct_Efetv_Dia_CA")).alias("Vlr_Rct_Efetv_Dia".upper())
        )

    
    print(f"TOTAL DE COLUNAS: {len(df_setimo_join.columns)}")
    print(f"TOTAL DE REGISTROS.: {df_setimo_join.count()}")
    display(df_setimo_join)

    return df_setimo_join

df_setimo_join=carregar_setimo_join()



# ===================================================================
# == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
# ===================================================================

# Atributo 1: DataFrame Principal
df_principal = df_setimo_join
nome_principal = "df_setimo_join"

# Atributo 2: DataFrame Secundário
df_secundario = df_sarqcobr_com_row_number
nome_secundario = "df_sarqcobr_com_row_number"

# (Opcional) Coluna Chave para a comparação
coluna_chave = "ID_CONTRATO"

# ===================================================================


"""
    Validando se contratos se conversam antes do join
"""

# --- PARTE 1: IDs de Contrato em Comum ---

print(f"--- IDs de Contrato em COMUM entre {nome_principal} e {nome_secundario} ---")

df_ids_comuns = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="inner"
).select(f"principal_df.{coluna_chave}").distinct()

total_ids_comuns = df_ids_comuns.count()

if total_ids_comuns > 0:
    print(f"\nEncontrados {total_ids_comuns} IDs em comum em ambos os DataFrames.")
    print("Exemplos de IDs em comum:")
    display(df_ids_comuns.limit(10))
else:
    print("\nNão foram encontrados IDs em comum em ambos os DataFrames.")


# --- PARTE 2: IDs de Contrato NÃO COMUNS (Exclusivos de um ou de outro) ---

print(f"\n--- IDs de Contrato NÃO COMUNS (faltantes) entre {nome_principal} e {nome_secundario} ---")

# --- 2.1: IDs exclusivos do DataFrame Principal ---
df_principal_exclusivos = df_principal.alias("principal_df").join(
    df_secundario.alias("secundary_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"principal_df.{coluna_chave}").distinct()

total_principal_exclusivos = df_principal_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame principal: {total_principal_exclusivos}")
if total_principal_exclusivos > 0:
    print("Exemplos de IDs APENAS no principal:")
    display(df_principal_exclusivos.limit(10))

# --- 2.2: IDs exclusivos do DataFrame Secundário ---
df_secundario_exclusivos = df_secundario.alias("secundary_df").join(
    df_principal.alias("principal_df"),
    on=coluna_chave,
    how="left_anti"
).select(f"secundary_df.{coluna_chave}").distinct()

total_secundario_exclusivos = df_secundario_exclusivos.count()
print(f"\nContagem de IDs APENAS no DataFrame secundário: {total_secundario_exclusivos}")
if total_secundario_exclusivos > 0:
    print("Exemplos de IDs APENAS no secundário:")
    display(df_secundario_exclusivos.limit(10))

# --- 2.3: Unir todos os IDs não comuns ---
df_ids_nao_comuns_total = df_principal_exclusivos.unionByName(df_secundario_exclusivos).distinct()

total_ids_nao_comuns_total = df_ids_nao_comuns_total.count()

print(f"\n--- RESULTADO FINAL DE IDs NÃO COMUNS ---")
if total_ids_nao_comuns_total > 0:
    print(f"Encontrados {total_ids_nao_comuns_total} IDs NÃO COMUNS (faltantes) no total.")
    print("Exemplos de IDs NÃO COMUNS:")
    display(df_ids_nao_comuns_total.limit(10))
else:
    print("Não foram encontrados IDs NÃO COMUNS. Todos os IDs são comuns entre os DataFrames.")
    
    
    
"""
    Valida se tabela historica existe e se está com FLAG para carregar dados históricos
    pela primeira e única vez
"""
# Valida se a tabela histórica existe
if spark.catalog.tableExists(TAB_HISTORICA):
    print(f"A tabela histórica '{TAB_HISTORICA}' existe.")
    empg_historica =  spark.table(f"{TAB_HISTORICA}")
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
        dados = [("EMPG_HISTORICO", 1)]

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
        # Valida se a flag empg_historico existe, existindo significa que o dado histórico ja foi carregado
        if (spark.table(f"{TAB_FLAGS}")
                .filter(f"nome_flag = 'EMPG_HISTORICO'").count() > 0):
            print("Existe")
        else:
            exec_sql=f"""
                        INSERT INTO {CATALOGO_SCHEMA_FLAG}.tab_flags
                        VALUES ('EMPG_HISTORICO', 1);
                    """
            spark.sql(exec_sql)




"""
    CONSOLIDAÇÃO DIÁRIA
    Neste caso busca sempre a ultima data de partição da tabela de arrastro 'empg_contr_consl' 
    para fazer o append com a diária
"""
if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'EMPG_HISTORICO' AND valor_flag = 0").count() > 0):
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
        empg_historica = spark.read.table(TAB_FINAL_ARRASTRO).filter(
            col('DT_REF') == ultima_particao
        )

        print(f"\nLeitura concluída. Apenas os dados da partição '{ultima_particao}' foram carregados.")
        
        # Agora você pode usar o DataFrame 'empg_historica'
        print(f"Total de registros na última partição: {empg_historica.count()}")
        display(empg_historica.limit(100))

    else:
        raise ValueError(f"Nenhuma partição foi encontrada na tabela '{TAB_FINAL_ARRASTRO}'. A tabela pode estar vazia.")
    
    
    
    
"""
    1- Filtra a tabela ** empg_contr_consl ** com regras de vencimento para consolidar com a diária
"""
from pyspark.sql.functions import to_date, col, lit, trunc

if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'EMPG_HISTORICO' AND valor_flag = 0").count() > 0):
    """
        Pré-filtragem do DataFrame Histórico
    """
    print("--- Aplicando filtro de data de vencimento  no dataframe histórico ---")


    df_secundario_com_datas = empg_historica.withColumn(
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
		"DT_REF", lit(dt_mov) 
	)

    print(f"\nRegistros no histórico antes do filtro: {empg_historica.count()}")
    print(f"Registros no histórico após o filtro (que serão processados): {df_secundario_filtrado.count()}")
    
    
    
    """
    2- Consolida a tabela filtrada na diaria
"""
if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'EMPG_HISTORICO' AND valor_flag = 0").count() > 0):
    print("\n--- Iniciando consolidação com preenchimento condicional de nulos e inclusão de novos itens ---")

    # Realiza um FULL OUTER JOIN para incluir TODAS as linhas de ambos os DataFrames
    df_temp_unido = df_setimo_join.alias("current_df").join(
        df_secundario_filtrado.alias("historic_df"),
        on="ID_CONTRATO",
        how="full_outer"
    )

    # Coletar todos os nomes de colunas únicos de ambos os DataFrames.
    all_columns = list(set(df_setimo_join.columns + df_secundario_filtrado.columns))
    all_columns.remove("ID_CONTRATO") 

    select_expressions = []
    select_expressions.append(f.coalesce(f.col("current_df.ID_CONTRATO"), f.col("historic_df.ID_CONTRATO")).alias("ID_CONTRATO"))

    for col_name in all_columns:
        col_from_current = f.col(f"current_df.{col_name}") if col_name in df_setimo_join.columns else f.lit(None)
        col_from_historic = f.col(f"historic_df.{col_name}") if col_name in df_secundario_filtrado.columns else f.lit(None)
        select_expressions.append(f.coalesce(col_from_current, col_from_historic).alias(col_name))

    df_consolidado_final_preenchido = df_temp_unido.select(select_expressions)
    
    DeltaTable.forName(spark, "pr_explo.d4215s753_aage.tab_flags").update(condition="nome_flag = 'EMPG_HISTORICO'", set={"valor_flag": "0"})

    print("\n--- DataFrame Consolidado Final (com preenchimento de nulos e novos itens) ---")
    print(f"Total de registros no DataFrame final: {df_consolidado_final_preenchido.count()}")
    display(df_consolidado_final_preenchido.limit(20))




from pyspark.sql.types import *

"""
    ESTRUTURA CORRETAMENTE BASE HISTÓRICA PARA PODER CONSOLIDAR UMA UNICA VEZ
"""
# Verifica se a tabela histórica existe antes de executar a lógica
if spark.catalog.tableExists(TAB_HISTORICA):

    # 1. Obtenção do Schema da Tabela Principal
    # Obtém o schema do DataFrame principal para usar como referência
    df_consolidado_final=df_setimo_join
    schema_principal = df_consolidado_final.schema

    # 2. Estruturação e Padronização da Tabela Histórica
    # Cria um novo DataFrame para a base histórica, aplicando as transformações
    df_historico_estruturado = empg_historica

    # Itera sobre as colunas do schema de referência
    for field in schema_principal.fields:
        coluna_principal = field.name
        tipo_principal = field.dataType

        # Verifica se a coluna existe na base histórica
        if coluna_principal.upper() in [c.upper() for c in df_historico_estruturado.columns]:
            # Encontra o nome da coluna correspondente na base histórica (ignorando case)
            coluna_historica = [c for c in df_historico_estruturado.columns if c.upper() == coluna_principal.upper()][0]

            # --- Lógica de preenchimento para DT_REF: forçar o valor da variável ---
            if coluna_principal.upper() == "DT_REF":
                # Atribui diretamente o valor da variável dt_mov_int a cada linha
                df_historico_estruturado = df_historico_estruturado.withColumn(
                    coluna_principal,
                    lit(dt_mov_int).cast(IntegerType())
                )

            # --- Lógica para valores numéricos (limpeza de vírgula) ---
            elif isinstance(tipo_principal, (DecimalType, DoubleType, FloatType)):
                df_historico_estruturado = df_historico_estruturado.withColumn(
                    coluna_principal,
                    regexp_replace(col(coluna_historica).cast("string"), ",", ".").cast(tipo_principal)
                )

            # --- Lógica para os demais tipos de dados ---
            else:
                df_historico_estruturado = df_historico_estruturado.withColumn(
                    coluna_principal,
                    col(coluna_historica).cast(tipo_principal)
                )

            # Renomeia a coluna para corresponder exatamente ao nome do schema principal
            df_historico_estruturado = df_historico_estruturado.withColumnRenamed(coluna_historica, coluna_principal)

        else:
            # Se a coluna não existe na base histórica, a cria com valor nulo
            # Lógica especial para DT_REF que não existe: forçar o valor da variável
            if coluna_principal.upper() == "DT_REF":
                df_historico_estruturado = df_historico_estruturado.withColumn(
                    coluna_principal,
                    lit(dt_mov_int).cast(IntegerType())
                )
            else:
                df_historico_estruturado = df_historico_estruturado.withColumn(
                    coluna_principal,
                    lit(None).cast(tipo_principal)
                )

    # Remove colunas da base histórica que não existem na base principal
    colunas_principais_upper = [c.upper() for c in schema_principal.fieldNames()]
    colunas_para_dropar = [c for c in df_historico_estruturado.columns if c.upper() not in colunas_principais_upper]
    df_historico_estruturado = df_historico_estruturado.drop(*colunas_para_dropar)

    # 3. Aplica o Row Number para a última atualização
    empg_base_historica_r_n = aplicar_row_number_ultima_atualizacao(
        df=df_historico_estruturado,
        partition_cols=[
            "ID_CONTRATO",
            "DT_REF"
        ],
        order_by_col="DT_REF",
        order_desc=True # Mais recente primeiro
    )

    # 4. Impressão do Schema e Amostra dos Dados
    print("\n--- Schema Final do DataFrame Histórico Estruturado ---")
    empg_base_historica_r_n.printSchema()

    print("\n--- Amostra dos Dados Estruturados ---")
    display(empg_base_historica_r_n)
    
    
    
if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'EMPG_HISTORICO' AND valor_flag = 1").count() > 0):
    # ===================================================================
    # == ÚNICO LOCAL PARA ALTERAR OS DATAFRAMES QUE VOCÊ QUER COMPARAR ==
    # ===================================================================

    # Atributo 1: DataFrame Principal
    df_principal = df_setimo_join
    nome_principal = "df_setimo_join"

    # Atributo 2: DataFrame Secundário
    df_secundario = empg_base_historica_r_n
    nome_secundario = "empg_base_historica_r_n"

    # (Opcional) Coluna Chave para a comparação
    coluna_chave = "ID_CONTRATO"

    # ===================================================================


    """
        Validando se contratos se conversam antes do join
    """

    # --- PARTE 1: IDs de Contrato em Comum ---

    print(f"--- IDs de Contrato em COMUM entre {nome_principal} e {nome_secundario} ---")

    df_ids_comuns = df_principal.alias("principal_df").join(
        df_secundario.alias("secundary_df"),
        on=coluna_chave,
        how="inner"
    ).select(f"principal_df.{coluna_chave}").distinct()

    total_ids_comuns = df_ids_comuns.count()

    if total_ids_comuns > 0:
        print(f"\nEncontrados {total_ids_comuns} IDs em comum em ambos os DataFrames.")
        print("Exemplos de IDs em comum:")
        display(df_ids_comuns.limit(10))
    else:
        print("\nNão foram encontrados IDs em comum em ambos os DataFrames.")


    # --- PARTE 2: IDs de Contrato NÃO COMUNS (Exclusivos de um ou de outro) ---

    print(f"\n--- IDs de Contrato NÃO COMUNS (faltantes) entre {nome_principal} e {nome_secundario} ---")

    # --- 2.1: IDs exclusivos do DataFrame Principal ---
    df_principal_exclusivos = df_principal.alias("principal_df").join(
        df_secundario.alias("secundary_df"),
        on=coluna_chave,
        how="left_anti"
    ).select(f"principal_df.{coluna_chave}").distinct()

    total_principal_exclusivos = df_principal_exclusivos.count()
    print(f"\nContagem de IDs APENAS no DataFrame principal: {total_principal_exclusivos}")
    if total_principal_exclusivos > 0:
        print("Exemplos de IDs APENAS no principal:")
        display(df_principal_exclusivos.limit(10))

    # --- 2.2: IDs exclusivos do DataFrame Secundário ---
    df_secundario_exclusivos = df_secundario.alias("secundary_df").join(
        df_principal.alias("principal_df"),
        on=coluna_chave,
        how="left_anti"
    ).select(f"secundary_df.{coluna_chave}").distinct()

    total_secundario_exclusivos = df_secundario_exclusivos.count()
    print(f"\nContagem de IDs APENAS no DataFrame secundário: {total_secundario_exclusivos}")
    if total_secundario_exclusivos > 0:
        print("Exemplos de IDs APENAS no secundário:")
        display(df_secundario_exclusivos.limit(10))

    # --- 2.3: Unir todos os IDs não comuns ---
    df_ids_nao_comuns_total = df_principal_exclusivos.unionByName(df_secundario_exclusivos).distinct()

    total_ids_nao_comuns_total = df_ids_nao_comuns_total.count()

    print(f"\n--- RESULTADO FINAL DE IDs NÃO COMUNS ---")
    if total_ids_nao_comuns_total > 0:
        print(f"Encontrados {total_ids_nao_comuns_total} IDs NÃO COMUNS (faltantes) no total.")
        print("Exemplos de IDs NÃO COMUNS:")
        display(df_ids_nao_comuns_total.limit(10))
    else:
        print("Não foram encontrados IDs NÃO COMUNS. Todos os IDs são comuns entre os DataFrames.")
        
        
        
   """
    Consolidação Mensal
    Substituição Condicional de Nulos e Inclusão de Novos Itens ---
"""
if spark.catalog.tableExists(f"{TAB_FLAGS}") and (spark.table(f"{TAB_FLAGS}").filter("nome_flag = 'EMPG_HISTORICO' AND valor_flag = 1").count() > 0):
    df_consolidado_final=df_setimo_join
    print("\n--- Iniciando consolidação com preenchimento condicional de nulos e inclusão de novos itens ---")
    # Realiza um FULL OUTER JOIN para incluir TODAS as linhas de ambos os DataFrames
    df_temp_unido = df_consolidado_final.alias("current_df").join(
        empg_base_historica_r_n.alias("historic_df"),
        on="ID_CONTRATO",
        how="full_outer"
    )

    # Coletar todos os nomes de colunas únicos de ambos os DataFrames.
    all_columns = list(set(df_consolidado_final.columns + empg_base_historica_r_n.columns))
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
        col_from_current = f.col(f"current_df.{col_name}") if col_name in df_consolidado_final.columns else f.lit(None)
        col_from_historic = f.col(f"historic_df.{col_name}") if col_name in empg_base_historica_r_n.columns else f.lit(None)

        # Preenchimento dos valores nulos com os valores do histórico
        select_expressions.append(
            f.coalesce(
                col_from_current,
                col_from_historic
            ).alias(col_name) # Mantém o nome original da coluna
        )

    # Aplica as expressões de seleção para criar o DataFrame final consolidado
    df_consolidado_final_preenchido = df_temp_unido.select(select_expressions)
    df_consolidado_final=df_consolidado_final_preenchido

    # Atualiza o flag de histórico para 0 (zero) para indicar que o histórico foi atualizado
    DeltaTable.forName(spark, "pr_explo.d4215s753_aage.tab_flags").update(condition="nome_flag = 'EMPG_HISTORICO'", set={"valor_flag": "0"})

    print("\n--- DataFrame Consolidado Final (com preenchimento de nulos e novos itens) ---")
    print(f"Total de registros no DataFrame final: {df_consolidado_final_preenchido.count()}")
    display(df_consolidado_final_preenchido.limit(20))
    
    
    
"""
    GERA TABELA EMPG_CONTR
    OBS: TABELA SOMENTE COM A DIÁRIA SEM A HISTORICA
"""
# Escrita da tabela consolidada final no Delta Lake
try:
    # 1. Obtenha o total de registros ANTES da escrita
    total_registros_escritos = df_setimo_join.count()
    print(f"Total de registros para a tabela {total_registros_escritos} - total [{TAB_FINAL_CONTR}]")
 
    if not spark.catalog.tableExists(TAB_FINAL_CONTR):
        df_setimo_join.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .partitionBy("DT_REF") \
            .saveAsTable(TAB_FINAL_CONTR)
    else:
        df_setimo_join.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(TAB_FINAL_CONTR)

    # Log de sucesso
    gerar_log_execucao_e_gerenciar_tabela(
        nome_notebook=NOME_NOTEBOOK,
        nome_projeto=NOME_PROJETO,
        status="OK",
        log_execucao={
            "etapa": "ESCRITA_TABELA_EMPG_CONTR",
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
            "etapa": "ESCRITA_TABELA_EMPG_CONTR",
            "mensagem": "Falha ao escrever tabela consolidado final.",
            "erro": str(e)
        },
        log_table_full_path=LOGS_EXECUCOES
    )
    raise Exception(f"ERRO: {str(e)}")
    
    
    
"""
    GERA TABELA EMPG_CONTR_CONSL
    OBS: TABELA SOMENTE COM A DIÁRIA SEM A HISTORICA
"""
# Escrita da tabela consolidada final no Delta Lake
try:
    # Trata o mascaramento de DT_REF se necessario
    df_consolidado_final_preenchido = df_consolidado_final_preenchido.withColumn(
        "DT_REF",
        (F.when(
            # Verifica se o valor é uma string no formato "DD.MM.YYYY"
            F.col("DT_REF").cast("string").rlike(r"^\d{2}\.\d{2}\.\d{4}$"),
            # Se sim, converte a string para data, formata para YYYYMMDD e depois para inteiro
            F.date_format(F.to_date(F.col("DT_REF").cast("string"), "dd.MM.yyyy"), "yyyyMMdd")
        ).otherwise(
            # Se não corresponder ao formato, retorna o valor original
            F.col("DT_REF")
        )).cast(T.IntegerType())
    )
    # 1. Obtenha o total de registros ANTES da escrita
    total_registros_escritos = df_consolidado_final_preenchido.count()
    print(f"Total de registros para a tabela {total_registros_escritos} - total [{TAB_FINAL_ARRASTRO}]")
 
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
            "etapa": "ESCRITA_TABELA_EMPG_CONTR_CONSL",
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
            "etapa": "ESCRITA_TABELA_EMPG_CONTR_CONSL",
            "mensagem": "Falha ao escrever tabela consolidado final.",
            "erro": str(e)
        },
        log_table_full_path=LOGS_EXECUCOES
    )
    raise Exception(f"ERRO: {str(e)}")